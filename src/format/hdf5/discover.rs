use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, Ordering};

use hdf5_pure::{AttrValue, Dataset, Datatype, Group, NumericKind};

use crate::error::DripError;
use crate::format::container::normalize_container_table;

use super::decode::format_datatype_with_shape;

pub(super) const MAX_HDF5_DEPTH: usize = 32;
pub(super) const MAX_HDF5_GROUPS: usize = 4_096;

#[derive(Default)]
pub(super) struct DiscoveredHdf5 {
    pub(super) group_tables: Vec<String>,
    pub(super) dataset_tables: Vec<String>,
    pub(super) root_meta: Vec<(String, String)>,
    pub(super) group_meta: Vec<(String, Vec<(String, String)>)>,
    pub(super) dataframes: Vec<Hdf5DataFrame>,
    pub(super) standalones: Vec<Hdf5Standalone>,
    pub(super) depth_truncated: bool,
    pub(super) group_limit_truncated: bool,
    groups_visited: usize,
}

pub(super) struct Hdf5DataFrame {
    pub(super) table: String,
    pub(super) columns: Vec<DataFrameColumn>,
    pub(super) meta: Vec<(String, String)>,
}

pub(super) struct DataFrameColumn {
    pub(super) name: String,
    pub(super) dtype_str: String,
    pub(super) source: DataFrameColSource,
}

pub(super) enum DataFrameColSource {
    Scalar(Dataset),
    Categorical { categories: Dataset, codes: Dataset },
}

pub(super) struct Hdf5Standalone {
    pub(super) table: String,
    pub(super) dataset: Dataset,
    pub(super) shape: Vec<u64>,
    pub(super) datatype: Datatype,
    pub(super) meta: Vec<(String, String)>,
}

pub(super) fn discover_group(
    group: &Group,
    raw_path: &str,
    depth: usize,
    cancel: &AtomicBool,
    out: &mut DiscoveredHdf5,
) -> Result<(), DripError> {
    if cancel.load(Ordering::Relaxed) {
        return Ok(());
    }
    if out.groups_visited >= MAX_HDF5_GROUPS {
        out.group_limit_truncated = true;
        return Ok(());
    }
    out.groups_visited += 1;

    let table_name = if raw_path.is_empty() {
        None
    } else {
        let Some(norm) = normalize_container_table(raw_path) else {
            return Ok(());
        };
        Some(norm)
    };

    let raw_attrs = group.attrs().map_err(|e| DripError::Hdf5(e.to_string()))?;
    let sorted_attrs = sort_attrs(&raw_attrs);

    let mut child_groups = group.groups().map_err(|e| DripError::Hdf5(e.to_string()))?;
    child_groups.sort();
    let mut child_datasets = group
        .datasets()
        .map_err(|e| DripError::Hdf5(e.to_string()))?;
    child_datasets.sort();

    if let Some(ref df_table) = table_name
        && is_dataframe_group(&raw_attrs)
    {
        out.group_tables.push(df_table.clone());
        let df = build_dataframe(
            group,
            df_table,
            &raw_attrs,
            sorted_attrs,
            &child_groups,
            &child_datasets,
            depth,
            cancel,
            out,
        )?;
        out.dataframes.push(df);
        return Ok(());
    }

    if let Some(ref t) = table_name {
        out.group_tables.push(t.clone());
        if !sorted_attrs.is_empty() {
            out.group_meta.push((t.clone(), sorted_attrs));
        }
    } else {
        out.root_meta.extend(sorted_attrs);
    }

    for ds_name in &child_datasets {
        if cancel.load(Ordering::Relaxed) {
            return Ok(());
        }
        let child_raw = join_hdf5_path(raw_path, ds_name);
        let Some(ds_table) = normalize_container_table(&child_raw) else {
            continue;
        };
        let ds = group
            .dataset(ds_name)
            .map_err(|e| DripError::Hdf5(e.to_string()))?;
        push_standalone_dataset(ds, ds_table, None, out)?;
    }

    if depth >= MAX_HDF5_DEPTH {
        if child_groups.iter().any(|sub_name| {
            normalize_container_table(&join_hdf5_path(raw_path, sub_name)).is_some()
        }) {
            out.depth_truncated = true;
        }
        return Ok(());
    }

    for sub_name in &child_groups {
        if cancel.load(Ordering::Relaxed) {
            return Ok(());
        }
        if out.groups_visited >= MAX_HDF5_GROUPS {
            out.group_limit_truncated = true;
            break;
        }
        let child_raw = join_hdf5_path(raw_path, sub_name);
        if normalize_container_table(&child_raw).is_none() {
            continue;
        }
        let sub = group
            .group(sub_name)
            .map_err(|e| DripError::Hdf5(e.to_string()))?;
        discover_group(&sub, &child_raw, depth + 1, cancel, out)?;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn build_dataframe(
    group: &Group,
    df_table: &str,
    raw_attrs: &BTreeMap<String, AttrValue>,
    mut meta: Vec<(String, String)>,
    child_groups: &[String],
    child_datasets: &[String],
    depth: usize,
    cancel: &AtomicBool,
    out: &mut DiscoveredHdf5,
) -> Result<Hdf5DataFrame, DripError> {
    let mut legacy_cats: HashMap<String, Dataset> = HashMap::new();
    if child_groups.iter().any(|g| g == "__categories") {
        let cats_group = group
            .group("__categories")
            .map_err(|e| DripError::Hdf5(e.to_string()))?;
        let mut cat_names = cats_group
            .datasets()
            .map_err(|e| DripError::Hdf5(e.to_string()))?;
        cat_names.sort();
        for cat_name in cat_names {
            let ds = cats_group
                .dataset(&cat_name)
                .map_err(|e| DripError::Hdf5(e.to_string()))?;
            legacy_cats.insert(cat_name, ds);
        }
    }

    let mut columns_by_name: BTreeMap<String, DataFrameColumn> = BTreeMap::new();

    // Inspect child groups for modern AnnData `{categories, codes}` categoricals.
    for sub_name in child_groups {
        if sub_name == "__categories" || cancel.load(Ordering::Relaxed) {
            continue;
        }
        if out.groups_visited >= MAX_HDF5_GROUPS {
            out.group_limit_truncated = true;
            break;
        }
        let child_raw = join_hdf5_path(df_table, sub_name);
        if normalize_container_table(&child_raw).is_none() {
            continue;
        }
        let sub = group
            .group(sub_name)
            .map_err(|e| DripError::Hdf5(e.to_string()))?;
        let sub_attrs = sub.attrs().map_err(|e| DripError::Hdf5(e.to_string()))?;
        let sub_datasets = sub.datasets().map_err(|e| DripError::Hdf5(e.to_string()))?;

        if is_categorical_group(&sub_attrs, &sub_datasets) {
            let cats_ds = sub
                .dataset("categories")
                .map_err(|e| DripError::Hdf5(e.to_string()))?;
            let codes_ds = sub
                .dataset("codes")
                .map_err(|e| DripError::Hdf5(e.to_string()))?;
            for (k, v) in sort_attrs(&sub_attrs) {
                meta.push((format!("{sub_name}.{k}"), v));
            }
            columns_by_name.insert(
                sub_name.clone(),
                DataFrameColumn {
                    name: sub_name.clone(),
                    dtype_str: "categorical".to_owned(),
                    source: DataFrameColSource::Categorical {
                        categories: cats_ds,
                        codes: codes_ds,
                    },
                },
            );
        } else if depth < MAX_HDF5_DEPTH {
            discover_group(&sub, &child_raw, depth + 1, cancel, out)?;
        } else {
            out.depth_truncated = true;
        }
    }

    // Inspect direct datasets in the DataFrame group.
    for ds_name in child_datasets {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        let child_raw = join_hdf5_path(df_table, ds_name);
        let Some(ds_table) = normalize_container_table(&child_raw) else {
            continue;
        };
        let ds = group
            .dataset(ds_name)
            .map_err(|e| DripError::Hdf5(e.to_string()))?;
        let shape = ds.shape().map_err(|e| DripError::Hdf5(e.to_string()))?;
        let datatype = ds.datatype().map_err(|e| DripError::Hdf5(e.to_string()))?;

        if shape.len() <= 1 && !matches!(datatype, Datatype::Compound(_)) {
            let ds_attrs = ds.attrs().map_err(|e| DripError::Hdf5(e.to_string()))?;
            for (k, v) in sort_attrs(&ds_attrs) {
                meta.push((format!("{ds_name}.{k}"), v));
            }
            if let Some(cat_ds) = legacy_cats.remove(ds_name)
                && is_integer_datatype(&datatype)
            {
                columns_by_name.insert(
                    ds_name.clone(),
                    DataFrameColumn {
                        name: ds_name.clone(),
                        dtype_str: "categorical".to_owned(),
                        source: DataFrameColSource::Categorical {
                            categories: cat_ds,
                            codes: ds,
                        },
                    },
                );
            } else {
                columns_by_name.insert(
                    ds_name.clone(),
                    DataFrameColumn {
                        name: ds_name.clone(),
                        dtype_str: format_datatype_with_shape(&datatype, &shape),
                        source: DataFrameColSource::Scalar(ds),
                    },
                );
            }
        } else {
            push_standalone_dataset(ds, ds_table, Some((shape, datatype)), out)?;
        }
    }

    let ordered_columns = order_dataframe_columns(raw_attrs, &mut columns_by_name);
    Ok(Hdf5DataFrame {
        table: df_table.to_owned(),
        columns: ordered_columns,
        meta,
    })
}

fn push_standalone_dataset(
    dataset: Dataset,
    table: String,
    cached_meta: Option<(Vec<u64>, Datatype)>,
    out: &mut DiscoveredHdf5,
) -> Result<(), DripError> {
    let (shape, datatype) = match cached_meta {
        Some(v) => v,
        None => (
            dataset
                .shape()
                .map_err(|e| DripError::Hdf5(e.to_string()))?,
            dataset
                .datatype()
                .map_err(|e| DripError::Hdf5(e.to_string()))?,
        ),
    };
    let attrs = dataset
        .attrs()
        .map_err(|e| DripError::Hdf5(e.to_string()))?;
    out.dataset_tables.push(table.clone());
    out.standalones.push(Hdf5Standalone {
        table,
        dataset,
        shape,
        datatype,
        meta: sort_attrs(&attrs),
    });
    Ok(())
}

fn order_dataframe_columns(
    attrs: &BTreeMap<String, AttrValue>,
    columns_by_name: &mut BTreeMap<String, DataFrameColumn>,
) -> Vec<DataFrameColumn> {
    let mut ordered = Vec::with_capacity(columns_by_name.len());

    // Place index column first (`_index` attribute value or literal `_index` dataset).
    if let Some(index_name) = attrs.get("_index").and_then(|v| v.as_str())
        && let Some(col) = columns_by_name.remove(index_name)
    {
        ordered.push(col);
    }
    if let Some(col) = columns_by_name.remove("_index") {
        ordered.push(col);
    }

    // Place columns listed in `column-order` in declared order.
    if let Some(col_order) = attrs.get("column-order") {
        for name in attr_string_list(col_order) {
            if let Some(col) = columns_by_name.remove(name.as_str()) {
                ordered.push(col);
            }
        }
    }

    // Append any remaining columns in sorted name order.
    let remaining: Vec<String> = columns_by_name.keys().cloned().collect();
    for name in remaining {
        if let Some(col) = columns_by_name.remove(&name) {
            ordered.push(col);
        }
    }
    ordered
}

#[allow(clippy::too_many_arguments)]
fn is_dataframe_group(attrs: &BTreeMap<String, AttrValue>) -> bool {
    if attrs
        .get("encoding-type")
        .and_then(|v| v.as_str())
        .is_some_and(|s| s.eq_ignore_ascii_case("dataframe"))
    {
        return true;
    }
    attrs.contains_key("column-order")
}

fn is_categorical_group(attrs: &BTreeMap<String, AttrValue>, datasets: &[String]) -> bool {
    if attrs
        .get("encoding-type")
        .and_then(|v| v.as_str())
        .is_some_and(|s| s.eq_ignore_ascii_case("categorical"))
    {
        return datasets.iter().any(|d| d == "categories") && datasets.iter().any(|d| d == "codes");
    }
    datasets.iter().any(|d| d == "categories") && datasets.iter().any(|d| d == "codes")
}

fn is_integer_datatype(datatype: &Datatype) -> bool {
    matches!(
        datatype.numeric_kind(),
        Some(
            NumericKind::I8
                | NumericKind::I16
                | NumericKind::I32
                | NumericKind::I64
                | NumericKind::U8
                | NumericKind::U16
                | NumericKind::U32
                | NumericKind::U64
        )
    )
}

fn join_hdf5_path(parent: &str, child: &str) -> String {
    if parent.is_empty() {
        child.to_owned()
    } else {
        format!("{parent}/{child}")
    }
}

fn sort_attrs(attrs: &BTreeMap<String, AttrValue>) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = attrs
        .iter()
        .map(|(k, v)| (k.clone(), format_attr_value(v)))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn attr_string_list(val: &AttrValue) -> Vec<String> {
    if let Some(s) = val.as_str() {
        return vec![s.to_owned()];
    }
    if let Some(arr) = val.as_strings() {
        return arr.to_vec();
    }
    Vec::new()
}

fn format_attr_value(val: &AttrValue) -> String {
    match val {
        AttrValue::F32(v) => v.to_string(),
        AttrValue::F64(v) => v.to_string(),
        AttrValue::I8(v) => v.to_string(),
        AttrValue::I16(v) => v.to_string(),
        AttrValue::I32(v) => v.to_string(),
        AttrValue::I64(v) => v.to_string(),
        AttrValue::U8(v) => v.to_string(),
        AttrValue::U16(v) => v.to_string(),
        AttrValue::U32(v) => v.to_string(),
        AttrValue::U64(v) => v.to_string(),
        AttrValue::F32Array(v) => format_slice_display(v),
        AttrValue::F64Array(v) => format_slice_display(v),
        AttrValue::I8Array(v) => format_slice_display(v),
        AttrValue::I16Array(v) => format_slice_display(v),
        AttrValue::I32Array(v) => format_slice_display(v),
        AttrValue::I64Array(v) => format_slice_display(v),
        AttrValue::U8Array(v) => format_slice_display(v),
        AttrValue::U16Array(v) => format_slice_display(v),
        AttrValue::U32Array(v) => format_slice_display(v),
        AttrValue::U64Array(v) => format_slice_display(v),
        AttrValue::String(s)
        | AttrValue::StringSized { value: s, .. }
        | AttrValue::AsciiString(s)
        | AttrValue::AsciiStringSized { value: s, .. }
        | AttrValue::VarLenString(s)
        | AttrValue::VarLenAsciiString(s) => s.clone(),
        AttrValue::StringArray(vals)
        | AttrValue::StringArraySized { values: vals, .. }
        | AttrValue::AsciiStringArray(vals)
        | AttrValue::AsciiStringArraySized { values: vals, .. }
        | AttrValue::VarLenAsciiCharArray(vals)
        | AttrValue::VarLenStringArray(vals)
        | AttrValue::VarLenAsciiStringArray(vals) => format!("[{}]", vals.join(", ")),
        _ => String::new(),
    }
}

fn format_slice_display<T: ToString>(items: &[T]) -> String {
    let parts: Vec<String> = items.iter().map(ToString::to_string).collect();
    format!("[{}]", parts.join(", "))
}
