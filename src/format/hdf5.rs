//! Pure-Rust HDF5 search adapter (`.h5`, `.hdf5`, `.h5ad`, `.h5mu`, `.loom`, `.nc` NetCDF-4).
//!
//! Discovers groups and datasets recursively via `hdf5-pure`, treats AnnData / MuData DataFrame
//! groups (including `{categories, codes}` and legacy `__categories` encodings) as tabular tables,
//! exposes Compound datasets as multi-column tables, searches group/dataset attributes as
//! `MatchKind::Metadata`, and skips dense numeric matrices unless `--all-types` is enabled.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use hdf5_pure::{
    AttrValue, CompoundMember, DType, Dataset, Datatype, DatatypeByteOrder, EnumMember, File,
    Group, StringPadding,
};

use crate::error::DripError;
use crate::format::{FileSearchOptions, emit_table_matches};
use crate::matcher::{ColumnFilter, FieldPredicate, Matcher, SearchQuery};
use crate::model::{FileStats, MatchKind, MatchSpan, SearchEvent};

use super::container::normalize_container_table;

/// Maximum nested group depth traversed inside an HDF5 container.
const MAX_HDF5_DEPTH: usize = 32;

/// Maximum element count scanned in rank >= 2 dense matrix datasets (memory/time safety cap).
const MAX_MATRIX_ELEMENTS: u64 = 1_000_000;

/// Column name used for standalone non-compound datasets.
const SCALAR_VALUE_COLUMN: &str = "value";

/// Search an HDF5 file on disk with cancellation support.
pub fn search_hdf5_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    search_hdf5_path(path, &[], path, query, opts, cancel, sink)
}

/// Search an HDF5 file stored at `fs_path` while tagging emitted events with `path` and `archive_path`.
pub(crate) fn search_hdf5_path(
    path: &Path,
    archive_path: &[String],
    fs_path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    if cancel.load(Ordering::Relaxed) {
        return Ok(FileStats::default());
    }
    let file = File::open_streaming(fs_path).map_err(|e| DripError::Hdf5(e.to_string()))?;
    search_hdf5_file(path, archive_path, &file, query, opts, cancel, sink)
}

/// Search an in-memory HDF5 buffer (used for archive members extracted into memory).
pub(crate) fn search_hdf5_bytes(
    path: &Path,
    archive_path: &[String],
    bytes: Vec<u8>,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    if cancel.load(Ordering::Relaxed) {
        return Ok(FileStats::default());
    }
    let file = File::from_bytes(bytes).map_err(|e| DripError::Hdf5(e.to_string()))?;
    search_hdf5_file(path, archive_path, &file, query, opts, cancel, sink)
}

struct DiscoveredHdf5 {
    group_tables: Vec<String>,
    dataset_tables: Vec<String>,
    root_meta: Vec<(String, String)>,
    group_meta: Vec<(String, Vec<(String, String)>)>,
    dataframes: Vec<Hdf5DataFrame>,
    standalones: Vec<Hdf5Standalone>,
}

struct Hdf5DataFrame {
    table: String,
    columns: Vec<DataFrameColumn>,
    meta: Vec<(String, String)>,
}

struct DataFrameColumn {
    name: String,
    dtype_str: String,
    source: DataFrameColSource,
}

enum DataFrameColSource {
    Scalar(Dataset),
    Categorical {
        categories: Dataset,
        codes: Dataset,
    },
}

struct Hdf5Standalone {
    table: String,
    dataset: Dataset,
    shape: Vec<u64>,
    dtype: DType,
    datatype: Datatype,
    meta: Vec<(String, String)>,
}

#[derive(Clone)]
enum ColumnCellValue {
    Text(String),
    Int(i64),
    UInt(u64),
    Float(f64),
    Missing,
}

enum StandaloneData {
    Strings(Vec<Option<String>>),
    Ints(Vec<i64>),
    UInts(Vec<u64>),
    Floats(Vec<f64>),
}

fn search_hdf5_file(
    path: &Path,
    archive_path: &[String],
    file: &File,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let col_filter = opts.effective_column_filter()?;
    let mut stats = FileStats::default();

    let mut discovered = DiscoveredHdf5 {
        group_tables: Vec::new(),
        dataset_tables: Vec::new(),
        root_meta: Vec::new(),
        group_meta: Vec::new(),
        dataframes: Vec::new(),
        standalones: Vec::new(),
    };

    let root = file.root();
    discover_group(&root, "", 0, cancel, &mut discovered)?;

    if cancel.load(Ordering::Relaxed) {
        return Ok(stats);
    }

    // Pass 1: emit MatchKind::Table before per-table schema, metadata, and values.
    emit_table_matches(
        path,
        archive_path,
        discovered
            .group_tables
            .iter()
            .map(|t| Cow::Borrowed(t.as_str())),
        "group",
        query,
        &col_filter,
        opts,
        &mut stats,
        cancel,
        sink,
    );
    emit_table_matches(
        path,
        archive_path,
        discovered
            .dataset_tables
            .iter()
            .map(|t| Cow::Borrowed(t.as_str())),
        "dataset",
        query,
        &col_filter,
        opts,
        &mut stats,
        cancel,
        sink,
    );

    if limit_or_cancel(opts, &stats, cancel) {
        return Ok(stats);
    }

    // Pass 2a: file-level (root) and non-DataFrame group metadata.
    if let SearchQuery::Pattern(matcher) = query
        && opts.scope.metadata
    {
        emit_metadata_entries(
            path,
            archive_path,
            None,
            &discovered.root_meta,
            matcher,
            opts,
            &mut stats,
            cancel,
            sink,
        );
        for (group_table, meta) in &discovered.group_meta {
            if limit_or_cancel(opts, &stats, cancel) {
                return Ok(stats);
            }
            emit_metadata_entries(
                path,
                archive_path,
                Some(group_table.as_str()),
                meta,
                matcher,
                opts,
                &mut stats,
                cancel,
                sink,
            );
        }
    }

    // Pass 2b: AnnData / MuData DataFrame groups.
    for df in &discovered.dataframes {
        if limit_or_cancel(opts, &stats, cancel) {
            return Ok(stats);
        }
        search_dataframe(path, archive_path, df, query, &col_filter, opts, &mut stats, cancel, sink)?;
    }

    // Pass 2c: standalone and Compound datasets.
    for ds in &discovered.standalones {
        if limit_or_cancel(opts, &stats, cancel) {
            return Ok(stats);
        }
        search_standalone_dataset(
            path,
            archive_path,
            ds,
            query,
            &col_filter,
            opts,
            &mut stats,
            cancel,
            sink,
        )?;
    }

    Ok(stats)
}

fn discover_group(
    group: &Group,
    raw_path: &str,
    depth: usize,
    cancel: &AtomicBool,
    out: &mut DiscoveredHdf5,
) -> Result<(), DripError> {
    if cancel.load(Ordering::Relaxed) {
        return Ok(());
    }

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
    let mut child_datasets = group.datasets().map_err(|e| DripError::Hdf5(e.to_string()))?;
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
        return Ok(());
    }

    for sub_name in &child_groups {
        if cancel.load(Ordering::Relaxed) {
            return Ok(());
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
    raw_attrs: &HashMap<String, AttrValue>,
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
        let dtype = ds.dtype().map_err(|e| DripError::Hdf5(e.to_string()))?;

        if shape.len() <= 1 && !matches!(dtype, DType::Compound(_)) {
            let ds_attrs = ds.attrs().map_err(|e| DripError::Hdf5(e.to_string()))?;
            for (k, v) in sort_attrs(&ds_attrs) {
                meta.push((format!("{ds_name}.{k}"), v));
            }
            if let Some(cat_ds) = legacy_cats.remove(ds_name)
                && is_integer_dtype(&dtype)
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
                        dtype_str: format_dtype(&dtype, &shape),
                        source: DataFrameColSource::Scalar(ds),
                    },
                );
            }
        } else {
            push_standalone_dataset(ds, ds_table, Some((shape, dtype)), out)?;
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
    cached_meta: Option<(Vec<u64>, DType)>,
    out: &mut DiscoveredHdf5,
) -> Result<(), DripError> {
    let (shape, dtype) = match cached_meta {
        Some(v) => v,
        None => (
            dataset.shape().map_err(|e| DripError::Hdf5(e.to_string()))?,
            dataset.dtype().map_err(|e| DripError::Hdf5(e.to_string()))?,
        ),
    };
    let datatype = dataset
        .datatype()
        .map_err(|e| DripError::Hdf5(e.to_string()))?;
    let attrs = dataset.attrs().map_err(|e| DripError::Hdf5(e.to_string()))?;
    out.dataset_tables.push(table.clone());
    out.standalones.push(Hdf5Standalone {
        table,
        dataset,
        shape,
        dtype,
        datatype,
        meta: sort_attrs(&attrs),
    });
    Ok(())
}

fn order_dataframe_columns(
    attrs: &HashMap<String, AttrValue>,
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
fn search_dataframe(
    path: &Path,
    archive_path: &[String],
    df: &Hdf5DataFrame,
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    match query {
        SearchQuery::Pattern(matcher) => {
            if opts.scope.schema {
                for col in &df.columns {
                    if limit_or_cancel(opts, stats, cancel) {
                        return Ok(());
                    }
                    if !col_filter.matches_flat(&col.name) {
                        continue;
                    }
                    let spans = matcher.find_spans(&col.name);
                    if !spans.is_empty() {
                        stats.schema_matches += 1;
                        sink(SearchEvent::Match {
                            path: path.to_path_buf(),
                            archive_path: archive_path.to_vec(),
                            table: Some(df.table.clone()),
                            kind: MatchKind::Schema {
                                column: col.name.clone(),
                                field_path: None,
                                data_type: col.dtype_str.clone(),
                                spans,
                            },
                        });
                    }
                }
            }

            if opts.scope.metadata {
                emit_metadata_entries(
                    path,
                    archive_path,
                    Some(df.table.as_str()),
                    &df.meta,
                    matcher,
                    opts,
                    stats,
                    cancel,
                    sink,
                );
            }

            if !opts.scope.values || limit_or_cancel(opts, stats, cancel) {
                return Ok(());
            }

            let mut max_rows = 0u64;
            let mut scanned_any = false;

            for col in &df.columns {
                if limit_or_cancel(opts, stats, cancel) {
                    break;
                }
                if !col_filter.matches_flat(&col.name) {
                    continue;
                }
                let scanned_rows = search_df_col_pattern(
                    path,
                    archive_path,
                    &df.table,
                    col,
                    matcher,
                    opts,
                    stats,
                    cancel,
                    sink,
                )?;
                if let Some(rows) = scanned_rows {
                    scanned_any = true;
                    max_rows = max_rows.max(rows);
                    stats.columns_scanned += 1;
                }
            }

            if scanned_any {
                stats.rows_scanned += max_rows;
            }
        }
        SearchQuery::Where(preds) => {
            search_dataframe_where(
                path,
                archive_path,
                df,
                preds,
                col_filter,
                opts,
                stats,
                cancel,
                sink,
            )?;
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn search_df_col_pattern(
    path: &Path,
    archive_path: &[String],
    table: &str,
    col: &DataFrameColumn,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<Option<u64>, DripError> {
    match &col.source {
        DataFrameColSource::Categorical { categories, codes } => {
            let cat_strs = read_dataset_text_values(categories, opts.all_types)?;
            let code_vals = read_codes_i64(codes)?;

            // Precompute matcher spans once per distinct category label.
            let mut cat_hits: Vec<Option<Vec<MatchSpan>>> = Vec::with_capacity(cat_strs.len());
            let mut any_cat_matches = false;
            for cat in &cat_strs {
                let spans = cat
                    .as_deref()
                    .map(|s| matcher.find_spans(s))
                    .unwrap_or_default();
                if !spans.is_empty() {
                    any_cat_matches = true;
                    cat_hits.push(Some(spans));
                } else {
                    cat_hits.push(None);
                }
            }

            let row_count = code_vals.len() as u64;
            if !any_cat_matches {
                return Ok(Some(row_count));
            }

            for (row_idx, &code) in code_vals.iter().enumerate() {
                if (row_idx & 1023) == 0 && cancel.load(Ordering::Relaxed) {
                    break;
                }
                if opts
                    .max_count
                    .is_some_and(|limit| stats.total_matches() >= limit)
                {
                    break;
                }
                if code < 0 {
                    continue;
                }
                let Ok(cat_idx) = usize::try_from(code) else {
                    continue;
                };
                let Some(Some(spans)) = cat_hits.get(cat_idx) else {
                    continue;
                };
                let Some(Some(label)) = cat_strs.get(cat_idx) else {
                    continue;
                };
                stats.value_matches += 1;
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
                    archive_path: archive_path.to_vec(),
                    table: Some(table.to_owned()),
                    kind: MatchKind::Value {
                        row: row_idx as u64,
                        column: col.name.clone(),
                        field_path: None,
                        value: label.clone(),
                        spans: spans.clone(),
                    },
                });
            }
            Ok(Some(row_count))
        }
        DataFrameColSource::Scalar(ds) => {
            let dtype = ds.dtype().map_err(|e| DripError::Hdf5(e.to_string()))?;
            if !opts.all_types && !is_text_like_dtype(&dtype) {
                return Ok(None);
            }
            let values = read_dataset_text_values(ds, opts.all_types)?;
            let row_count = values.len() as u64;
            emit_text_value_hits(
                path,
                archive_path,
                table,
                &col.name,
                values,
                matcher,
                opts,
                stats,
                cancel,
                sink,
            );
            Ok(Some(row_count))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn search_dataframe_where(
    path: &Path,
    archive_path: &[String],
    df: &Hdf5DataFrame,
    preds: &[FieldPredicate],
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    let mut per_pred_cols: Vec<Vec<usize>> = Vec::with_capacity(preds.len());
    let mut unique_cols = HashSet::new();

    for pred in preds {
        let mut matched_cols = Vec::new();
        for (idx, col) in df.columns.iter().enumerate() {
            if col_filter.matches_flat(&col.name) && pred.matches_column(&col.name) {
                matched_cols.push(idx);
                unique_cols.insert(idx);
            }
        }
        if matched_cols.is_empty() {
            return Ok(());
        }
        per_pred_cols.push(matched_cols);
    }

    // Projection: materialize only the referenced columns.
    let mut loaded: HashMap<usize, Vec<ColumnCellValue>> = HashMap::with_capacity(unique_cols.len());
    let mut max_rows = 0usize;
    for &col_idx in &unique_cols {
        if cancel.load(Ordering::Relaxed) {
            return Ok(());
        }
        let cells = read_df_column_cells(&df.columns[col_idx])?;
        max_rows = max_rows.max(cells.len());
        loaded.insert(col_idx, cells);
    }

    stats.columns_scanned += unique_cols.len();

    for row_idx in 0..max_rows {
        let row_num = row_idx as u64;
        if (row_num & 1023) == 0 && cancel.load(Ordering::Relaxed) {
            break;
        }
        if opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }

        eval_where_row(
            path,
            archive_path,
            &df.table,
            row_num,
            preds,
            &per_pred_cols,
            |col_idx| &df.columns[col_idx].name,
            |col_idx| {
                loaded
                    .get(&col_idx)
                    .and_then(|vals| vals.get(row_idx))
                    .cloned()
                    .unwrap_or(ColumnCellValue::Missing)
            },
            opts,
            stats,
            sink,
        );
        stats.rows_scanned += 1;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn search_standalone_dataset(
    path: &Path,
    archive_path: &[String],
    ds: &Hdf5Standalone,
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    if let Datatype::Compound { size, members } = &ds.datatype {
        return search_compound_dataset(
            path,
            archive_path,
            ds,
            *size as usize,
            members,
            query,
            col_filter,
            opts,
            stats,
            cancel,
            sink,
        );
    }

    let dtype_str = format_dtype(&ds.dtype, &ds.shape);
    let total_elements = shape_element_count(&ds.shape);
    let is_matrix = ds.shape.len() >= 2;
    let is_numeric_or_other = !is_text_like_dtype(&ds.dtype);

    match query {
        SearchQuery::Pattern(matcher) => {
            if opts.scope.schema && col_filter.matches_flat(SCALAR_VALUE_COLUMN) {
                let spans = matcher.find_spans(SCALAR_VALUE_COLUMN);
                if !spans.is_empty() && !limit_or_cancel(opts, stats, cancel) {
                    stats.schema_matches += 1;
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
                        archive_path: archive_path.to_vec(),
                        table: Some(ds.table.clone()),
                        kind: MatchKind::Schema {
                            column: SCALAR_VALUE_COLUMN.to_owned(),
                            field_path: None,
                            data_type: dtype_str,
                            spans,
                        },
                    });
                }
            }

            if opts.scope.metadata && !limit_or_cancel(opts, stats, cancel) {
                emit_metadata_entries(
                    path,
                    archive_path,
                    Some(ds.table.as_str()),
                    &ds.meta,
                    matcher,
                    opts,
                    stats,
                    cancel,
                    sink,
                );
            }

            if !opts.scope.values
                || limit_or_cancel(opts, stats, cancel)
                || !col_filter.matches_flat(SCALAR_VALUE_COLUMN)
            {
                return Ok(());
            }

            // Skip dense numeric arrays/matrices by default unless `--all-types` is requested.
            if is_numeric_or_other && !opts.all_types {
                return Ok(());
            }

            if is_matrix && total_elements > MAX_MATRIX_ELEMENTS {
                emit_matrix_cap_warning(path, archive_path, &ds.table, total_elements, sink);
                return Ok(());
            }

            let values = read_dataset_text_values(&ds.dataset, opts.all_types)?;
            let count = values.len() as u64;
            stats.columns_scanned += 1;
            stats.rows_scanned += count;
            emit_text_value_hits(
                path,
                archive_path,
                &ds.table,
                SCALAR_VALUE_COLUMN,
                values,
                matcher,
                opts,
                stats,
                cancel,
                sink,
            );
        }
        SearchQuery::Where(preds) => {
            let mut per_pred_cols: Vec<Vec<usize>> = Vec::with_capacity(preds.len());
            for pred in preds {
                if col_filter.matches_flat(SCALAR_VALUE_COLUMN)
                    && pred.matches_column(SCALAR_VALUE_COLUMN)
                {
                    per_pred_cols.push(vec![0]);
                } else {
                    return Ok(());
                }
            }

            if is_matrix && total_elements > MAX_MATRIX_ELEMENTS {
                emit_matrix_cap_warning(path, archive_path, &ds.table, total_elements, sink);
                return Ok(());
            }

            let cells = read_standalone_cells(&ds.dataset, &ds.dtype)?;
            stats.columns_scanned += 1;
            for (row_idx, cell) in cells.into_iter().enumerate() {
                let row_num = row_idx as u64;
                if (row_num & 1023) == 0 && cancel.load(Ordering::Relaxed) {
                    break;
                }
                if opts
                    .max_count
                    .is_some_and(|limit| stats.total_matches() >= limit)
                {
                    break;
                }
                eval_where_row(
                    path,
                    archive_path,
                    &ds.table,
                    row_num,
                    preds,
                    &per_pred_cols,
                    |_| SCALAR_VALUE_COLUMN,
                    |_| cell.clone(),
                    opts,
                    stats,
                    sink,
                );
                stats.rows_scanned += 1;
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn search_compound_dataset(
    path: &Path,
    archive_path: &[String],
    ds: &Hdf5Standalone,
    elem_size: usize,
    members: &[CompoundMember],
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    let total_elements = shape_element_count(&ds.shape);
    if total_elements > MAX_MATRIX_ELEMENTS {
        emit_matrix_cap_warning(path, archive_path, &ds.table, total_elements, sink);
        return Ok(());
    }

    match query {
        SearchQuery::Pattern(matcher) => {
            if opts.scope.schema {
                for member in members {
                    if limit_or_cancel(opts, stats, cancel) {
                        return Ok(());
                    }
                    if !col_filter.matches_flat(&member.name) {
                        continue;
                    }
                    let spans = matcher.find_spans(&member.name);
                    if !spans.is_empty() {
                        stats.schema_matches += 1;
                        sink(SearchEvent::Match {
                            path: path.to_path_buf(),
                            archive_path: archive_path.to_vec(),
                            table: Some(ds.table.clone()),
                            kind: MatchKind::Schema {
                                column: member.name.clone(),
                                field_path: None,
                                data_type: format_datatype(&member.datatype),
                                spans,
                            },
                        });
                    }
                }
            }

            if opts.scope.metadata && !limit_or_cancel(opts, stats, cancel) {
                emit_metadata_entries(
                    path,
                    archive_path,
                    Some(ds.table.as_str()),
                    &ds.meta,
                    matcher,
                    opts,
                    stats,
                    cancel,
                    sink,
                );
            }

            if !opts.scope.values || limit_or_cancel(opts, stats, cancel) || elem_size == 0 {
                return Ok(());
            }

            let selected_indices: Vec<usize> = members
                .iter()
                .enumerate()
                .filter(|(_, m)| {
                    col_filter.matches_flat(&m.name)
                        && (opts.all_types || is_text_like_datatype(&m.datatype))
                })
                .map(|(i, _)| i)
                .collect();

            if selected_indices.is_empty() {
                return Ok(());
            }

            let raw = ds
                .dataset
                .read_raw()
                .map_err(|e| DripError::Hdf5(e.to_string()))?;
            let row_count = raw.len() / elem_size;
            stats.columns_scanned += selected_indices.len();

            for row_idx in 0..row_count {
                let row_num = row_idx as u64;
                if (row_num & 1023) == 0 && cancel.load(Ordering::Relaxed) {
                    break;
                }
                if opts
                    .max_count
                    .is_some_and(|limit| stats.total_matches() >= limit)
                {
                    break;
                }
                let record = &raw[row_idx * elem_size..(row_idx + 1) * elem_size];
                for &col_idx in &selected_indices {
                    if opts
                        .max_count
                        .is_some_and(|limit| stats.total_matches() >= limit)
                    {
                        break;
                    }
                    let member = &members[col_idx];
                    let Some(val) = decode_compound_member_text(record, member, opts.all_types)
                    else {
                        continue;
                    };
                    let spans = matcher.find_spans(&val);
                    if !spans.is_empty() {
                        stats.value_matches += 1;
                        sink(SearchEvent::Match {
                            path: path.to_path_buf(),
                            archive_path: archive_path.to_vec(),
                            table: Some(ds.table.clone()),
                            kind: MatchKind::Value {
                                row: row_num,
                                column: member.name.clone(),
                                field_path: None,
                                value: val,
                                spans,
                            },
                        });
                    }
                }
                stats.rows_scanned += 1;
            }
        }
        SearchQuery::Where(preds) => {
            if elem_size == 0 {
                return Ok(());
            }
            let mut per_pred_cols: Vec<Vec<usize>> = Vec::with_capacity(preds.len());
            let mut unique_cols = HashSet::new();
            for pred in preds {
                let mut matched = Vec::new();
                for (idx, member) in members.iter().enumerate() {
                    if col_filter.matches_flat(&member.name) && pred.matches_column(&member.name) {
                        matched.push(idx);
                        unique_cols.insert(idx);
                    }
                }
                if matched.is_empty() {
                    return Ok(());
                }
                per_pred_cols.push(matched);
            }

            let raw = ds
                .dataset
                .read_raw()
                .map_err(|e| DripError::Hdf5(e.to_string()))?;
            let row_count = raw.len() / elem_size;
            stats.columns_scanned += unique_cols.len();

            for row_idx in 0..row_count {
                let row_num = row_idx as u64;
                if (row_num & 1023) == 0 && cancel.load(Ordering::Relaxed) {
                    break;
                }
                if opts
                    .max_count
                    .is_some_and(|limit| stats.total_matches() >= limit)
                {
                    break;
                }
                let record = &raw[row_idx * elem_size..(row_idx + 1) * elem_size];
                eval_where_row(
                    path,
                    archive_path,
                    &ds.table,
                    row_num,
                    preds,
                    &per_pred_cols,
                    |col_idx| &members[col_idx].name,
                    |col_idx| decode_compound_member_cell(record, &members[col_idx]),
                    opts,
                    stats,
                    sink,
                );
                stats.rows_scanned += 1;
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn eval_where_row<'a>(
    path: &Path,
    archive_path: &[String],
    table: &str,
    row_num: u64,
    preds: &[FieldPredicate],
    per_pred_cols: &[Vec<usize>],
    col_name: impl Fn(usize) -> &'a str,
    cell_at: impl Fn(usize) -> ColumnCellValue,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    sink: &mut dyn FnMut(SearchEvent),
) {
    if preds.len() == 1 {
        let pred = &preds[0];
        for &col_idx in &per_pred_cols[0] {
            if opts
                .max_count
                .is_some_and(|limit| stats.total_matches() >= limit)
            {
                break;
            }
            if let Some(val) = match_cell_predicate(pred, &cell_at(col_idx)) {
                stats.value_matches += 1;
                let len = val.len();
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
                    archive_path: archive_path.to_vec(),
                    table: Some(table.to_owned()),
                    kind: MatchKind::Value {
                        row: row_num,
                        column: col_name(col_idx).to_owned(),
                        field_path: None,
                        value: val,
                        spans: vec![MatchSpan { start: 0, end: len }],
                    },
                });
            }
        }
        return;
    }

    let mut row_hits: Vec<(usize, String)> = Vec::new();
    for (pred, pred_cols) in preds.iter().zip(per_pred_cols.iter()) {
        let mut this_pred_hit = false;
        for &col_idx in pred_cols {
            if let Some(val) = match_cell_predicate(pred, &cell_at(col_idx)) {
                this_pred_hit = true;
                row_hits.push((col_idx, val));
            }
        }
        if !this_pred_hit {
            return;
        }
    }

    for (col_idx, val) in row_hits {
        if opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }
        stats.value_matches += 1;
        let len = val.len();
        sink(SearchEvent::Match {
            path: path.to_path_buf(),
            archive_path: archive_path.to_vec(),
            table: Some(table.to_owned()),
            kind: MatchKind::Value {
                row: row_num,
                column: col_name(col_idx).to_owned(),
                field_path: None,
                value: val,
                spans: vec![MatchSpan { start: 0, end: len }],
            },
        });
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_text_value_hits(
    path: &Path,
    archive_path: &[String],
    table: &str,
    column: &str,
    values: Vec<Option<String>>,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) {
    for (row_idx, item) in values.into_iter().enumerate() {
        if (row_idx & 1023) == 0 && cancel.load(Ordering::Relaxed) {
            break;
        }
        if opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }
        let Some(val) = item else {
            continue;
        };
        let spans = matcher.find_spans(&val);
        if !spans.is_empty() {
            stats.value_matches += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                archive_path: archive_path.to_vec(),
                table: Some(table.to_owned()),
                kind: MatchKind::Value {
                    row: row_idx as u64,
                    column: column.to_owned(),
                    field_path: None,
                    value: val,
                    spans,
                },
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_metadata_entries(
    path: &Path,
    archive_path: &[String],
    table: Option<&str>,
    entries: &[(String, String)],
    matcher: &Matcher,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) {
    for (key, value) in entries {
        if cancel.load(Ordering::Relaxed)
            || opts
                .max_count
                .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }
        let key_spans = matcher.find_spans(key);
        let spans = matcher.find_spans(value);
        if !key_spans.is_empty() || !spans.is_empty() {
            stats.metadata_matches += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                archive_path: archive_path.to_vec(),
                table: table.map(str::to_owned),
                kind: MatchKind::Metadata {
                    key: key.clone(),
                    value: value.clone(),
                    key_spans,
                    spans,
                },
            });
        }
    }
}

fn emit_matrix_cap_warning(
    path: &Path,
    archive_path: &[String],
    table: &str,
    elements: u64,
    sink: &mut dyn FnMut(SearchEvent),
) {
    sink(SearchEvent::Warning {
        path: path.to_path_buf(),
        archive_path: archive_path.to_vec(),
        code: None,
        message: format!(
            "skipped matrix dataset `{table}` ({elements} elements exceeds {MAX_MATRIX_ELEMENTS} safety limit)"
        ),
    });
}

fn match_cell_predicate(pred: &FieldPredicate, cell: &ColumnCellValue) -> Option<String> {
    match cell {
        ColumnCellValue::Text(s) => pred.matches_text_cell(s).then(|| s.clone()),
        ColumnCellValue::Int(v) => (pred.value_i64() == Some(*v)).then(|| v.to_string()),
        ColumnCellValue::UInt(v) => (pred.value_u64() == Some(*v)).then(|| v.to_string()),
        ColumnCellValue::Float(v) => {
            (v.is_finite() && pred.value_f64() == Some(*v)).then(|| v.to_string())
        }
        ColumnCellValue::Missing => None,
    }
}

fn read_df_column_cells(col: &DataFrameColumn) -> Result<Vec<ColumnCellValue>, DripError> {
    match &col.source {
        DataFrameColSource::Scalar(ds) => {
            let dtype = ds.dtype().map_err(|e| DripError::Hdf5(e.to_string()))?;
            read_standalone_cells(ds, &dtype)
        }
        DataFrameColSource::Categorical { categories, codes } => {
            let cat_strs = read_dataset_text_values(categories, true)?;
            let code_vals = read_codes_i64(codes)?;
            Ok(code_vals
                .into_iter()
                .map(|code| {
                    if code < 0 {
                        ColumnCellValue::Missing
                    } else if let Some(Some(label)) =
                        usize::try_from(code).ok().and_then(|i| cat_strs.get(i))
                    {
                        ColumnCellValue::Text(label.clone())
                    } else {
                        ColumnCellValue::Missing
                    }
                })
                .collect())
        }
    }
}

fn read_standalone_cells(ds: &Dataset, dtype: &DType) -> Result<Vec<ColumnCellValue>, DripError> {
    match read_typed_data(ds, dtype, true)? {
        StandaloneData::Strings(vals) => Ok(vals
            .into_iter()
            .map(|o| o.map_or(ColumnCellValue::Missing, ColumnCellValue::Text))
            .collect()),
        StandaloneData::Ints(vals) => Ok(vals.into_iter().map(ColumnCellValue::Int).collect()),
        StandaloneData::UInts(vals) => Ok(vals.into_iter().map(ColumnCellValue::UInt).collect()),
        StandaloneData::Floats(vals) => Ok(vals.into_iter().map(ColumnCellValue::Float).collect()),
    }
}

fn read_dataset_text_values(
    ds: &Dataset,
    include_numeric: bool,
) -> Result<Vec<Option<String>>, DripError> {
    let dtype = ds.dtype().map_err(|e| DripError::Hdf5(e.to_string()))?;
    match read_typed_data(ds, &dtype, include_numeric)? {
        StandaloneData::Strings(vals) => Ok(vals),
        StandaloneData::Ints(vals) => Ok(vals.into_iter().map(|v| Some(v.to_string())).collect()),
        StandaloneData::UInts(vals) => Ok(vals.into_iter().map(|v| Some(v.to_string())).collect()),
        StandaloneData::Floats(vals) => Ok(vals
            .into_iter()
            .map(|v| v.is_finite().then(|| v.to_string()))
            .collect()),
    }
}

fn read_typed_data(
    ds: &Dataset,
    dtype: &DType,
    include_numeric: bool,
) -> Result<StandaloneData, DripError> {
    let map_err = |e: hdf5_pure::Error| DripError::Hdf5(e.to_string());
    match dtype {
        DType::String | DType::VariableLengthString => Ok(StandaloneData::Strings(
            ds.read_string()
                .map_err(map_err)?
                .into_iter()
                .map(Some)
                .collect(),
        )),
        DType::Enum(variants) => {
            let dt = ds.datatype().map_err(map_err)?;
            let raw = ds.read_raw().map_err(map_err)?;
            let vals = decode_enum_dataset(&raw, &dt, variants);
            Ok(StandaloneData::Strings(vals))
        }
        DType::I8 if include_numeric => Ok(StandaloneData::Ints(
            ds.read_i8().map_err(map_err)?.into_iter().map(i64::from).collect(),
        )),
        DType::I16 if include_numeric => Ok(StandaloneData::Ints(
            ds.read_i16().map_err(map_err)?.into_iter().map(i64::from).collect(),
        )),
        DType::I32 if include_numeric => Ok(StandaloneData::Ints(
            ds.read_i32().map_err(map_err)?.into_iter().map(i64::from).collect(),
        )),
        DType::I64 if include_numeric => {
            Ok(StandaloneData::Ints(ds.read_i64().map_err(map_err)?))
        }
        DType::U8 if include_numeric => Ok(StandaloneData::UInts(
            ds.read_u8().map_err(map_err)?.into_iter().map(u64::from).collect(),
        )),
        DType::U16 if include_numeric => Ok(StandaloneData::UInts(
            ds.read_u16().map_err(map_err)?.into_iter().map(u64::from).collect(),
        )),
        DType::U32 if include_numeric => Ok(StandaloneData::UInts(
            ds.read_u32().map_err(map_err)?.into_iter().map(u64::from).collect(),
        )),
        DType::U64 if include_numeric => {
            Ok(StandaloneData::UInts(ds.read_u64().map_err(map_err)?))
        }
        DType::F32 if include_numeric => Ok(StandaloneData::Floats(
            ds.read_f32()
                .map_err(map_err)?
                .into_iter()
                .map(f64::from)
                .collect(),
        )),
        DType::F64 if include_numeric => {
            Ok(StandaloneData::Floats(ds.read_f64().map_err(map_err)?))
        }
        _ => Ok(StandaloneData::Strings(Vec::new())),
    }
}

fn read_codes_i64(ds: &Dataset) -> Result<Vec<i64>, DripError> {
    let dtype = ds.dtype().map_err(|e| DripError::Hdf5(e.to_string()))?;
    let map_err = |e: hdf5_pure::Error| DripError::Hdf5(e.to_string());
    match dtype {
        DType::I8 => Ok(ds.read_i8().map_err(map_err)?.into_iter().map(i64::from).collect()),
        DType::I16 => Ok(ds.read_i16().map_err(map_err)?.into_iter().map(i64::from).collect()),
        DType::I32 => Ok(ds.read_i32().map_err(map_err)?.into_iter().map(i64::from).collect()),
        DType::I64 => ds.read_i64().map_err(map_err),
        DType::U8 => Ok(ds.read_u8().map_err(map_err)?.into_iter().map(i64::from).collect()),
        DType::U16 => Ok(ds.read_u16().map_err(map_err)?.into_iter().map(i64::from).collect()),
        DType::U32 => Ok(ds.read_u32().map_err(map_err)?.into_iter().map(i64::from).collect()),
        DType::U64 => Ok(ds
            .read_u64()
            .map_err(map_err)?
            .into_iter()
            .map(|v| i64::try_from(v).unwrap_or(-1))
            .collect()),
        _ => Ok(Vec::new()),
    }
}

fn decode_enum_dataset(raw: &[u8], dt: &Datatype, variants: &[String]) -> Vec<Option<String>> {
    let Datatype::Enumeration {
        size,
        base_type,
        members,
    } = dt
    else {
        return Vec::new();
    };
    let elem_size = *size as usize;
    if elem_size == 0 {
        return Vec::new();
    }
    let _ = variants;
    raw.chunks_exact(elem_size)
        .map(|chunk| decode_enum_bytes(chunk, base_type, members))
        .collect()
}

fn decode_compound_member_text(
    record: &[u8],
    member: &CompoundMember,
    include_numeric: bool,
) -> Option<String> {
    let offset = usize::try_from(member.byte_offset).ok()?;
    let slice = record.get(offset..)?;
    match &member.datatype {
        Datatype::String { size, padding, .. } => {
            let bytes = slice.get(..*size as usize)?;
            Some(decode_fixed_string(bytes, padding))
        }
        Datatype::Enumeration {
            size,
            base_type,
            members,
        } => {
            let bytes = slice.get(..*size as usize)?;
            decode_enum_bytes(bytes, base_type, members)
        }
        Datatype::FixedPoint(fp) if include_numeric => {
            let len = fp.size().get() as usize;
            let bytes = slice.get(..len)?;
            decode_fixed_point_cell(bytes, fp.layout().signed(), fp.byte_order()).map(|c| match c {
                ColumnCellValue::Int(v) => v.to_string(),
                ColumnCellValue::UInt(v) => v.to_string(),
                _ => String::new(),
            })
        }
        Datatype::FloatingPoint(fp) if include_numeric => {
            let len = fp.size().get() as usize;
            let bytes = slice.get(..len)?;
            let f = decode_float(bytes, fp.byte_order())?;
            f.is_finite().then(|| f.to_string())
        }
        _ => None,
    }
}

fn decode_compound_member_cell(record: &[u8], member: &CompoundMember) -> ColumnCellValue {
    let Ok(offset) = usize::try_from(member.byte_offset) else {
        return ColumnCellValue::Missing;
    };
    let Some(slice) = record.get(offset..) else {
        return ColumnCellValue::Missing;
    };
    match &member.datatype {
        Datatype::String { size, padding, .. } => slice
            .get(..*size as usize)
            .map_or(ColumnCellValue::Missing, |bytes| {
                ColumnCellValue::Text(decode_fixed_string(bytes, padding))
            }),
        Datatype::Enumeration {
            size,
            base_type,
            members,
        } => slice
            .get(..*size as usize)
            .and_then(|bytes| decode_enum_bytes(bytes, base_type, members))
            .map_or(ColumnCellValue::Missing, ColumnCellValue::Text),
        Datatype::FixedPoint(fp) => {
            let len = fp.size().get() as usize;
            slice
                .get(..len)
                .and_then(|b| decode_fixed_point_cell(b, fp.layout().signed(), fp.byte_order()))
                .unwrap_or(ColumnCellValue::Missing)
        }
        Datatype::FloatingPoint(fp) => {
            let len = fp.size().get() as usize;
            slice
                .get(..len)
                .and_then(|b| decode_float(b, fp.byte_order()))
                .filter(|f| f.is_finite())
                .map_or(ColumnCellValue::Missing, ColumnCellValue::Float)
        }
        _ => ColumnCellValue::Missing,
    }
}

fn decode_fixed_string(bytes: &[u8], padding: &StringPadding) -> String {
    let trimmed = match padding {
        StringPadding::NullTerminate => {
            let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
            &bytes[..end]
        }
        StringPadding::NullPad => {
            let end = bytes
                .iter()
                .rposition(|&b| b != 0)
                .map_or(0, |idx| idx + 1);
            &bytes[..end]
        }
        StringPadding::SpacePad => {
            let end = bytes
                .iter()
                .rposition(|&b| b != b' ' && b != 0)
                .map_or(0, |idx| idx + 1);
            &bytes[..end]
        }
    };
    String::from_utf8_lossy(trimmed).into_owned()
}

fn decode_enum_bytes(
    bytes: &[u8],
    _base_type: &Datatype,
    members: &[EnumMember],
) -> Option<String> {
    members
        .iter()
        .find(|m| m.value.as_slice() == bytes)
        .map(|m| m.name.clone())
}

fn decode_fixed_point_cell(
    bytes: &[u8],
    signed: bool,
    byte_order: DatatypeByteOrder,
) -> Option<ColumnCellValue> {
    let le = match byte_order {
        DatatypeByteOrder::LittleEndian => true,
        DatatypeByteOrder::BigEndian => false,
        DatatypeByteOrder::Vax => return None,
    };
    match (signed, bytes.len()) {
        (true, 1) => Some(ColumnCellValue::Int(i64::from(bytes[0] as i8))),
        (true, 2) => {
            let arr: [u8; 2] = bytes.try_into().ok()?;
            let v = if le { i16::from_le_bytes(arr) } else { i16::from_be_bytes(arr) };
            Some(ColumnCellValue::Int(i64::from(v)))
        }
        (true, 4) => {
            let arr: [u8; 4] = bytes.try_into().ok()?;
            let v = if le { i32::from_le_bytes(arr) } else { i32::from_be_bytes(arr) };
            Some(ColumnCellValue::Int(i64::from(v)))
        }
        (true, 8) => {
            let arr: [u8; 8] = bytes.try_into().ok()?;
            let v = if le { i64::from_le_bytes(arr) } else { i64::from_be_bytes(arr) };
            Some(ColumnCellValue::Int(v))
        }
        (false, 1) => Some(ColumnCellValue::UInt(u64::from(bytes[0]))),
        (false, 2) => {
            let arr: [u8; 2] = bytes.try_into().ok()?;
            let v = if le { u16::from_le_bytes(arr) } else { u16::from_be_bytes(arr) };
            Some(ColumnCellValue::UInt(u64::from(v)))
        }
        (false, 4) => {
            let arr: [u8; 4] = bytes.try_into().ok()?;
            let v = if le { u32::from_le_bytes(arr) } else { u32::from_be_bytes(arr) };
            Some(ColumnCellValue::UInt(u64::from(v)))
        }
        (false, 8) => {
            let arr: [u8; 8] = bytes.try_into().ok()?;
            let v = if le { u64::from_le_bytes(arr) } else { u64::from_be_bytes(arr) };
            Some(ColumnCellValue::UInt(v))
        }
        _ => None,
    }
}

fn decode_float(bytes: &[u8], byte_order: DatatypeByteOrder) -> Option<f64> {
    let le = match byte_order {
        DatatypeByteOrder::LittleEndian => true,
        DatatypeByteOrder::BigEndian => false,
        DatatypeByteOrder::Vax => return None,
    };
    match bytes.len() {
        4 => {
            let arr: [u8; 4] = bytes.try_into().ok()?;
            let v = if le { f32::from_le_bytes(arr) } else { f32::from_be_bytes(arr) };
            Some(f64::from(v))
        }
        8 => {
            let arr: [u8; 8] = bytes.try_into().ok()?;
            let v = if le { f64::from_le_bytes(arr) } else { f64::from_be_bytes(arr) };
            Some(v)
        }
        _ => None,
    }
}

fn is_dataframe_group(attrs: &HashMap<String, AttrValue>) -> bool {
    if attrs
        .get("encoding-type")
        .and_then(|v| v.as_str())
        .is_some_and(|s| s.eq_ignore_ascii_case("dataframe"))
    {
        return true;
    }
    attrs.contains_key("column-order")
}

fn is_categorical_group(attrs: &HashMap<String, AttrValue>, datasets: &[String]) -> bool {
    if attrs
        .get("encoding-type")
        .and_then(|v| v.as_str())
        .is_some_and(|s| s.eq_ignore_ascii_case("categorical"))
    {
        return datasets.iter().any(|d| d == "categories")
            && datasets.iter().any(|d| d == "codes");
    }
    datasets.iter().any(|d| d == "categories") && datasets.iter().any(|d| d == "codes")
}

fn is_text_like_dtype(dtype: &DType) -> bool {
    matches!(
        dtype,
        DType::String | DType::VariableLengthString | DType::Enum(_)
    )
}

fn is_text_like_datatype(dt: &Datatype) -> bool {
    matches!(
        dt,
        Datatype::String { .. } | Datatype::Enumeration { .. } | Datatype::VariableLength { .. }
    )
}

fn is_integer_dtype(dtype: &DType) -> bool {
    matches!(
        dtype,
        DType::I8
            | DType::I16
            | DType::I32
            | DType::I64
            | DType::U8
            | DType::U16
            | DType::U32
            | DType::U64
    )
}

fn format_dtype(dtype: &DType, shape: &[u64]) -> String {
    let base = match dtype {
        DType::F32 => "float32",
        DType::F64 => "float64",
        DType::I8 => "int8",
        DType::I16 => "int16",
        DType::I32 => "int32",
        DType::I64 => "int64",
        DType::U8 => "uint8",
        DType::U16 => "uint16",
        DType::U32 => "uint32",
        DType::U64 => "uint64",
        DType::String | DType::VariableLengthString => "string",
        DType::ObjectReference => "ref",
        DType::Compound(_) => "compound",
        DType::Enum(_) => "enum",
        DType::Array(_, _) => "array",
        DType::Other(_) => "other",
        _ => "other",
    };
    if shape.len() >= 2 {
        let dims: Vec<String> = shape.iter().map(u64::to_string).collect();
        format!("{base}[{}]", dims.join("x"))
    } else {
        base.to_owned()
    }
}

fn format_datatype(dt: &Datatype) -> String {
    match dt {
        Datatype::FixedPoint(fp) => {
            let sign = if fp.layout().signed() { "int" } else { "uint" };
            format!("{sign}{}", fp.size().get() * 8)
        }
        Datatype::FloatingPoint(fp) => format!("float{}", fp.size().get() * 8),
        Datatype::String { .. } | Datatype::VariableLength { .. } => "string".to_owned(),
        Datatype::Enumeration { .. } => "enum".to_owned(),
        Datatype::Compound { .. } => "compound".to_owned(),
        Datatype::Array { .. } => "array".to_owned(),
        _ => "other".to_owned(),
    }
}

fn shape_element_count(shape: &[u64]) -> u64 {
    if shape.is_empty() {
        1
    } else {
        shape.iter().fold(1u64, |acc, &d| acc.saturating_mul(d))
    }
}

fn join_hdf5_path(parent: &str, child: &str) -> String {
    if parent.is_empty() {
        child.to_owned()
    } else {
        format!("{parent}/{child}")
    }
}

fn sort_attrs(attrs: &HashMap<String, AttrValue>) -> Vec<(String, String)> {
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

fn limit_or_cancel(opts: &FileSearchOptions, stats: &FileStats, cancel: &AtomicBool) -> bool {
    cancel.load(Ordering::Relaxed)
        || opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
}
