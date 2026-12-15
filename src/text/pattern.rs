use std::fmt::Write as _;
use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowDictionaryKeyType, Int8Type, Int16Type, Int32Type, Int64Type,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, DictionaryArray, OffsetSizeTrait, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions, array_value_to_string};
use arrow_schema::DataType;

use crate::matcher::{ColumnFilter, Matcher};
use crate::model::{MatchKind, MatchSpan, SearchEvent};

use super::{
    ArrowScanOptions, DictKeyIndex, format_full_column_path, is_binary_type,
    is_nested_container, is_printable_scalar_type, is_searchable_text_type, join_field_path,
    scalar_text_at,
};

pub fn search_record_batch(
    path: &Path,
    batch: &RecordBatch,
    row_offset: u64,
    matcher: &Matcher,
    column_filter: &[String],
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    search_record_batch_with_options(
        path,
        batch,
        row_offset,
        matcher,
        column_filter,
        false,
        remaining,
        sink,
    )
}

/// Search matching columns (text-only by default, or all printable scalar types when `all_types`
/// is `true`) in `batch`, emitting [`MatchKind::Value`] events.
#[allow(clippy::too_many_arguments)]
pub fn search_record_batch_with_options(
    path: &Path,
    batch: &RecordBatch,
    row_offset: u64,
    matcher: &Matcher,
    column_filter: &[String],
    all_types: bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let filter = ColumnFilter::new(column_filter, &[]).unwrap_or_default();
    let mut truncated = false;
    search_record_batch_with_options_filtered(
        path,
        None,
        batch,
        row_offset,
        matcher,
        &filter,
        ArrowScanOptions::new(all_types, false, usize::MAX),
        &mut truncated,
        remaining,
        sink,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn search_record_batch_with_options_filtered(
    path: &Path,
    table: Option<&str>,
    batch: &RecordBatch,
    row_offset: u64,
    matcher: &Matcher,
    col_filter: &ColumnFilter,
    scan: ArrowScanOptions,
    depth_truncated: &mut bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    if remaining == Some(0) {
        return 0;
    }

    let mut emitted = 0u64;
    let schema = batch.schema();

    for (col_idx, field) in schema.fields().iter().enumerate() {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        let col_remaining = remaining.map(|r| r.saturating_sub(emitted));
        let col_array = batch.column(col_idx).as_ref();

        if is_searchable_text_type(field.data_type(), scan.binary_as_utf8) {
            if !col_filter.matches_flat(field.name()) {
                continue;
            }
            emitted += search_text_array(
                path,
                table,
                field.name(),
                col_array,
                row_offset,
                matcher,
                scan.binary_as_utf8,
                col_remaining,
                sink,
            );
        } else if scan.all_types && is_printable_scalar_type(field.data_type()) {
            if !col_filter.matches_flat(field.name()) {
                continue;
            }
            emitted += search_formatted_array(
                path,
                table,
                field.name(),
                col_array,
                row_offset,
                matcher,
                col_remaining,
                sink,
            );
        } else if is_nested_container(field.data_type())
            && col_filter.may_match_container(field.name())
            && let Some(plan) = NestedPlan::build_root(
                field.data_type(),
                field.name(),
                col_filter,
                scan,
                depth_truncated,
            )
        {
            emitted += search_nested_column(
                path,
                table,
                field.name(),
                col_array,
                &plan,
                row_offset,
                matcher,
                scan.binary_as_utf8,
                col_remaining,
                sink,
            );
        }
    }

    emitted
}

#[allow(clippy::too_many_arguments)]
fn search_formatted_array(
    path: &Path,
    table: Option<&str>,
    column: &str,
    array: &dyn Array,
    row_offset: u64,
    matcher: &Matcher,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let Ok(formatter) = ArrayFormatter::try_new(array, &FormatOptions::default()) else {
        return 0;
    };
    let mut emitted = 0u64;
    let mut buf = String::with_capacity(32);
    for idx in 0..array.len() {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        if !array.is_valid(idx) {
            continue;
        }
        buf.clear();
        if write!(&mut buf, "{}", formatter.value(idx)).is_err() {
            continue;
        }
        let spans = matcher.find_spans(&buf);
        if !spans.is_empty() {
            emitted += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                archive_path: Vec::new(),
                table: table.map(str::to_owned),
                kind: MatchKind::Value {
                    row: row_offset + idx as u64,
                    column: column.to_owned(),
                    field_path: None,
                    value: buf.clone(),
                    spans,
                },
            });
        }
    }
    emitted
}

pub(crate) enum NestedPlan {
    Leaf {
        field_path: String,
    },
    Struct(Vec<(usize, NestedPlan)>),
    List(Box<NestedPlan>),
    LargeList(Box<NestedPlan>),
    FixedSizeList(Box<NestedPlan>),
    ListView(Box<NestedPlan>),
    LargeListView(Box<NestedPlan>),
    Map {
        key: Option<Box<NestedPlan>>,
        value: Option<Box<NestedPlan>>,
    },
}

impl NestedPlan {
    pub(crate) fn build_root(
        dt: &DataType,
        top_column: &str,
        col_filter: &ColumnFilter,
        scan: ArrowScanOptions,
        depth_truncated: &mut bool,
    ) -> Option<Self> {
        let top_allowed = col_filter.matches_path(top_column);
        if !is_nested_container(dt) {
            if !top_allowed {
                return None;
            }
            let leaf_ok = is_searchable_text_type(dt, scan.binary_as_utf8)
                || (scan.all_types && is_printable_scalar_type(dt));
            return leaf_ok.then(|| Self::Leaf {
                field_path: String::new(),
            });
        }
        if !col_filter.may_match_container(top_column) {
            return None;
        }
        Self::build(
            dt,
            top_column,
            "",
            col_filter,
            top_allowed,
            scan,
            0,
            depth_truncated,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build(
        dt: &DataType,
        top_column: &str,
        prefix: &str,
        col_filter: &ColumnFilter,
        inherited: bool,
        scan: ArrowScanOptions,
        depth: usize,
        depth_truncated: &mut bool,
    ) -> Option<Self> {
        let leaf_ok = is_searchable_text_type(dt, scan.binary_as_utf8)
            || (scan.all_types && is_printable_scalar_type(dt));
        if leaf_ok {
            return inherited.then(|| Self::Leaf {
                field_path: prefix.to_owned(),
            });
        }
        match dt {
            DataType::Struct(fields) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let children: Vec<(usize, NestedPlan)> = fields
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, f)| {
                        let child_path = join_field_path(prefix, f.name());
                        let full = format_full_column_path(top_column, Some(&child_path));
                        let child_allowed = inherited || col_filter.matches_path(&full);
                        Self::build(
                            f.data_type(),
                            top_column,
                            &child_path,
                            col_filter,
                            child_allowed,
                            scan,
                            depth + 1,
                            depth_truncated,
                        )
                        .map(|p| (idx, p))
                    })
                    .collect();
                (!children.is_empty()).then_some(Self::Struct(children))
            }
            DataType::List(f) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let child_path = join_field_path(prefix, "[]");
                let full = format_full_column_path(top_column, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full);
                Self::build(
                    f.data_type(),
                    top_column,
                    &child_path,
                    col_filter,
                    child_allowed,
                    scan,
                    depth + 1,
                    depth_truncated,
                )
                .map(|p| Self::List(Box::new(p)))
            }
            DataType::LargeList(f) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let child_path = join_field_path(prefix, "[]");
                let full = format_full_column_path(top_column, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full);
                Self::build(
                    f.data_type(),
                    top_column,
                    &child_path,
                    col_filter,
                    child_allowed,
                    scan,
                    depth + 1,
                    depth_truncated,
                )
                .map(|p| Self::LargeList(Box::new(p)))
            }
            DataType::FixedSizeList(f, _) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let child_path = join_field_path(prefix, "[]");
                let full = format_full_column_path(top_column, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full);
                Self::build(
                    f.data_type(),
                    top_column,
                    &child_path,
                    col_filter,
                    child_allowed,
                    scan,
                    depth + 1,
                    depth_truncated,
                )
                .map(|p| Self::FixedSizeList(Box::new(p)))
            }
            DataType::ListView(f) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let child_path = join_field_path(prefix, "[]");
                let full = format_full_column_path(top_column, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full);
                Self::build(
                    f.data_type(),
                    top_column,
                    &child_path,
                    col_filter,
                    child_allowed,
                    scan,
                    depth + 1,
                    depth_truncated,
                )
                .map(|p| Self::ListView(Box::new(p)))
            }
            DataType::LargeListView(f) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let child_path = join_field_path(prefix, "[]");
                let full = format_full_column_path(top_column, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full);
                Self::build(
                    f.data_type(),
                    top_column,
                    &child_path,
                    col_filter,
                    child_allowed,
                    scan,
                    depth + 1,
                    depth_truncated,
                )
                .map(|p| Self::LargeListView(Box::new(p)))
            }
            DataType::Map(entries_field, _) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let DataType::Struct(fields) = entries_field.data_type() else {
                    return None;
                };
                let key = fields.first().and_then(|f| {
                    let key_path = join_field_path(prefix, "[].key");
                    let full = format_full_column_path(top_column, Some(&key_path));
                    let key_allowed = inherited || col_filter.matches_path(&full);
                    Self::build(
                        f.data_type(),
                        top_column,
                        &key_path,
                        col_filter,
                        key_allowed,
                        scan,
                        depth + 1,
                        depth_truncated,
                    )
                    .map(Box::new)
                });
                let value = fields.get(1).and_then(|f| {
                    let val_path = join_field_path(prefix, "[].value");
                    let full = format_full_column_path(top_column, Some(&val_path));
                    let val_allowed = inherited || col_filter.matches_path(&full);
                    Self::build(
                        f.data_type(),
                        top_column,
                        &val_path,
                        col_filter,
                        val_allowed,
                        scan,
                        depth + 1,
                        depth_truncated,
                    )
                    .map(Box::new)
                });
                (key.is_some() || value.is_some()).then_some(Self::Map { key, value })
            }
            _ => None,
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn search_nested_column(
    path: &Path,
    table: Option<&str>,
    top_column: &str,
    array: &dyn Array,
    plan: &NestedPlan,
    row_offset: u64,
    matcher: &Matcher,
    binary_as_utf8: bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let mut emitted = 0u64;
    for row_idx in 0..array.len() {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        let step_remaining = remaining.map(|limit| limit.saturating_sub(emitted));
        emitted += visit_nested_value(
            path,
            table,
            top_column,
            row_offset + row_idx as u64,
            array,
            row_idx,
            plan,
            matcher,
            binary_as_utf8,
            step_remaining,
            sink,
        );
    }
    emitted
}

#[allow(clippy::too_many_arguments)]
fn visit_nested_value(
    path: &Path,
    table: Option<&str>,
    top_column: &str,
    row: u64,
    array: &dyn Array,
    idx: usize,
    plan: &NestedPlan,
    matcher: &Matcher,
    binary_as_utf8: bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    if remaining == Some(0) || !array.is_valid(idx) {
        return 0;
    }

    match plan {
        NestedPlan::Leaf { field_path } => {
            let owned: Option<String>;
            let val: &str = if let Some(s) = scalar_text_at(array, idx, binary_as_utf8) {
                s
            } else if is_binary_type(array.data_type()) {
                return 0;
            } else {
                owned = array_value_to_string(array, idx).ok();
                let Some(ref s) = owned else {
                    return 0;
                };
                s.as_str()
            };
            let spans = matcher.find_spans(val);
            if spans.is_empty() {
                return 0;
            }
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                archive_path: Vec::new(),
                table: table.map(str::to_owned),
                kind: MatchKind::Value {
                    row,
                    column: top_column.to_owned(),
                    field_path: (!field_path.is_empty()).then(|| field_path.clone()),
                    value: val.to_owned(),
                    spans,
                },
            });
            1
        }
        NestedPlan::Struct(children) => {
            let struct_arr = array.as_struct();
            let mut emitted = 0u64;
            for (child_idx, child_plan) in children {
                if let Some(limit) = remaining
                    && emitted >= limit
                {
                    break;
                }
                emitted += visit_nested_value(
                    path,
                    table,
                    top_column,
                    row,
                    struct_arr.column(*child_idx).as_ref(),
                    idx,
                    child_plan,
                    matcher,
                    binary_as_utf8,
                    remaining.map(|limit| limit.saturating_sub(emitted)),
                    sink,
                );
            }
            emitted
        }
        NestedPlan::List(inner) => visit_list_range::<i32>(
            path,
            table,
            top_column,
            row,
            array,
            idx,
            inner,
            matcher,
            binary_as_utf8,
            remaining,
            sink,
        ),
        NestedPlan::LargeList(inner) => visit_list_range::<i64>(
            path,
            table,
            top_column,
            row,
            array,
            idx,
            inner,
            matcher,
            binary_as_utf8,
            remaining,
            sink,
        ),
        NestedPlan::FixedSizeList(inner) => {
            let list_arr = array.as_fixed_size_list();
            let len = list_arr.value_length() as usize;
            let start = idx * len;
            let end = start + len;
            visit_child_slice(
                path,
                table,
                top_column,
                row,
                list_arr.values().as_ref(),
                start,
                end,
                inner,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            )
        }
        NestedPlan::ListView(inner) => visit_list_view_range::<i32>(
            path,
            table,
            top_column,
            row,
            array,
            idx,
            inner,
            matcher,
            binary_as_utf8,
            remaining,
            sink,
        ),
        NestedPlan::LargeListView(inner) => visit_list_view_range::<i64>(
            path,
            table,
            top_column,
            row,
            array,
            idx,
            inner,
            matcher,
            binary_as_utf8,
            remaining,
            sink,
        ),
        NestedPlan::Map { key, value } => {
            let map_arr = array.as_map();
            let offsets = map_arr.offsets();
            let start = offsets[idx] as usize;
            let end = offsets[idx + 1] as usize;
            let mut emitted = 0u64;
            if let Some(key_plan) = key {
                emitted += visit_child_slice(
                    path,
                    table,
                    top_column,
                    row,
                    map_arr.keys().as_ref(),
                    start,
                    end,
                    key_plan,
                    matcher,
                    binary_as_utf8,
                    remaining,
                    sink,
                );
            }
            if let Some(val_plan) = value {
                emitted += visit_child_slice(
                    path,
                    table,
                    top_column,
                    row,
                    map_arr.values().as_ref(),
                    start,
                    end,
                    val_plan,
                    matcher,
                    binary_as_utf8,
                    remaining.map(|limit| limit.saturating_sub(emitted)),
                    sink,
                );
            }
            emitted
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn visit_list_range<O: OffsetSizeTrait>(
    path: &Path,
    table: Option<&str>,
    top_column: &str,
    row: u64,
    array: &dyn Array,
    idx: usize,
    inner: &NestedPlan,
    matcher: &Matcher,
    binary_as_utf8: bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let list_arr = array.as_list::<O>();
    let offsets = list_arr.offsets();
    let start = offsets[idx].as_usize();
    let end = offsets[idx + 1].as_usize();
    visit_child_slice(
        path,
        table,
        top_column,
        row,
        list_arr.values().as_ref(),
        start,
        end,
        inner,
        matcher,
        binary_as_utf8,
        remaining,
        sink,
    )
}

#[allow(clippy::too_many_arguments)]
fn visit_list_view_range<O: OffsetSizeTrait>(
    path: &Path,
    table: Option<&str>,
    top_column: &str,
    row: u64,
    array: &dyn Array,
    idx: usize,
    inner: &NestedPlan,
    matcher: &Matcher,
    binary_as_utf8: bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let list_arr = array.as_list_view::<O>();
    let start = list_arr.offsets()[idx].as_usize();
    let size = list_arr.sizes()[idx].as_usize();
    visit_child_slice(
        path,
        table,
        top_column,
        row,
        list_arr.values().as_ref(),
        start,
        start + size,
        inner,
        matcher,
        binary_as_utf8,
        remaining,
        sink,
    )
}

#[allow(clippy::too_many_arguments)]
fn visit_child_slice(
    path: &Path,
    table: Option<&str>,
    top_column: &str,
    row: u64,
    values: &dyn Array,
    start: usize,
    end: usize,
    plan: &NestedPlan,
    matcher: &Matcher,
    binary_as_utf8: bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let mut emitted = 0u64;
    for elem_idx in start..end {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        emitted += visit_nested_value(
            path,
            table,
            top_column,
            row,
            values,
            elem_idx,
            plan,
            matcher,
            binary_as_utf8,
            remaining.map(|limit| limit.saturating_sub(emitted)),
            sink,
        );
    }
    emitted
}

#[allow(clippy::too_many_arguments)]
fn search_text_array(
    path: &Path,
    table: Option<&str>,
    column: &str,
    array: &dyn Array,
    row_offset: u64,
    matcher: &Matcher,
    binary_as_utf8: bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    match array.data_type() {
        DataType::Utf8 => {
            let arr = array.as_string::<i32>();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| arr.is_valid(i).then(|| arr.value(i)),
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::LargeUtf8 => {
            let arr = array.as_string::<i64>();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| arr.is_valid(i).then(|| arr.value(i)),
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::Utf8View => {
            let arr = array.as_string_view();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| arr.is_valid(i).then(|| arr.value(i)),
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::Binary if binary_as_utf8 => {
            let arr = array.as_binary::<i32>();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())?
                },
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::LargeBinary if binary_as_utf8 => {
            let arr = array.as_binary::<i64>();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())?
                },
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::BinaryView if binary_as_utf8 => {
            let arr = array.as_binary_view();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())?
                },
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::FixedSizeBinary(_) if binary_as_utf8 => {
            let arr = array.as_fixed_size_binary();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())?
                },
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::Dictionary(key_type, _) => match key_type.as_ref() {
            DataType::Int8 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<Int8Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::Int16 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<Int16Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::Int32 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<Int32Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::Int64 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<Int64Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::UInt8 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<UInt8Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::UInt16 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<UInt16Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::UInt32 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<UInt32Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::UInt64 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<UInt64Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            _ => 0,
        },
        _ => 0,
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_string_values<'a, F>(
    path: &Path,
    table: Option<&str>,
    column: &str,
    len: usize,
    value_at: F,
    row_offset: u64,
    matcher: &Matcher,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64
where
    F: Fn(usize) -> Option<&'a str>,
{
    let mut emitted = 0u64;
    for idx in 0..len {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        let Some(val) = value_at(idx) else {
            continue;
        };
        let spans = matcher.find_spans(val);
        if !spans.is_empty() {
            emitted += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                archive_path: Vec::new(),
                table: table.map(str::to_owned),
                kind: MatchKind::Value {
                    row: row_offset + idx as u64,
                    column: column.to_owned(),
                    field_path: None,
                    value: val.to_owned(),
                    spans,
                },
            });
        }
    }
    emitted
}

/// Match the regex once per unique dictionary entry, then scan keys.
#[allow(clippy::too_many_arguments)]
fn scan_dictionary<K>(
    path: &Path,
    table: Option<&str>,
    column: &str,
    dict: &DictionaryArray<K>,
    row_offset: u64,
    matcher: &Matcher,
    binary_as_utf8: bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64
where
    K: ArrowDictionaryKeyType,
    K::Native: DictKeyIndex,
{
    let values = dict.values();
    let dict_hits = match_dictionary_values(values.as_ref(), matcher, binary_as_utf8);
    if dict_hits.iter().all(|entry| entry.is_none()) {
        return 0;
    }

    let keys = dict.keys();
    let mut emitted = 0u64;
    for row_idx in 0..keys.len() {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        if !keys.is_valid(row_idx) {
            continue;
        }
        let Some(dict_idx) = keys.value(row_idx).to_index() else {
            continue;
        };
        let Some(Some((val, spans))) = dict_hits.get(dict_idx) else {
            continue;
        };
        emitted += 1;
        sink(SearchEvent::Match {
            path: path.to_path_buf(),
            archive_path: Vec::new(),
            table: table.map(str::to_owned),
            kind: MatchKind::Value {
                row: row_offset + row_idx as u64,
                column: column.to_owned(),
                field_path: None,
                value: (*val).to_owned(),
                spans: spans.clone(),
            },
        });
    }
    emitted
}

fn match_dictionary_values<'a>(
    values: &'a dyn Array,
    matcher: &Matcher,
    binary_as_utf8: bool,
) -> Vec<Option<(&'a str, Vec<MatchSpan>)>> {
    match values.data_type() {
        DataType::Utf8 => {
            let arr = values.as_string::<i32>();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i).then(|| {
                        let s = arr.value(i);
                        let spans = matcher.find_spans(s);
                        (!spans.is_empty()).then_some((s, spans))
                    })?
                })
                .collect()
        }
        DataType::LargeUtf8 => {
            let arr = values.as_string::<i64>();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i).then(|| {
                        let s = arr.value(i);
                        let spans = matcher.find_spans(s);
                        (!spans.is_empty()).then_some((s, spans))
                    })?
                })
                .collect()
        }
        DataType::Utf8View => {
            let arr = values.as_string_view();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i).then(|| {
                        let s = arr.value(i);
                        let spans = matcher.find_spans(s);
                        (!spans.is_empty()).then_some((s, spans))
                    })?
                })
                .collect()
        }
        DataType::Binary if binary_as_utf8 => {
            let arr = values.as_binary::<i32>();
            (0..arr.len())
                .map(|i| {
                    if !arr.is_valid(i) {
                        return None;
                    }
                    let s = std::str::from_utf8(arr.value(i)).ok()?;
                    let spans = matcher.find_spans(s);
                    (!spans.is_empty()).then_some((s, spans))
                })
                .collect()
        }
        DataType::LargeBinary if binary_as_utf8 => {
            let arr = values.as_binary::<i64>();
            (0..arr.len())
                .map(|i| {
                    if !arr.is_valid(i) {
                        return None;
                    }
                    let s = std::str::from_utf8(arr.value(i)).ok()?;
                    let spans = matcher.find_spans(s);
                    (!spans.is_empty()).then_some((s, spans))
                })
                .collect()
        }
        DataType::BinaryView if binary_as_utf8 => {
            let arr = values.as_binary_view();
            (0..arr.len())
                .map(|i| {
                    if !arr.is_valid(i) {
                        return None;
                    }
                    let s = std::str::from_utf8(arr.value(i)).ok()?;
                    let spans = matcher.find_spans(s);
                    (!spans.is_empty()).then_some((s, spans))
                })
                .collect()
        }
        DataType::FixedSizeBinary(_) if binary_as_utf8 => {
            let arr = values.as_fixed_size_binary();
            (0..arr.len())
                .map(|i| {
                    if !arr.is_valid(i) {
                        return None;
                    }
                    let s = std::str::from_utf8(arr.value(i)).ok()?;
                    let spans = matcher.find_spans(s);
                    (!spans.is_empty()).then_some((s, spans))
                })
                .collect()
        }
        _ => Vec::new(),
    }
}

