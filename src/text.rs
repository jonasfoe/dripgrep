//! Arrow schema, metadata, and UTF-8 text column scanning (flat and nested).

use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowDictionaryKeyType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{Array, DictionaryArray, OffsetSizeTrait, RecordBatch};
use arrow_schema::{DataType, Schema};

use crate::matcher::Matcher;
use crate::model::{MatchKind, MatchSpan, SearchEvent};

/// Return `true` if `dt` is a scalar Arrow UTF-8 text column type.
pub fn is_text_type(dt: &DataType) -> bool {
    match dt {
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
        DataType::Dictionary(_, value_type) => {
            matches!(
                value_type.as_ref(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            )
        }
        _ => false,
    }
}

/// Return `true` if `dt` is a text type or a nested container (`Struct`, `List`, `Map`)
/// holding at least one reachable text leaf.
pub fn contains_text_type(dt: &DataType) -> bool {
    if is_text_type(dt) {
        return true;
    }
    match dt {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => contains_text_type(f.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| contains_text_type(f.data_type())),
        DataType::Map(entries_field, _) => contains_text_type(entries_field.data_type()),
        _ => false,
    }
}

/// Return `true` if `column_name` is included by `column_filter`.
pub fn column_allowed(column_name: &str, column_filter: &[String]) -> bool {
    column_filter.is_empty() || column_filter.iter().any(|c| c == column_name)
}

fn join_field_path(prefix: &str, segment: &str) -> String {
    if prefix.is_empty() {
        segment.to_owned()
    } else if segment.starts_with('[') {
        format!("{prefix}{segment}")
    } else {
        format!("{prefix}.{segment}")
    }
}

fn format_full_column_path(column: &str, field_path: Option<&str>) -> String {
    match field_path {
        None | Some("") => column.to_owned(),
        Some(fp) if fp.starts_with('[') => format!("{column}{fp}"),
        Some(fp) => format!("{column}.{fp}"),
    }
}

/// Search file/container metadata entries and emit [`MatchKind::Metadata`] events.
pub fn search_metadata<'a>(
    path: &Path,
    entries: impl Iterator<Item = (&'a str, &'a str)>,
    matcher: &Matcher,
    max_count: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let mut emitted = 0u64;
    for (key, value) in entries {
        if let Some(limit) = max_count
            && emitted >= limit
        {
            break;
        }
        let key_spans = matcher.find_spans(key);
        let spans = matcher.find_spans(value);
        if !key_spans.is_empty() || !spans.is_empty() {
            emitted += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                table: None,
                kind: MatchKind::Metadata {
                    key: key.to_owned(),
                    value: value.to_owned(),
                    key_spans,
                    spans,
                },
            });
        }
    }
    emitted
}

/// Search field names in `schema` (including nested `Struct` fields) and emit [`MatchKind::Schema`] events.
///
/// Returns the number of schema matches emitted (respecting `max_count`).
pub fn search_schema(
    path: &Path,
    schema: &Schema,
    matcher: &Matcher,
    column_filter: &[String],
    max_count: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let mut emitted = 0u64;
    for field in schema.fields() {
        if let Some(limit) = max_count
            && emitted >= limit
        {
            break;
        }
        if !column_allowed(field.name(), column_filter) {
            continue;
        }
        let spans = matcher.find_spans(field.name());
        if !spans.is_empty() {
            emitted += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                table: None,
                kind: MatchKind::Schema {
                    column: field.name().clone(),
                    field_path: None,
                    data_type: field.data_type().to_string(),
                    spans,
                },
            });
        }
        emitted += search_nested_schema_type(
            path,
            field.name(),
            "",
            field.data_type(),
            matcher,
            max_count.map(|limit| limit.saturating_sub(emitted)),
            sink,
        );
    }
    emitted
}

fn search_nested_schema_type(
    path: &Path,
    top_column: &str,
    prefix: &str,
    dt: &DataType,
    matcher: &Matcher,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    if remaining == Some(0) {
        return 0;
    }
    match dt {
        DataType::Struct(fields) => {
            let mut emitted = 0u64;
            for child in fields {
                if let Some(limit) = remaining
                    && emitted >= limit
                {
                    break;
                }
                let child_path = join_field_path(prefix, child.name());
                let spans = matcher.find_spans(child.name());
                if !spans.is_empty() {
                    let full_display = format_full_column_path(top_column, Some(&child_path));
                    let offset = full_display.len() - child.name().len();
                    let shifted_spans = spans
                        .into_iter()
                        .map(|s| MatchSpan {
                            start: s.start + offset,
                            end: s.end + offset,
                        })
                        .collect();
                    emitted += 1;
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
                        table: None,
                        kind: MatchKind::Schema {
                            column: top_column.to_owned(),
                            field_path: Some(child_path.clone()),
                            data_type: child.data_type().to_string(),
                            spans: shifted_spans,
                        },
                    });
                }
                emitted += search_nested_schema_type(
                    path,
                    top_column,
                    &child_path,
                    child.data_type(),
                    matcher,
                    remaining.map(|limit| limit.saturating_sub(emitted)),
                    sink,
                );
            }
            emitted
        }
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => {
            let child_path = join_field_path(prefix, "[]");
            search_nested_schema_type(
                path,
                top_column,
                &child_path,
                f.data_type(),
                matcher,
                remaining,
                sink,
            )
        }
        DataType::Map(entries_field, _) => {
            if let DataType::Struct(fields) = entries_field.data_type() {
                let mut emitted = 0u64;
                if let Some(key_field) = fields.first() {
                    let key_path = join_field_path(prefix, "key");
                    emitted += search_nested_schema_type(
                        path,
                        top_column,
                        &key_path,
                        key_field.data_type(),
                        matcher,
                        remaining,
                        sink,
                    );
                }
                if let Some(val_field) = fields.get(1) {
                    let val_path = join_field_path(prefix, "value");
                    emitted += search_nested_schema_type(
                        path,
                        top_column,
                        &val_path,
                        val_field.data_type(),
                        matcher,
                        remaining.map(|limit| limit.saturating_sub(emitted)),
                        sink,
                    );
                }
                emitted
            } else {
                0
            }
        }
        _ => 0,
    }
}

/// Search all text columns (scalar and nested) in `batch`, emitting [`MatchKind::Value`] events.
///
/// `remaining` optionally caps how many additional matches may be emitted.
/// Returns the number of matches emitted from this batch.
pub fn search_record_batch(
    path: &Path,
    batch: &RecordBatch,
    row_offset: u64,
    matcher: &Matcher,
    column_filter: &[String],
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
        if !column_allowed(field.name(), column_filter) || !contains_text_type(field.data_type()) {
            continue;
        }

        let col_remaining = remaining.map(|r| r.saturating_sub(emitted));
        let col_array = batch.column(col_idx).as_ref();

        if is_text_type(field.data_type()) {
            emitted += search_text_array(
                path,
                field.name(),
                col_array,
                row_offset,
                matcher,
                col_remaining,
                sink,
            );
        } else if let Some(plan) = NestedPlan::build(field.data_type(), "") {
            emitted += search_nested_column(
                path,
                field.name(),
                col_array,
                &plan,
                row_offset,
                matcher,
                col_remaining,
                sink,
            );
        }
    }

    emitted
}

enum NestedPlan {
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
    fn build(dt: &DataType, prefix: &str) -> Option<Self> {
        if is_text_type(dt) {
            return Some(Self::Leaf {
                field_path: prefix.to_owned(),
            });
        }
        match dt {
            DataType::Struct(fields) => {
                let children: Vec<(usize, NestedPlan)> = fields
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, f)| {
                        let child_path = join_field_path(prefix, f.name());
                        Self::build(f.data_type(), &child_path).map(|p| (idx, p))
                    })
                    .collect();
                (!children.is_empty()).then_some(Self::Struct(children))
            }
            DataType::List(f) => {
                let child_path = join_field_path(prefix, "[]");
                Self::build(f.data_type(), &child_path).map(|p| Self::List(Box::new(p)))
            }
            DataType::LargeList(f) => {
                let child_path = join_field_path(prefix, "[]");
                Self::build(f.data_type(), &child_path).map(|p| Self::LargeList(Box::new(p)))
            }
            DataType::FixedSizeList(f, _) => {
                let child_path = join_field_path(prefix, "[]");
                Self::build(f.data_type(), &child_path).map(|p| Self::FixedSizeList(Box::new(p)))
            }
            DataType::ListView(f) => {
                let child_path = join_field_path(prefix, "[]");
                Self::build(f.data_type(), &child_path).map(|p| Self::ListView(Box::new(p)))
            }
            DataType::LargeListView(f) => {
                let child_path = join_field_path(prefix, "[]");
                Self::build(f.data_type(), &child_path).map(|p| Self::LargeListView(Box::new(p)))
            }
            DataType::Map(entries_field, _) => {
                let DataType::Struct(fields) = entries_field.data_type() else {
                    return None;
                };
                let key = fields.first().and_then(|f| {
                    let key_path = join_field_path(prefix, "key");
                    Self::build(f.data_type(), &key_path).map(Box::new)
                });
                let value = fields.get(1).and_then(|f| {
                    let val_path = join_field_path(prefix, "value");
                    Self::build(f.data_type(), &val_path).map(Box::new)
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
    top_column: &str,
    array: &dyn Array,
    plan: &NestedPlan,
    row_offset: u64,
    matcher: &Matcher,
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
            top_column,
            row_offset + row_idx as u64,
            array,
            row_idx,
            plan,
            matcher,
            step_remaining,
            sink,
        );
    }
    emitted
}

#[allow(clippy::too_many_arguments)]
fn visit_nested_value(
    path: &Path,
    top_column: &str,
    row: u64,
    array: &dyn Array,
    idx: usize,
    plan: &NestedPlan,
    matcher: &Matcher,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    if remaining == Some(0) || !array.is_valid(idx) {
        return 0;
    }

    match plan {
        NestedPlan::Leaf { field_path } => {
            let Some(val) = scalar_text_at(array, idx) else {
                return 0;
            };
            let spans = matcher.find_spans(val);
            if spans.is_empty() {
                return 0;
            }
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                table: None,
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
                    top_column,
                    row,
                    struct_arr.column(*child_idx).as_ref(),
                    idx,
                    child_plan,
                    matcher,
                    remaining.map(|limit| limit.saturating_sub(emitted)),
                    sink,
                );
            }
            emitted
        }
        NestedPlan::List(inner) => visit_list_range::<i32>(
            path,
            top_column,
            row,
            array,
            idx,
            inner,
            matcher,
            remaining,
            sink,
        ),
        NestedPlan::LargeList(inner) => visit_list_range::<i64>(
            path,
            top_column,
            row,
            array,
            idx,
            inner,
            matcher,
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
                top_column,
                row,
                list_arr.values().as_ref(),
                start,
                end,
                inner,
                matcher,
                remaining,
                sink,
            )
        }
        NestedPlan::ListView(inner) => visit_list_view_range::<i32>(
            path,
            top_column,
            row,
            array,
            idx,
            inner,
            matcher,
            remaining,
            sink,
        ),
        NestedPlan::LargeListView(inner) => visit_list_view_range::<i64>(
            path,
            top_column,
            row,
            array,
            idx,
            inner,
            matcher,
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
                    top_column,
                    row,
                    map_arr.keys().as_ref(),
                    start,
                    end,
                    key_plan,
                    matcher,
                    remaining,
                    sink,
                );
            }
            if let Some(val_plan) = value {
                emitted += visit_child_slice(
                    path,
                    top_column,
                    row,
                    map_arr.values().as_ref(),
                    start,
                    end,
                    val_plan,
                    matcher,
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
    top_column: &str,
    row: u64,
    array: &dyn Array,
    idx: usize,
    inner: &NestedPlan,
    matcher: &Matcher,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let list_arr = array.as_list::<O>();
    let offsets = list_arr.offsets();
    let start = offsets[idx].as_usize();
    let end = offsets[idx + 1].as_usize();
    visit_child_slice(
        path,
        top_column,
        row,
        list_arr.values().as_ref(),
        start,
        end,
        inner,
        matcher,
        remaining,
        sink,
    )
}

#[allow(clippy::too_many_arguments)]
fn visit_list_view_range<O: OffsetSizeTrait>(
    path: &Path,
    top_column: &str,
    row: u64,
    array: &dyn Array,
    idx: usize,
    inner: &NestedPlan,
    matcher: &Matcher,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let list_arr = array.as_list_view::<O>();
    let start = list_arr.offsets()[idx].as_usize();
    let size = list_arr.sizes()[idx].as_usize();
    visit_child_slice(
        path,
        top_column,
        row,
        list_arr.values().as_ref(),
        start,
        start + size,
        inner,
        matcher,
        remaining,
        sink,
    )
}

#[allow(clippy::too_many_arguments)]
fn visit_child_slice(
    path: &Path,
    top_column: &str,
    row: u64,
    values: &dyn Array,
    start: usize,
    end: usize,
    plan: &NestedPlan,
    matcher: &Matcher,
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
            top_column,
            row,
            values,
            elem_idx,
            plan,
            matcher,
            remaining.map(|limit| limit.saturating_sub(emitted)),
            sink,
        );
    }
    emitted
}

fn scalar_text_at(array: &dyn Array, idx: usize) -> Option<&str> {
    if !array.is_valid(idx) {
        return None;
    }
    match array.data_type() {
        DataType::Utf8 => Some(array.as_string::<i32>().value(idx)),
        DataType::LargeUtf8 => Some(array.as_string::<i64>().value(idx)),
        DataType::Utf8View => Some(array.as_string_view().value(idx)),
        DataType::Dictionary(key_type, _) => dictionary_str_at(array, key_type.as_ref(), idx),
        _ => None,
    }
}

fn dictionary_str_at<'a>(array: &'a dyn Array, key_type: &DataType, idx: usize) -> Option<&'a str> {
    match key_type {
        DataType::Int8 => dict_entry_str(array.as_dictionary::<Int8Type>(), idx),
        DataType::Int16 => dict_entry_str(array.as_dictionary::<Int16Type>(), idx),
        DataType::Int32 => dict_entry_str(array.as_dictionary::<Int32Type>(), idx),
        DataType::Int64 => dict_entry_str(array.as_dictionary::<Int64Type>(), idx),
        DataType::UInt8 => dict_entry_str(array.as_dictionary::<UInt8Type>(), idx),
        DataType::UInt16 => dict_entry_str(array.as_dictionary::<UInt16Type>(), idx),
        DataType::UInt32 => dict_entry_str(array.as_dictionary::<UInt32Type>(), idx),
        DataType::UInt64 => dict_entry_str(array.as_dictionary::<UInt64Type>(), idx),
        _ => None,
    }
}

fn dict_entry_str<K>(dict: &DictionaryArray<K>, idx: usize) -> Option<&str>
where
    K: ArrowDictionaryKeyType,
    K::Native: DictKeyIndex,
{
    let dict_idx = dict.keys().value(idx).to_index()?;
    scalar_text_at(dict.values().as_ref(), dict_idx)
}

fn search_text_array(
    path: &Path,
    column: &str,
    array: &dyn Array,
    row_offset: u64,
    matcher: &Matcher,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    match array.data_type() {
        DataType::Utf8 => {
            let arr = array.as_string::<i32>();
            scan_string_values(
                path,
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
                column,
                arr.len(),
                |i| arr.is_valid(i).then(|| arr.value(i)),
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::Dictionary(key_type, _) => match key_type.as_ref() {
            DataType::Int8 => scan_dictionary(
                path,
                column,
                array.as_dictionary::<Int8Type>(),
                row_offset,
                matcher,
                remaining,
                sink,
            ),
            DataType::Int16 => scan_dictionary(
                path,
                column,
                array.as_dictionary::<Int16Type>(),
                row_offset,
                matcher,
                remaining,
                sink,
            ),
            DataType::Int32 => scan_dictionary(
                path,
                column,
                array.as_dictionary::<Int32Type>(),
                row_offset,
                matcher,
                remaining,
                sink,
            ),
            DataType::Int64 => scan_dictionary(
                path,
                column,
                array.as_dictionary::<Int64Type>(),
                row_offset,
                matcher,
                remaining,
                sink,
            ),
            DataType::UInt8 => scan_dictionary(
                path,
                column,
                array.as_dictionary::<UInt8Type>(),
                row_offset,
                matcher,
                remaining,
                sink,
            ),
            DataType::UInt16 => scan_dictionary(
                path,
                column,
                array.as_dictionary::<UInt16Type>(),
                row_offset,
                matcher,
                remaining,
                sink,
            ),
            DataType::UInt32 => scan_dictionary(
                path,
                column,
                array.as_dictionary::<UInt32Type>(),
                row_offset,
                matcher,
                remaining,
                sink,
            ),
            DataType::UInt64 => scan_dictionary(
                path,
                column,
                array.as_dictionary::<UInt64Type>(),
                row_offset,
                matcher,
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
                table: None,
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

trait DictKeyIndex {
    fn to_index(self) -> Option<usize>;
}

macro_rules! impl_dict_key_index {
    ($($t:ty),+ $(,)?) => {
        $(
            impl DictKeyIndex for $t {
                fn to_index(self) -> Option<usize> {
                    usize::try_from(self).ok()
                }
            }
        )+
    };
}

impl_dict_key_index!(i8, i16, i32, i64, u8, u16, u32, u64);

/// Match the regex once per unique dictionary entry, then scan keys.
fn scan_dictionary<K>(
    path: &Path,
    column: &str,
    dict: &DictionaryArray<K>,
    row_offset: u64,
    matcher: &Matcher,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64
where
    K: ArrowDictionaryKeyType,
    K::Native: DictKeyIndex,
{
    let values = dict.values();
    let dict_hits = match_dictionary_values(values.as_ref(), matcher);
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
            table: None,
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
        _ => Vec::new(),
    }
}
