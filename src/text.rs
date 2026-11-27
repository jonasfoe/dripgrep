//! Arrow schema and UTF-8 text column scanning.

use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowDictionaryKeyType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{Array, DictionaryArray, RecordBatch};
use arrow_schema::{DataType, Schema};

use crate::matcher::Matcher;
use crate::model::{MatchKind, MatchSpan, SearchEvent};

/// Return `true` if `dt` is a supported Arrow UTF-8 text column type.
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

/// Return `true` if `column_name` is included by `column_filter`.
pub fn column_allowed(column_name: &str, column_filter: &[String]) -> bool {
    column_filter.is_empty() || column_filter.iter().any(|c| c == column_name)
}

/// Search field names in `schema` and emit [`MatchKind::Schema`] events.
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
                    data_type: field.data_type().to_string(),
                    spans,
                },
            });
        }
    }
    emitted
}

/// Search all text columns in `batch`, emitting [`MatchKind::Value`] events.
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
        if !column_allowed(field.name(), column_filter) || !is_text_type(field.data_type()) {
            continue;
        }

        let col_remaining = remaining.map(|r| r.saturating_sub(emitted));
        let col_array = batch.column(col_idx).as_ref();
        emitted += search_text_array(
            path,
            field.name(),
            col_array,
            row_offset,
            matcher,
            col_remaining,
            sink,
        );
    }

    emitted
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
