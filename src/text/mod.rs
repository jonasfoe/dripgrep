//! Arrow schema, metadata, and UTF-8 text column scanning (flat and nested).


use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowDictionaryKeyType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{Array, DictionaryArray};
use arrow_schema::DataType;




/// Bundled Arrow value/type traversal options threaded through schema planners and batch scanners.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ArrowScanOptions {
    pub all_types: bool,
    pub binary_as_utf8: bool,
    pub max_depth: usize,
}

impl ArrowScanOptions {
    pub(crate) const fn new(all_types: bool, binary_as_utf8: bool, max_depth: usize) -> Self {
        Self {
            all_types,
            binary_as_utf8,
            max_depth,
        }
    }
}

/// Return `true` if `dt` is a nested Arrow container (`Struct`, `List*`, `Map`).
pub(crate) fn is_nested_container(dt: &DataType) -> bool {
    matches!(
        dt,
        DataType::Struct(_)
            | DataType::List(_)
            | DataType::LargeList(_)
            | DataType::FixedSizeList(_, _)
            | DataType::ListView(_)
            | DataType::LargeListView(_)
            | DataType::Map(_, _)
    )
}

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

/// Return `true` if `dt` is a raw Arrow binary column type (or dictionary over binary values).
pub fn is_binary_type(dt: &DataType) -> bool {
    match dt {
        DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_) => true,
        DataType::Dictionary(_, value_type) => is_binary_type(value_type.as_ref()),
        _ => false,
    }
}

pub(super) fn is_searchable_text_type(dt: &DataType, binary_as_utf8: bool) -> bool {
    is_text_type(dt) || (binary_as_utf8 && is_binary_type(dt))
}

/// Return `true` if `dt` is a scalar Arrow type whose non-null values can be formatted as text
/// (all scalar types except `Null`, binary byte buffers, and nested container types).
pub fn is_printable_scalar_type(dt: &DataType) -> bool {
    match dt {
        DataType::Null
        | DataType::Binary
        | DataType::LargeBinary
        | DataType::BinaryView
        | DataType::FixedSizeBinary(_)
        | DataType::List(_)
        | DataType::LargeList(_)
        | DataType::FixedSizeList(_, _)
        | DataType::ListView(_)
        | DataType::LargeListView(_)
        | DataType::Struct(_)
        | DataType::Map(_, _)
        | DataType::Union(_, _)
        | DataType::RunEndEncoded(_, _) => false,
        DataType::Dictionary(_, value_type) => is_printable_scalar_type(value_type.as_ref()),
        _ => true,
    }
}

fn contains_leaf_type(dt: &DataType, all_types: bool) -> bool {
    let leaf_ok = if all_types {
        is_printable_scalar_type(dt)
    } else {
        is_text_type(dt)
    };
    if leaf_ok {
        return true;
    }
    match dt {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => contains_leaf_type(f.data_type(), all_types),
        DataType::Struct(fields) => fields
            .iter()
            .any(|f| contains_leaf_type(f.data_type(), all_types)),
        DataType::Map(entries_field, _) => contains_leaf_type(entries_field.data_type(), all_types),
        _ => false,
    }
}

/// Return `true` if `dt` is a text type or a nested container (`Struct`, `List`, `Map`)
/// holding at least one reachable text leaf.
pub fn contains_text_type(dt: &DataType) -> bool {
    contains_leaf_type(dt, false)
}

/// Return `true` if `dt` is a printable scalar type or a nested container (`Struct`, `List`, `Map`)
/// holding at least one reachable printable scalar leaf.
pub fn contains_printable_type(dt: &DataType) -> bool {
    contains_leaf_type(dt, true)
}

/// Return `true` if `column_name` is included by `column_filter`.
pub fn column_allowed(column_name: &str, column_filter: &[String]) -> bool {
    column_filter.is_empty() || column_filter.iter().any(|c| c == column_name)
}

pub(crate) fn join_field_path(prefix: &str, segment: &str) -> String {
    if prefix.is_empty() {
        segment.to_owned()
    } else if segment == "[]" || segment.starts_with("[]") {
        format!("{prefix}{segment}")
    } else {
        format!("{prefix}.{segment}")
    }
}

pub(crate) fn format_full_column_path(column: &str, field_path: Option<&str>) -> String {
    match field_path {
        None | Some("") => column.to_owned(),
        Some(fp) if fp.starts_with("[]") => format!("{column}{fp}"),
        Some(fp) => format!("{column}.{fp}"),
    }
}

mod pattern;
mod schema;
mod where_eval;

pub use pattern::{search_record_batch, search_record_batch_with_options};
pub(crate) use pattern::{BatchSearchPlan, NestedPlan, search_record_batch_with_plan};
pub use schema::{search_metadata, search_metadata_for_table, search_schema};
pub(crate) use schema::search_schema_filtered;
pub use where_eval::{predicate_matches_field, search_record_batch_where, select_where_column_indices};
pub(crate) use where_eval::{
    BatchWherePlan, WherePlan, search_record_batch_where_with_plan,
    select_where_column_indices_filtered,
};

pub(super) trait DictKeyIndex {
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

pub(super) fn scalar_text_at(array: &dyn Array, idx: usize, binary_as_utf8: bool) -> Option<&str> {
    if !array.is_valid(idx) {
        return None;
    }
    match array.data_type() {
        DataType::Utf8 => Some(array.as_string::<i32>().value(idx)),
        DataType::LargeUtf8 => Some(array.as_string::<i64>().value(idx)),
        DataType::Utf8View => Some(array.as_string_view().value(idx)),
        DataType::Binary if binary_as_utf8 => {
            std::str::from_utf8(array.as_binary::<i32>().value(idx)).ok()
        }
        DataType::LargeBinary if binary_as_utf8 => {
            std::str::from_utf8(array.as_binary::<i64>().value(idx)).ok()
        }
        DataType::BinaryView if binary_as_utf8 => {
            std::str::from_utf8(array.as_binary_view().value(idx)).ok()
        }
        DataType::FixedSizeBinary(_) if binary_as_utf8 => {
            std::str::from_utf8(array.as_fixed_size_binary().value(idx)).ok()
        }
        DataType::Dictionary(key_type, _) => {
            dictionary_str_at(array, key_type.as_ref(), idx, binary_as_utf8)
        }
        _ => None,
    }
}

fn dictionary_str_at<'a>(
    array: &'a dyn Array,
    key_type: &DataType,
    idx: usize,
    binary_as_utf8: bool,
) -> Option<&'a str> {
    match key_type {
        DataType::Int8 => dict_entry_str(array.as_dictionary::<Int8Type>(), idx, binary_as_utf8),
        DataType::Int16 => dict_entry_str(array.as_dictionary::<Int16Type>(), idx, binary_as_utf8),
        DataType::Int32 => dict_entry_str(array.as_dictionary::<Int32Type>(), idx, binary_as_utf8),
        DataType::Int64 => dict_entry_str(array.as_dictionary::<Int64Type>(), idx, binary_as_utf8),
        DataType::UInt8 => dict_entry_str(array.as_dictionary::<UInt8Type>(), idx, binary_as_utf8),
        DataType::UInt16 => {
            dict_entry_str(array.as_dictionary::<UInt16Type>(), idx, binary_as_utf8)
        }
        DataType::UInt32 => {
            dict_entry_str(array.as_dictionary::<UInt32Type>(), idx, binary_as_utf8)
        }
        DataType::UInt64 => {
            dict_entry_str(array.as_dictionary::<UInt64Type>(), idx, binary_as_utf8)
        }
        _ => None,
    }
}

fn dict_entry_str<K>(
    dict: &DictionaryArray<K>,
    idx: usize,
    binary_as_utf8: bool,
) -> Option<&str>
where
    K: ArrowDictionaryKeyType,
    K::Native: DictKeyIndex,
{
    let dict_idx = dict.keys().value(idx).to_index()?;
    scalar_text_at(dict.values().as_ref(), dict_idx, binary_as_utf8)
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use arrow_schema::{Field, Fields, Schema};

    use super::*;
    use crate::format::DEFAULT_MAX_FIELD_DEPTH;
    use crate::matcher::{ColumnFilter, FieldPredicate, Matcher, MatcherOptions};

    #[test]
    fn max_depth_truncates_in_memory_schema_and_plans() {
        let mut current = Field::new("leaf", DataType::Utf8, false);
        for _ in 0..65 {
            current = Field::new("n", DataType::Struct(Fields::from(vec![current])), false);
        }
        let schema = Schema::new(vec![Field::new(
            "deep",
            DataType::Struct(Fields::from(vec![current])),
            false,
        )]);
        let matcher = Matcher::new("leaf", MatcherOptions::default()).unwrap();
        let pred = FieldPredicate::parse("*.leaf:hit", MatcherOptions::default()).unwrap();
        let filter = ColumnFilter::default();

        // At DEFAULT_MAX_FIELD_DEPTH (64), all three paths hit depth truncation.
        let mut schema_truncated = false;
        let schema_hits = search_schema_filtered(
            Path::new("mem.parquet"),
            None,
            &schema,
            &matcher,
            &filter,
            DEFAULT_MAX_FIELD_DEPTH,
            &mut schema_truncated,
            None,
            &mut |_| {},
        );
        assert!(schema_truncated);
        assert_eq!(schema_hits, 0);

        let mut plan_truncated = false;
        assert!(
            NestedPlan::build_root(
                schema.field(0).data_type(),
                "deep",
                &filter,
                ArrowScanOptions::new(false, false, DEFAULT_MAX_FIELD_DEPTH),
                &mut plan_truncated,
            )
            .is_none()
        );
        assert!(plan_truncated);

        let mut where_truncated = false;
        assert!(
            WherePlan::build_root(
                schema.field(0).data_type(),
                "deep",
                &filter,
                &pred,
                ArrowScanOptions::new(false, false, DEFAULT_MAX_FIELD_DEPTH),
                &mut where_truncated,
            )
            .is_none()
        );
        assert!(where_truncated);

        // At max_depth = 70, all three reach depth 66 without truncation.
        let mut schema_truncated_ok = false;
        let schema_hits_ok = search_schema_filtered(
            Path::new("mem.parquet"),
            None,
            &schema,
            &matcher,
            &filter,
            70,
            &mut schema_truncated_ok,
            None,
            &mut |_| {},
        );
        assert!(!schema_truncated_ok);
        assert_eq!(schema_hits_ok, 1);

        let mut plan_truncated_ok = false;
        assert!(
            NestedPlan::build_root(
                schema.field(0).data_type(),
                "deep",
                &filter,
                ArrowScanOptions::new(false, false, 70),
                &mut plan_truncated_ok,
            )
            .is_some()
        );
        assert!(!plan_truncated_ok);

        let mut where_truncated_ok = false;
        assert!(
            WherePlan::build_root(
                schema.field(0).data_type(),
                "deep",
                &filter,
                &pred,
                ArrowScanOptions::new(false, false, 70),
                &mut where_truncated_ok,
            )
            .is_some()
        );
        assert!(!where_truncated_ok);
    }
}
