//! Arrow schema, metadata, and UTF-8 text column scanning (flat and nested).

use std::collections::HashSet;
use std::fmt::Write as _;
use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowDictionaryKeyType, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
    UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, DictionaryArray, OffsetSizeTrait, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions, array_value_to_string};
use arrow_schema::{DataType, Schema};

use crate::matcher::{ColumnFilter, FieldPredicate, Matcher};
use crate::model::{MatchKind, MatchSpan, SearchEvent};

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

fn is_searchable_text_type(dt: &DataType, binary_as_utf8: bool) -> bool {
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

/// Search file/container metadata entries and emit [`MatchKind::Metadata`] events.
pub fn search_metadata<'a>(
    path: &Path,
    entries: impl Iterator<Item = (&'a str, &'a str)>,
    matcher: &Matcher,
    max_count: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    search_metadata_for_table(path, None, entries, matcher, max_count, sink)
}

/// Search file/container metadata entries scoped to an optional `table` / member name.
pub fn search_metadata_for_table<'a>(
    path: &Path,
    table: Option<&str>,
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
                archive_path: Vec::new(),
                table: table.map(str::to_owned),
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
    let filter = ColumnFilter::new(column_filter, &[]).unwrap_or_default();
    let mut truncated = false;
    search_schema_filtered(
        path,
        None,
        schema,
        matcher,
        &filter,
        usize::MAX,
        &mut truncated,
        max_count,
        sink,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn search_schema_filtered(
    path: &Path,
    table: Option<&str>,
    schema: &Schema,
    matcher: &Matcher,
    col_filter: &ColumnFilter,
    max_depth: usize,
    depth_truncated: &mut bool,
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
        let nested = is_nested_container(field.data_type());
        if nested {
            if !col_filter.may_match_container(field.name()) {
                continue;
            }
        } else if !col_filter.matches_flat(field.name()) {
            continue;
        }

        let top_allowed = col_filter.matches_path(field.name());
        if top_allowed {
            let spans = matcher.find_spans(field.name());
            if !spans.is_empty() {
                emitted += 1;
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
                    archive_path: Vec::new(),
                    table: table.map(str::to_owned),
                    kind: MatchKind::Schema {
                        column: field.name().clone(),
                        field_path: None,
                        data_type: field.data_type().to_string(),
                        spans,
                    },
                });
            }
        }

        if nested {
            emitted += search_nested_schema_type(
                path,
                table,
                field.name(),
                "",
                field.data_type(),
                matcher,
                col_filter,
                top_allowed,
                0,
                max_depth,
                depth_truncated,
                max_count.map(|limit| limit.saturating_sub(emitted)),
                sink,
            );
        }
    }
    emitted
}

#[allow(clippy::too_many_arguments)]
fn search_nested_schema_type(
    path: &Path,
    table: Option<&str>,
    top_column: &str,
    prefix: &str,
    dt: &DataType,
    matcher: &Matcher,
    col_filter: &ColumnFilter,
    inherited: bool,
    depth: usize,
    max_depth: usize,
    depth_truncated: &mut bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    if remaining == Some(0) {
        return 0;
    }
    match dt {
        DataType::Struct(fields) => {
            if depth >= max_depth {
                *depth_truncated = true;
                return 0;
            }
            let mut emitted = 0u64;
            for child in fields {
                if let Some(limit) = remaining
                    && emitted >= limit
                {
                    break;
                }
                let child_path = join_field_path(prefix, child.name());
                let full_display = format_full_column_path(top_column, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full_display);
                if child_allowed {
                    let spans = matcher.find_spans(child.name());
                    if !spans.is_empty() {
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
                            archive_path: Vec::new(),
                            table: table.map(str::to_owned),
                            kind: MatchKind::Schema {
                                column: top_column.to_owned(),
                                field_path: Some(child_path.clone()),
                                data_type: child.data_type().to_string(),
                                spans: shifted_spans,
                            },
                        });
                    }
                }
                if child_allowed || is_nested_container(child.data_type()) {
                    emitted += search_nested_schema_type(
                        path,
                        table,
                        top_column,
                        &child_path,
                        child.data_type(),
                        matcher,
                        col_filter,
                        child_allowed,
                        depth + 1,
                        max_depth,
                        depth_truncated,
                        remaining.map(|limit| limit.saturating_sub(emitted)),
                        sink,
                    );
                }
            }
            emitted
        }
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => {
            if depth >= max_depth {
                *depth_truncated = true;
                return 0;
            }
            let child_path = join_field_path(prefix, "[]");
            let full_display = format_full_column_path(top_column, Some(&child_path));
            let child_allowed = inherited || col_filter.matches_path(&full_display);
            search_nested_schema_type(
                path,
                table,
                top_column,
                &child_path,
                f.data_type(),
                matcher,
                col_filter,
                child_allowed,
                depth + 1,
                max_depth,
                depth_truncated,
                remaining,
                sink,
            )
        }
        DataType::Map(entries_field, _) => {
            if depth >= max_depth {
                *depth_truncated = true;
                return 0;
            }
            if let DataType::Struct(fields) = entries_field.data_type() {
                let mut emitted = 0u64;
                if let Some(key_field) = fields.first() {
                    let key_path = join_field_path(prefix, "[].key");
                    let full_display = format_full_column_path(top_column, Some(&key_path));
                    let key_allowed = inherited || col_filter.matches_path(&full_display);
                    emitted += search_nested_schema_type(
                        path,
                        table,
                        top_column,
                        &key_path,
                        key_field.data_type(),
                        matcher,
                        col_filter,
                        key_allowed,
                        depth + 1,
                        max_depth,
                        depth_truncated,
                        remaining,
                        sink,
                    );
                }
                if let Some(val_field) = fields.get(1) {
                    let val_path = join_field_path(prefix, "[].value");
                    let full_display = format_full_column_path(top_column, Some(&val_path));
                    let val_allowed = inherited || col_filter.matches_path(&full_display);
                    emitted += search_nested_schema_type(
                        path,
                        table,
                        top_column,
                        &val_path,
                        val_field.data_type(),
                        matcher,
                        col_filter,
                        val_allowed,
                        depth + 1,
                        max_depth,
                        depth_truncated,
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
        all_types,
        false,
        usize::MAX,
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
    all_types: bool,
    binary_as_utf8: bool,
    max_depth: usize,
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

        if is_searchable_text_type(field.data_type(), binary_as_utf8) {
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
                binary_as_utf8,
                col_remaining,
                sink,
            );
        } else if all_types && is_printable_scalar_type(field.data_type()) {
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
                all_types,
                binary_as_utf8,
                max_depth,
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
                binary_as_utf8,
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
        all_types: bool,
        binary_as_utf8: bool,
        max_depth: usize,
        depth_truncated: &mut bool,
    ) -> Option<Self> {
        let top_allowed = col_filter.matches_path(top_column);
        if !is_nested_container(dt) {
            if !top_allowed {
                return None;
            }
            let leaf_ok = is_searchable_text_type(dt, binary_as_utf8)
                || (all_types && is_printable_scalar_type(dt));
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
            all_types,
            binary_as_utf8,
            0,
            max_depth,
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
        all_types: bool,
        binary_as_utf8: bool,
        depth: usize,
        max_depth: usize,
        depth_truncated: &mut bool,
    ) -> Option<Self> {
        let leaf_ok = is_searchable_text_type(dt, binary_as_utf8)
            || (all_types && is_printable_scalar_type(dt));
        if leaf_ok {
            return inherited.then(|| Self::Leaf {
                field_path: prefix.to_owned(),
            });
        }
        match dt {
            DataType::Struct(fields) => {
                if depth >= max_depth {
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
                            all_types,
                            binary_as_utf8,
                            depth + 1,
                            max_depth,
                            depth_truncated,
                        )
                        .map(|p| (idx, p))
                    })
                    .collect();
                (!children.is_empty()).then_some(Self::Struct(children))
            }
            DataType::List(f) => {
                if depth >= max_depth {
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
                    all_types,
                    binary_as_utf8,
                    depth + 1,
                    max_depth,
                    depth_truncated,
                )
                .map(|p| Self::List(Box::new(p)))
            }
            DataType::LargeList(f) => {
                if depth >= max_depth {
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
                    all_types,
                    binary_as_utf8,
                    depth + 1,
                    max_depth,
                    depth_truncated,
                )
                .map(|p| Self::LargeList(Box::new(p)))
            }
            DataType::FixedSizeList(f, _) => {
                if depth >= max_depth {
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
                    all_types,
                    binary_as_utf8,
                    depth + 1,
                    max_depth,
                    depth_truncated,
                )
                .map(|p| Self::FixedSizeList(Box::new(p)))
            }
            DataType::ListView(f) => {
                if depth >= max_depth {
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
                    all_types,
                    binary_as_utf8,
                    depth + 1,
                    max_depth,
                    depth_truncated,
                )
                .map(|p| Self::ListView(Box::new(p)))
            }
            DataType::LargeListView(f) => {
                if depth >= max_depth {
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
                    all_types,
                    binary_as_utf8,
                    depth + 1,
                    max_depth,
                    depth_truncated,
                )
                .map(|p| Self::LargeListView(Box::new(p)))
            }
            DataType::Map(entries_field, _) => {
                if depth >= max_depth {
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
                        all_types,
                        binary_as_utf8,
                        depth + 1,
                        max_depth,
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
                        all_types,
                        binary_as_utf8,
                        depth + 1,
                        max_depth,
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

fn scalar_text_at(array: &dyn Array, idx: usize, binary_as_utf8: bool) -> Option<&str> {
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

// --- Typed `column:value` (`--where`) predicate matching ---

/// Return `true` if `top_name` or any reachable nested leaf under `dt` satisfies `pred`.
pub fn predicate_matches_field(pred: &FieldPredicate, top_name: &str, dt: &DataType) -> bool {
    let filter = ColumnFilter::default();
    let mut truncated = false;
    WherePlan::build_root(dt, top_name, &filter, pred, false, usize::MAX, &mut truncated).is_some()
}

/// Select top-level Arrow column indices needed to evaluate all `predicates` (`AND` semantics).
///
/// Returns `None` if ANY predicate has zero matching compatible columns in `schema`
/// (enabling instant footer-only file skipping).
pub fn select_where_column_indices(
    schema: &Schema,
    predicates: &[FieldPredicate],
    column_filter: &[String],
) -> Option<Vec<usize>> {
    let filter = ColumnFilter::new(column_filter, &[]).unwrap_or_default();
    let mut truncated = false;
    select_where_column_indices_filtered(
        schema,
        predicates,
        &filter,
        false,
        usize::MAX,
        &mut truncated,
    )
}

pub(crate) fn select_where_column_indices_filtered(
    schema: &Schema,
    predicates: &[FieldPredicate],
    col_filter: &ColumnFilter,
    binary_as_utf8: bool,
    max_depth: usize,
    depth_truncated: &mut bool,
) -> Option<Vec<usize>> {
    if predicates.is_empty() {
        return Some(Vec::new());
    }

    let mut needed = vec![false; schema.fields().len()];
    for pred in predicates {
        let mut pred_matched_any = false;
        for (idx, field) in schema.fields().iter().enumerate() {
            if WherePlan::build_root(
                field.data_type(),
                field.name(),
                col_filter,
                pred,
                binary_as_utf8,
                max_depth,
                depth_truncated,
            )
            .is_some()
            {
                needed[idx] = true;
                pred_matched_any = true;
            }
        }
        if !pred_matched_any {
            return None;
        }
    }

    Some(
        needed
            .into_iter()
            .enumerate()
            .filter_map(|(idx, keep)| keep.then_some(idx))
            .collect(),
    )
}

#[derive(Clone)]
struct WhereHit {
    row_in_batch: usize,
    column: String,
    field_path: Option<String>,
    value: String,
}

pub(crate) enum WherePlan {
    Leaf {
        field_path: Option<String>,
    },
    Struct(Vec<(usize, WherePlan)>),
    List(Box<WherePlan>),
    LargeList(Box<WherePlan>),
    FixedSizeList(Box<WherePlan>),
    ListView(Box<WherePlan>),
    LargeListView(Box<WherePlan>),
    Map {
        key: Option<Box<WherePlan>>,
        value: Option<Box<WherePlan>>,
    },
}

impl WherePlan {
    pub(crate) fn build_root(
        dt: &DataType,
        top_column: &str,
        col_filter: &ColumnFilter,
        pred: &FieldPredicate,
        binary_as_utf8: bool,
        max_depth: usize,
        depth_truncated: &mut bool,
    ) -> Option<Self> {
        let top_allowed = col_filter.matches_path(top_column);
        if !is_nested_container(dt) {
            if !top_allowed {
                return None;
            }
            return (pred.matches_column(top_column)
                && pred.is_compatible_scalar_type_with_binary(dt, binary_as_utf8))
            .then_some(Self::Leaf { field_path: None });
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
            pred,
            binary_as_utf8,
            0,
            max_depth,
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
        pred: &FieldPredicate,
        binary_as_utf8: bool,
        depth: usize,
        max_depth: usize,
        depth_truncated: &mut bool,
    ) -> Option<Self> {
        let full_path = format_full_column_path(
            top_column,
            (!prefix.is_empty()).then_some(prefix),
        );
        if inherited
            && pred.matches_column(&full_path)
            && pred.is_compatible_scalar_type_with_binary(dt, binary_as_utf8)
        {
            return Some(Self::Leaf {
                field_path: (!prefix.is_empty()).then(|| prefix.to_owned()),
            });
        }
        match dt {
            DataType::Struct(fields) => {
                if depth >= max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let children: Vec<(usize, WherePlan)> = fields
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
                            pred,
                            binary_as_utf8,
                            depth + 1,
                            max_depth,
                            depth_truncated,
                        )
                        .map(|p| (idx, p))
                    })
                    .collect();
                (!children.is_empty()).then_some(Self::Struct(children))
            }
            DataType::List(f) => {
                if depth >= max_depth {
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
                    pred,
                    binary_as_utf8,
                    depth + 1,
                    max_depth,
                    depth_truncated,
                )
                .map(|p| Self::List(Box::new(p)))
            }
            DataType::LargeList(f) => {
                if depth >= max_depth {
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
                    pred,
                    binary_as_utf8,
                    depth + 1,
                    max_depth,
                    depth_truncated,
                )
                .map(|p| Self::LargeList(Box::new(p)))
            }
            DataType::FixedSizeList(f, _) => {
                if depth >= max_depth {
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
                    pred,
                    binary_as_utf8,
                    depth + 1,
                    max_depth,
                    depth_truncated,
                )
                .map(|p| Self::FixedSizeList(Box::new(p)))
            }
            DataType::ListView(f) => {
                if depth >= max_depth {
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
                    pred,
                    binary_as_utf8,
                    depth + 1,
                    max_depth,
                    depth_truncated,
                )
                .map(|p| Self::ListView(Box::new(p)))
            }
            DataType::LargeListView(f) => {
                if depth >= max_depth {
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
                    pred,
                    binary_as_utf8,
                    depth + 1,
                    max_depth,
                    depth_truncated,
                )
                .map(|p| Self::LargeListView(Box::new(p)))
            }
            DataType::Map(entries_field, _) => {
                if depth >= max_depth {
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
                        pred,
                        binary_as_utf8,
                        depth + 1,
                        max_depth,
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
                        pred,
                        binary_as_utf8,
                        depth + 1,
                        max_depth,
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

/// Search `batch` using typed `column:value` predicates (`AND` semantics across multiple predicates).
pub fn search_record_batch_where(
    path: &Path,
    batch: &RecordBatch,
    row_offset: u64,
    predicates: &[FieldPredicate],
    column_filter: &[String],
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let filter = ColumnFilter::new(column_filter, &[]).unwrap_or_default();
    let mut truncated = false;
    search_record_batch_where_filtered(
        path,
        None,
        batch,
        row_offset,
        predicates,
        &filter,
        false,
        usize::MAX,
        &mut truncated,
        remaining,
        sink,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn search_record_batch_where_filtered(
    path: &Path,
    table: Option<&str>,
    batch: &RecordBatch,
    row_offset: u64,
    predicates: &[FieldPredicate],
    col_filter: &ColumnFilter,
    binary_as_utf8: bool,
    max_depth: usize,
    depth_truncated: &mut bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    if predicates.is_empty() || remaining == Some(0) {
        return 0;
    }

    if predicates.len() == 1 {
        let mut emitted = 0u64;
        let pred = &predicates[0];
        let schema = batch.schema();
        for (col_idx, field) in schema.fields().iter().enumerate() {
            if let Some(limit) = remaining
                && emitted >= limit
            {
                break;
            }
            let Some(plan) = WherePlan::build_root(
                field.data_type(),
                field.name(),
                col_filter,
                pred,
                binary_as_utf8,
                max_depth,
                depth_truncated,
            ) else {
                continue;
            };
            scan_where_column(
                field.name(),
                batch.column(col_idx).as_ref(),
                &plan,
                pred,
                binary_as_utf8,
                &mut |row_in_batch, field_path, val| {
                    if let Some(limit) = remaining
                        && emitted >= limit
                    {
                        return false;
                    }
                    emitted += 1;
                    let len = val.len();
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
                        archive_path: Vec::new(),
                        table: table.map(str::to_owned),
                        kind: MatchKind::Value {
                            row: row_offset + row_in_batch as u64,
                            column: field.name().clone(),
                            field_path,
                            value: val,
                            spans: vec![MatchSpan { start: 0, end: len }],
                        },
                    });
                    true
                },
            );
        }
        return emitted;
    }

    // Multiple `--where` clauses: all predicates must match on the same row.
    let schema = batch.schema();
    let mut per_pred_hits: Vec<Vec<WhereHit>> = Vec::with_capacity(predicates.len());
    let mut common_rows: Option<HashSet<usize>> = None;

    for pred in predicates {
        let mut hits = Vec::new();
        let mut rows_set = HashSet::new();
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let Some(plan) = WherePlan::build_root(
                field.data_type(),
                field.name(),
                col_filter,
                pred,
                binary_as_utf8,
                max_depth,
                depth_truncated,
            ) else {
                continue;
            };
            scan_where_column(
                field.name(),
                batch.column(col_idx).as_ref(),
                &plan,
                pred,
                binary_as_utf8,
                &mut |row_in_batch, field_path, val| {
                    if let Some(allowed) = &common_rows
                        && !allowed.contains(&row_in_batch)
                    {
                        return true;
                    }
                    rows_set.insert(row_in_batch);
                    hits.push(WhereHit {
                        row_in_batch,
                        column: field.name().clone(),
                        field_path,
                        value: val,
                    });
                    true
                },
            );
        }
        if rows_set.is_empty() {
            return 0;
        }
        common_rows = Some(match common_rows {
            None => rows_set,
            Some(prev) => prev.intersection(&rows_set).copied().collect(),
        });
        if common_rows.as_ref().is_some_and(HashSet::is_empty) {
            return 0;
        }
        per_pred_hits.push(hits);
    }

    let surviving = common_rows.unwrap_or_default();
    let mut combined: Vec<WhereHit> = per_pred_hits
        .into_iter()
        .flatten()
        .filter(|h| surviving.contains(&h.row_in_batch))
        .collect();
    combined.sort_by_key(|h| h.row_in_batch);

    let mut emitted = 0u64;
    for hit in combined {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        emitted += 1;
        let len = hit.value.len();
        sink(SearchEvent::Match {
            path: path.to_path_buf(),
            archive_path: Vec::new(),
            table: table.map(str::to_owned),
            kind: MatchKind::Value {
                row: row_offset + hit.row_in_batch as u64,
                column: hit.column,
                field_path: hit.field_path,
                value: hit.value,
                spans: vec![MatchSpan { start: 0, end: len }],
            },
        });
    }
    emitted
}

fn scan_where_column(
    _top_column: &str,
    array: &dyn Array,
    plan: &WherePlan,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
    on_hit: &mut dyn FnMut(usize, Option<String>, String) -> bool,
) {
    if let WherePlan::Leaf { field_path } = plan {
        scan_where_scalar_array(array, field_path.as_deref(), pred, binary_as_utf8, on_hit);
        return;
    }
    for row_idx in 0..array.len() {
        if !visit_where_nested(row_idx, array, row_idx, plan, pred, binary_as_utf8, on_hit) {
            break;
        }
    }
}

fn visit_where_nested(
    row_in_batch: usize,
    array: &dyn Array,
    idx: usize,
    plan: &WherePlan,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
    on_hit: &mut dyn FnMut(usize, Option<String>, String) -> bool,
) -> bool {
    if !array.is_valid(idx) {
        return true;
    }
    match plan {
        WherePlan::Leaf { field_path } => {
            if let Some(val) = match_where_scalar_at(array, idx, pred, binary_as_utf8) {
                return on_hit(row_in_batch, field_path.clone(), val);
            }
            true
        }
        WherePlan::Struct(children) => {
            let struct_arr = array.as_struct();
            for (child_idx, child_plan) in children {
                if !visit_where_nested(
                    row_in_batch,
                    struct_arr.column(*child_idx).as_ref(),
                    idx,
                    child_plan,
                    pred,
                    binary_as_utf8,
                    on_hit,
                ) {
                    return false;
                }
            }
            true
        }
        WherePlan::List(inner) => {
            let list_arr = array.as_list::<i32>();
            let offsets = list_arr.offsets();
            visit_where_slice(
                row_in_batch,
                list_arr.values().as_ref(),
                offsets[idx] as usize,
                offsets[idx + 1] as usize,
                inner,
                pred,
                binary_as_utf8,
                on_hit,
            )
        }
        WherePlan::LargeList(inner) => {
            let list_arr = array.as_list::<i64>();
            let offsets = list_arr.offsets();
            visit_where_slice(
                row_in_batch,
                list_arr.values().as_ref(),
                offsets[idx] as usize,
                offsets[idx + 1] as usize,
                inner,
                pred,
                binary_as_utf8,
                on_hit,
            )
        }
        WherePlan::FixedSizeList(inner) => {
            let list_arr = array.as_fixed_size_list();
            let len = list_arr.value_length() as usize;
            let start = idx * len;
            visit_where_slice(
                row_in_batch,
                list_arr.values().as_ref(),
                start,
                start + len,
                inner,
                pred,
                binary_as_utf8,
                on_hit,
            )
        }
        WherePlan::ListView(inner) => {
            let list_arr = array.as_list_view::<i32>();
            let start = list_arr.offsets()[idx] as usize;
            let size = list_arr.sizes()[idx] as usize;
            visit_where_slice(
                row_in_batch,
                list_arr.values().as_ref(),
                start,
                start + size,
                inner,
                pred,
                binary_as_utf8,
                on_hit,
            )
        }
        WherePlan::LargeListView(inner) => {
            let list_arr = array.as_list_view::<i64>();
            let start = list_arr.offsets()[idx] as usize;
            let size = list_arr.sizes()[idx] as usize;
            visit_where_slice(
                row_in_batch,
                list_arr.values().as_ref(),
                start,
                start + size,
                inner,
                pred,
                binary_as_utf8,
                on_hit,
            )
        }
        WherePlan::Map { key, value } => {
            let map_arr = array.as_map();
            let offsets = map_arr.offsets();
            let start = offsets[idx] as usize;
            let end = offsets[idx + 1] as usize;
            if let Some(kp) = key
                && !visit_where_slice(
                    row_in_batch,
                    map_arr.keys().as_ref(),
                    start,
                    end,
                    kp,
                    pred,
                    binary_as_utf8,
                    on_hit,
                )
            {
                return false;
            }
            if let Some(vp) = value
                && !visit_where_slice(
                    row_in_batch,
                    map_arr.values().as_ref(),
                    start,
                    end,
                    vp,
                    pred,
                    binary_as_utf8,
                    on_hit,
                )
            {
                return false;
            }
            true
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn visit_where_slice(
    row_in_batch: usize,
    values: &dyn Array,
    start: usize,
    end: usize,
    plan: &WherePlan,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
    on_hit: &mut dyn FnMut(usize, Option<String>, String) -> bool,
) -> bool {
    for elem_idx in start..end {
        if !visit_where_nested(
            row_in_batch,
            values,
            elem_idx,
            plan,
            pred,
            binary_as_utf8,
            on_hit,
        ) {
            return false;
        }
    }
    true
}

fn scan_where_scalar_array(
    array: &dyn Array,
    field_path: Option<&str>,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
    on_hit: &mut dyn FnMut(usize, Option<String>, String) -> bool,
) {
    let owned_fp = field_path.map(str::to_owned);
    match array.data_type() {
        DataType::Utf8 => {
            let arr = array.as_string::<i32>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    let s = arr.value(i);
                    if pred.matches_str(s) && !on_hit(i, owned_fp.clone(), s.to_owned()) {
                        break;
                    }
                }
            }
        }
        DataType::LargeUtf8 => {
            let arr = array.as_string::<i64>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    let s = arr.value(i);
                    if pred.matches_str(s) && !on_hit(i, owned_fp.clone(), s.to_owned()) {
                        break;
                    }
                }
            }
        }
        DataType::Utf8View => {
            let arr = array.as_string_view();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    let s = arr.value(i);
                    if pred.matches_str(s) && !on_hit(i, owned_fp.clone(), s.to_owned()) {
                        break;
                    }
                }
            }
        }
        DataType::Binary if binary_as_utf8 => {
            let arr = array.as_binary::<i32>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && let Ok(s) = std::str::from_utf8(arr.value(i))
                    && pred.matches_str(s)
                    && !on_hit(i, owned_fp.clone(), s.to_owned())
                {
                    break;
                }
            }
        }
        DataType::LargeBinary if binary_as_utf8 => {
            let arr = array.as_binary::<i64>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && let Ok(s) = std::str::from_utf8(arr.value(i))
                    && pred.matches_str(s)
                    && !on_hit(i, owned_fp.clone(), s.to_owned())
                {
                    break;
                }
            }
        }
        DataType::BinaryView if binary_as_utf8 => {
            let arr = array.as_binary_view();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && let Ok(s) = std::str::from_utf8(arr.value(i))
                    && pred.matches_str(s)
                    && !on_hit(i, owned_fp.clone(), s.to_owned())
                {
                    break;
                }
            }
        }
        DataType::FixedSizeBinary(_) if binary_as_utf8 => {
            let arr = array.as_fixed_size_binary();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && let Ok(s) = std::str::from_utf8(arr.value(i))
                    && pred.matches_str(s)
                    && !on_hit(i, owned_fp.clone(), s.to_owned())
                {
                    break;
                }
            }
        }
        DataType::Dictionary(key_type, _) => match key_type.as_ref() {
            DataType::Int8 => scan_where_dict(
                array.as_dictionary::<Int8Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::Int16 => scan_where_dict(
                array.as_dictionary::<Int16Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::Int32 => scan_where_dict(
                array.as_dictionary::<Int32Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::Int64 => scan_where_dict(
                array.as_dictionary::<Int64Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::UInt8 => scan_where_dict(
                array.as_dictionary::<UInt8Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::UInt16 => scan_where_dict(
                array.as_dictionary::<UInt16Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::UInt32 => scan_where_dict(
                array.as_dictionary::<UInt32Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::UInt64 => scan_where_dict(
                array.as_dictionary::<UInt64Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            _ => {}
        },
        DataType::Int8 => {
            let Some(target) = pred.value_i64().and_then(|v| i8::try_from(v).ok()) else { return; };
            let arr = array.as_primitive::<Int8Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) && arr.value(i) == target && !on_hit(i, owned_fp.clone(), target.to_string()) {
                    break;
                }
            }
        }
        DataType::Int16 => {
            let Some(target) = pred.value_i64().and_then(|v| i16::try_from(v).ok()) else { return; };
            let arr = array.as_primitive::<Int16Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) && arr.value(i) == target && !on_hit(i, owned_fp.clone(), target.to_string()) {
                    break;
                }
            }
        }
        DataType::Int32 => {
            let Some(target) = pred.value_i64().and_then(|v| i32::try_from(v).ok()) else { return; };
            let arr = array.as_primitive::<Int32Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) && arr.value(i) == target && !on_hit(i, owned_fp.clone(), target.to_string()) {
                    break;
                }
            }
        }
        DataType::Int64 => {
            let Some(target) = pred.value_i64() else { return; };
            let arr = array.as_primitive::<Int64Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) && arr.value(i) == target && !on_hit(i, owned_fp.clone(), target.to_string()) {
                    break;
                }
            }
        }
        DataType::UInt8 => {
            let Some(target) = pred.value_u64().and_then(|v| u8::try_from(v).ok()) else { return; };
            let arr = array.as_primitive::<UInt8Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) && arr.value(i) == target && !on_hit(i, owned_fp.clone(), target.to_string()) {
                    break;
                }
            }
        }
        DataType::UInt16 => {
            let Some(target) = pred.value_u64().and_then(|v| u16::try_from(v).ok()) else { return; };
            let arr = array.as_primitive::<UInt16Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) && arr.value(i) == target && !on_hit(i, owned_fp.clone(), target.to_string()) {
                    break;
                }
            }
        }
        DataType::UInt32 => {
            let Some(target) = pred.value_u64().and_then(|v| u32::try_from(v).ok()) else { return; };
            let arr = array.as_primitive::<UInt32Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) && arr.value(i) == target && !on_hit(i, owned_fp.clone(), target.to_string()) {
                    break;
                }
            }
        }
        DataType::UInt64 => {
            let Some(target) = pred.value_u64() else { return; };
            let arr = array.as_primitive::<UInt64Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) && arr.value(i) == target && !on_hit(i, owned_fp.clone(), target.to_string()) {
                    break;
                }
            }
        }
        DataType::Float32 => {
            let Some(target) = pred.value_f64().map(|v| v as f32) else { return; };
            let arr = array.as_primitive::<Float32Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) && arr.value(i) == target && !on_hit(i, owned_fp.clone(), arr.value(i).to_string()) {
                    break;
                }
            }
        }
        DataType::Float64 => {
            let Some(target) = pred.value_f64() else { return; };
            let arr = array.as_primitive::<Float64Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) && arr.value(i) == target && !on_hit(i, owned_fp.clone(), arr.value(i).to_string()) {
                    break;
                }
            }
        }
        DataType::Boolean => {
            let Some(target) = pred.value_bool() else { return; };
            let arr = array.as_boolean();
            for i in 0..arr.len() {
                if arr.is_valid(i) && arr.value(i) == target && !on_hit(i, owned_fp.clone(), target.to_string()) {
                    break;
                }
            }
        }
        _ => {}
    }
}

fn scan_where_dict<K>(
    dict: &DictionaryArray<K>,
    field_path: Option<String>,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
    on_hit: &mut dyn FnMut(usize, Option<String>, String) -> bool,
) where
    K: ArrowDictionaryKeyType,
    K::Native: DictKeyIndex,
{
    let values = dict.values();
    let hits: Vec<Option<&str>> = match values.data_type() {
        DataType::Utf8 => {
            let arr = values.as_string::<i32>();
            (0..arr.len())
                .map(|i| arr.is_valid(i).then(|| arr.value(i)).filter(|s| pred.matches_str(s)))
                .collect()
        }
        DataType::LargeUtf8 => {
            let arr = values.as_string::<i64>();
            (0..arr.len())
                .map(|i| arr.is_valid(i).then(|| arr.value(i)).filter(|s| pred.matches_str(s)))
                .collect()
        }
        DataType::Utf8View => {
            let arr = values.as_string_view();
            (0..arr.len())
                .map(|i| arr.is_valid(i).then(|| arr.value(i)).filter(|s| pred.matches_str(s)))
                .collect()
        }
        DataType::Binary if binary_as_utf8 => {
            let arr = values.as_binary::<i32>();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())
                        .flatten()
                        .filter(|s| pred.matches_str(s))
                })
                .collect()
        }
        DataType::LargeBinary if binary_as_utf8 => {
            let arr = values.as_binary::<i64>();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())
                        .flatten()
                        .filter(|s| pred.matches_str(s))
                })
                .collect()
        }
        DataType::BinaryView if binary_as_utf8 => {
            let arr = values.as_binary_view();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())
                        .flatten()
                        .filter(|s| pred.matches_str(s))
                })
                .collect()
        }
        DataType::FixedSizeBinary(_) if binary_as_utf8 => {
            let arr = values.as_fixed_size_binary();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())
                        .flatten()
                        .filter(|s| pred.matches_str(s))
                })
                .collect()
        }
        _ => return,
    };
    if hits.iter().all(Option::is_none) {
        return;
    }

    let keys = dict.keys();
    for row_idx in 0..keys.len() {
        if !keys.is_valid(row_idx) {
            continue;
        }
        let Some(dict_idx) = keys.value(row_idx).to_index() else {
            continue;
        };
        if let Some(Some(s)) = hits.get(dict_idx)
            && !on_hit(row_idx, field_path.clone(), (*s).to_owned())
        {
            break;
        }
    }
}

fn match_where_scalar_at(
    array: &dyn Array,
    idx: usize,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
) -> Option<String> {
    if !array.is_valid(idx) {
        return None;
    }
    if let Some(s) = scalar_text_at(array, idx, binary_as_utf8) {
        return pred.matches_str(s).then(|| s.to_owned());
    }
    match array.data_type() {
        DataType::Int8 => {
            let v = array.as_primitive::<Int8Type>().value(idx);
            pred.value_i64()
                .and_then(|t| i8::try_from(t).ok())
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::Int16 => {
            let v = array.as_primitive::<Int16Type>().value(idx);
            pred.value_i64()
                .and_then(|t| i16::try_from(t).ok())
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::Int32 => {
            let v = array.as_primitive::<Int32Type>().value(idx);
            pred.value_i64()
                .and_then(|t| i32::try_from(t).ok())
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::Int64 => {
            let v = array.as_primitive::<Int64Type>().value(idx);
            pred.value_i64().filter(|t| *t == v).map(|_| v.to_string())
        }
        DataType::UInt8 => {
            let v = array.as_primitive::<UInt8Type>().value(idx);
            pred.value_u64()
                .and_then(|t| u8::try_from(t).ok())
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::UInt16 => {
            let v = array.as_primitive::<UInt16Type>().value(idx);
            pred.value_u64()
                .and_then(|t| u16::try_from(t).ok())
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::UInt32 => {
            let v = array.as_primitive::<UInt32Type>().value(idx);
            pred.value_u64()
                .and_then(|t| u32::try_from(t).ok())
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::UInt64 => {
            let v = array.as_primitive::<UInt64Type>().value(idx);
            pred.value_u64().filter(|t| *t == v).map(|_| v.to_string())
        }
        DataType::Float32 => {
            let v = array.as_primitive::<Float32Type>().value(idx);
            pred.value_f64()
                .map(|t| t as f32)
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::Float64 => {
            let v = array.as_primitive::<Float64Type>().value(idx);
            pred.value_f64().filter(|t| *t == v).map(|_| v.to_string())
        }
        DataType::Boolean => {
            let v = array.as_boolean().value(idx);
            pred.value_bool().filter(|t| *t == v).map(|_| v.to_string())
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::format::DEFAULT_MAX_FIELD_DEPTH;
    use crate::matcher::MatcherOptions;
    use arrow_schema::{Field, Fields};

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
                false,
                false,
                DEFAULT_MAX_FIELD_DEPTH,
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
                false,
                DEFAULT_MAX_FIELD_DEPTH,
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
                false,
                false,
                70,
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
                false,
                70,
                &mut where_truncated_ok,
            )
            .is_some()
        );
        assert!(!where_truncated_ok);
    }
}
