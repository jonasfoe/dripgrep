use std::path::Path;

use arrow_schema::{DataType, Schema};

use crate::matcher::{ColumnFilter, Matcher};
use crate::model::{MatchKind, MatchSpan, SearchEvent};

use super::{format_full_column_path, is_nested_container, join_field_path};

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
