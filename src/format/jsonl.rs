//! Streaming JSONL / NDJSON (and gzipped `.jsonl.gz` / `.ndjson.gz`) search adapter.

use std::collections::HashSet;
use std::io::BufRead;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::Value;

use crate::error::DripError;
use crate::format::{FileSearchOptions, open_maybe_gzip_bufread};
use crate::matcher::{FieldPredicate, Matcher, SearchQuery};
use crate::model::{FileStats, MatchKind, MatchSpan, SearchEvent};
use crate::text::{column_allowed, format_full_column_path, join_field_path};

const SCHEMA_ONLY_SAMPLE_LINES: u64 = 1000;

fn json_type_label(val: &Value) -> &'static str {
    match val {
        Value::Null => "Null",
        Value::Bool(_) => "Boolean",
        Value::Number(n) => {
            if n.is_i64() || n.is_u64() {
                "Int64"
            } else {
                "Float64"
            }
        }
        Value::String(_) => "Utf8",
        Value::Array(_) => "List",
        Value::Object(_) => "Struct",
    }
}

fn trim_ascii_whitespace(mut bytes: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = bytes.split_first() {
        if first.is_ascii_whitespace() {
            bytes = rest;
        } else {
            break;
        }
    }
    while let Some((&last, rest)) = bytes.split_last() {
        if last.is_ascii_whitespace() {
            bytes = rest;
        } else {
            break;
        }
    }
    bytes
}

/// Search a JSONL / NDJSON file (plain or `.gz`) sequentially line by line.
pub(crate) fn search_jsonl_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let mut stats = FileStats::default();

    let schema_only = match query {
        SearchQuery::Pattern(_) => {
            if !opts.scope.schema && !opts.scope.values {
                return Ok(stats);
            }
            opts.scope.schema && !opts.scope.values
        }
        SearchQuery::Where(preds) => {
            if !opts.scope.values || preds.is_empty() {
                return Ok(stats);
            }
            false
        }
    };

    let mut reader = open_maybe_gzip_bufread(path)?;
    let mut line_buf = Vec::with_capacity(4096);
    let mut row_idx = 0u64;
    let mut seen_schema_paths: HashSet<String> = HashSet::new();
    let mut seen_top_cols: HashSet<String> = HashSet::new();

    loop {
        if schema_only && row_idx >= SCHEMA_ONLY_SAMPLE_LINES {
            break;
        }
        if (row_idx & 255) == 0 && cancel.load(Ordering::Relaxed) {
            break;
        }
        if let Some(limit) = opts.max_count
            && stats.total_matches() >= limit
        {
            break;
        }

        line_buf.clear();
        let bytes_read = reader.read_until(b'\n', &mut line_buf)?;
        if bytes_read == 0 {
            break;
        }
        let trimmed = trim_ascii_whitespace(&line_buf);
        if trimmed.is_empty() {
            continue;
        }

        let record: Value = serde_json::from_slice(trimmed)?;

        match query {
            SearchQuery::Pattern(matcher) => {
                search_json_record_pattern(
                    path,
                    row_idx,
                    &record,
                    matcher,
                    opts,
                    &mut stats,
                    &mut seen_schema_paths,
                    &mut seen_top_cols,
                    sink,
                );
            }
            SearchQuery::Where(preds) => {
                search_json_record_where(
                    path,
                    row_idx,
                    &record,
                    preds,
                    opts,
                    &mut stats,
                    &mut seen_top_cols,
                    sink,
                );
            }
        }

        row_idx += 1;
        stats.rows_scanned = row_idx;
    }

    if opts.scope.values {
        stats.columns_scanned = seen_top_cols.len();
    }

    Ok(stats)
}

/// Search a standalone `.json` / `.json.gz` file (array of objects -> rows, or single object -> row 0).
pub(crate) fn search_json_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let mut stats = FileStats::default();

    let schema_only = match query {
        SearchQuery::Pattern(_) => {
            if !opts.scope.schema && !opts.scope.values {
                return Ok(stats);
            }
            opts.scope.schema && !opts.scope.values
        }
        SearchQuery::Where(preds) => {
            if !opts.scope.values || preds.is_empty() {
                return Ok(stats);
            }
            false
        }
    };

    if cancel.load(Ordering::Relaxed) {
        return Ok(stats);
    }

    let reader = open_maybe_gzip_bufread(path)?;
    let root: Value = serde_json::from_reader(reader)?;
    let mut seen_schema_paths: HashSet<String> = HashSet::new();
    let mut seen_top_cols: HashSet<String> = HashSet::new();

    match root {
        Value::Array(items) => {
            for (idx, item) in items.iter().enumerate() {
                let row_idx = idx as u64;
                if schema_only && row_idx >= SCHEMA_ONLY_SAMPLE_LINES {
                    break;
                }
                if (row_idx & 255) == 0 && cancel.load(Ordering::Relaxed) {
                    break;
                }
                if let Some(limit) = opts.max_count
                    && stats.total_matches() >= limit
                {
                    break;
                }
                match query {
                    SearchQuery::Pattern(matcher) => search_json_record_pattern(
                        path,
                        row_idx,
                        item,
                        matcher,
                        opts,
                        &mut stats,
                        &mut seen_schema_paths,
                        &mut seen_top_cols,
                        sink,
                    ),
                    SearchQuery::Where(preds) => search_json_record_where(
                        path,
                        row_idx,
                        item,
                        preds,
                        opts,
                        &mut stats,
                        &mut seen_top_cols,
                        sink,
                    ),
                }
                stats.rows_scanned = row_idx + 1;
            }
        }
        other => {
            if !opts
                .max_count
                .is_some_and(|limit| stats.total_matches() >= limit)
            {
                match query {
                    SearchQuery::Pattern(matcher) => search_json_record_pattern(
                        path,
                        0,
                        &other,
                        matcher,
                        opts,
                        &mut stats,
                        &mut seen_schema_paths,
                        &mut seen_top_cols,
                        sink,
                    ),
                    SearchQuery::Where(preds) => search_json_record_where(
                        path,
                        0,
                        &other,
                        preds,
                        opts,
                        &mut stats,
                        &mut seen_top_cols,
                        sink,
                    ),
                }
                stats.rows_scanned = 1;
            }
        }
    }

    if opts.scope.values {
        stats.columns_scanned = seen_top_cols.len();
    }

    Ok(stats)
}

#[allow(clippy::too_many_arguments)]
fn search_json_record_pattern(
    path: &Path,
    row_idx: u64,
    record: &Value,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    seen_schema_paths: &mut HashSet<String>,
    seen_top_cols: &mut HashSet<String>,
    sink: &mut dyn FnMut(SearchEvent),
) {
    match record {
        Value::Object(map) => {
            for (top_col, child) in map {
                if let Some(limit) = opts.max_count
                    && stats.total_matches() >= limit
                {
                    break;
                }
                if !column_allowed(top_col, &opts.columns) {
                    continue;
                }
                if opts.scope.values {
                    seen_top_cols.insert(top_col.clone());
                }

                if opts.scope.schema && seen_schema_paths.insert(top_col.clone()) {
                    let spans = matcher.find_spans(top_col);
                    if !spans.is_empty() {
                        stats.schema_matches += 1;
                        sink(SearchEvent::Match {
                            path: path.to_path_buf(),
                            table: None,
                            kind: MatchKind::Schema {
                                column: top_col.clone(),
                                field_path: None,
                                data_type: json_type_label(child).to_owned(),
                                spans,
                            },
                        });
                    }
                }

                walk_json_pattern(
                    path,
                    row_idx,
                    top_col,
                    "",
                    child,
                    matcher,
                    opts,
                    stats,
                    seen_schema_paths,
                    sink,
                );
            }
        }
        other => {
            let top_col = "value";
            if column_allowed(top_col, &opts.columns) {
                if opts.scope.values {
                    seen_top_cols.insert(top_col.to_owned());
                }
                walk_json_pattern(
                    path,
                    row_idx,
                    top_col,
                    "",
                    other,
                    matcher,
                    opts,
                    stats,
                    seen_schema_paths,
                    sink,
                );
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn walk_json_pattern(
    path: &Path,
    row_idx: u64,
    top_col: &str,
    prefix: &str,
    val: &Value,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    seen_schema_paths: &mut HashSet<String>,
    sink: &mut dyn FnMut(SearchEvent),
) {
    if let Some(limit) = opts.max_count
        && stats.total_matches() >= limit
    {
        return;
    }

    match val {
        Value::String(s) => emit_json_scalar_match(
            path,
            row_idx,
            top_col,
            prefix,
            s,
            matcher,
            opts,
            stats,
            sink,
        ),
        Value::Number(n) if opts.all_types => {
            let s = n.to_string();
            emit_json_scalar_match(path, row_idx, top_col, prefix, &s, matcher, opts, stats, sink);
        }
        Value::Bool(b) if opts.all_types => {
            let s = if *b { "true" } else { "false" };
            emit_json_scalar_match(path, row_idx, top_col, prefix, s, matcher, opts, stats, sink);
        }
        Value::Object(map) => {
            for (k, child) in map {
                if let Some(limit) = opts.max_count
                    && stats.total_matches() >= limit
                {
                    break;
                }
                let child_path = join_field_path(prefix, k);
                if opts.scope.schema {
                    let full_display = format_full_column_path(top_col, Some(&child_path));
                    if seen_schema_paths.insert(full_display.clone()) {
                        let spans = matcher.find_spans(k);
                        if !spans.is_empty() {
                            let offset = full_display.len() - k.len();
                            let shifted = spans
                                .into_iter()
                                .map(|s| MatchSpan {
                                    start: s.start + offset,
                                    end: s.end + offset,
                                })
                                .collect();
                            stats.schema_matches += 1;
                            sink(SearchEvent::Match {
                                path: path.to_path_buf(),
                                table: None,
                                kind: MatchKind::Schema {
                                    column: top_col.to_owned(),
                                    field_path: Some(child_path.clone()),
                                    data_type: json_type_label(child).to_owned(),
                                    spans: shifted,
                                },
                            });
                        }
                    }
                }
                walk_json_pattern(
                    path,
                    row_idx,
                    top_col,
                    &child_path,
                    child,
                    matcher,
                    opts,
                    stats,
                    seen_schema_paths,
                    sink,
                );
            }
        }
        Value::Array(items) => {
            let elem_path = join_field_path(prefix, "[]");
            for item in items {
                if let Some(limit) = opts.max_count
                    && stats.total_matches() >= limit
                {
                    break;
                }
                walk_json_pattern(
                    path,
                    row_idx,
                    top_col,
                    &elem_path,
                    item,
                    matcher,
                    opts,
                    stats,
                    seen_schema_paths,
                    sink,
                );
            }
        }
        _ => {}
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_json_scalar_match(
    path: &Path,
    row_idx: u64,
    top_col: &str,
    prefix: &str,
    s: &str,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    sink: &mut dyn FnMut(SearchEvent),
) {
    if !opts.scope.values {
        return;
    }
    let spans = matcher.find_spans(s);
    if !spans.is_empty() {
        stats.value_matches += 1;
        sink(SearchEvent::Match {
            path: path.to_path_buf(),
            table: None,
            kind: MatchKind::Value {
                row: row_idx,
                column: top_col.to_owned(),
                field_path: (!prefix.is_empty()).then(|| prefix.to_owned()),
                value: s.to_owned(),
                spans,
            },
        });
    }
}

struct JsonWhereHit {
    column: String,
    field_path: Option<String>,
    value: String,
}

#[allow(clippy::too_many_arguments)]
fn search_json_record_where(
    path: &Path,
    row_idx: u64,
    record: &Value,
    preds: &[FieldPredicate],
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    seen_top_cols: &mut HashSet<String>,
    sink: &mut dyn FnMut(SearchEvent),
) {
    let mut hits: Vec<JsonWhereHit> = Vec::new();
    let mut pred_matched = vec![false; preds.len()];

    match record {
        Value::Object(map) => {
            for (top_col, child) in map {
                if !column_allowed(top_col, &opts.columns) {
                    continue;
                }
                seen_top_cols.insert(top_col.clone());
                walk_json_where(
                    top_col,
                    "",
                    child,
                    preds,
                    &mut pred_matched,
                    &mut hits,
                );
            }
        }
        other => {
            let top_col = "value";
            if column_allowed(top_col, &opts.columns) {
                seen_top_cols.insert(top_col.to_owned());
                walk_json_where(
                    top_col,
                    "",
                    other,
                    preds,
                    &mut pred_matched,
                    &mut hits,
                );
            }
        }
    }

    if pred_matched.iter().all(|&m| m) {
        for hit in hits {
            if let Some(limit) = opts.max_count
                && stats.total_matches() >= limit
            {
                break;
            }
            stats.value_matches += 1;
            let len = hit.value.len();
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                table: None,
                kind: MatchKind::Value {
                    row: row_idx,
                    column: hit.column,
                    field_path: hit.field_path,
                    value: hit.value,
                    spans: vec![MatchSpan { start: 0, end: len }],
                },
            });
        }
    }
}

fn walk_json_where(
    top_col: &str,
    prefix: &str,
    val: &Value,
    preds: &[FieldPredicate],
    pred_matched: &mut [bool],
    hits: &mut Vec<JsonWhereHit>,
) {
    match val {
        Value::Object(map) => {
            for (k, child) in map {
                let child_path = join_field_path(prefix, k);
                walk_json_where(top_col, &child_path, child, preds, pred_matched, hits);
            }
        }
        Value::Array(items) => {
            let elem_path = join_field_path(prefix, "[]");
            for item in items {
                walk_json_where(top_col, &elem_path, item, preds, pred_matched, hits);
            }
        }
        scalar => {
            let field_path = (!prefix.is_empty()).then(|| prefix.to_owned());
            let full_path = format_full_column_path(top_col, field_path.as_deref());
            let mut already_emitted = false;
            for (idx, pred) in preds.iter().enumerate() {
                if pred.matches_column(&full_path)
                    && let Some(matched_val) = pred.matches_json_scalar(scalar)
                {
                    pred_matched[idx] = true;
                    if !already_emitted {
                        already_emitted = true;
                        hits.push(JsonWhereHit {
                            column: top_col.to_owned(),
                            field_path: field_path.clone(),
                            value: matched_val,
                        });
                    }
                }
            }
        }
    }
}
