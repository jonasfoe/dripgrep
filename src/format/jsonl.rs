//! Streaming JSONL / NDJSON and JSON (plain, `.gz`, and `.zst`) search adapter.

use std::collections::HashSet;
use std::io::{self, BufRead, Cursor, Read};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::Value;

use crate::error::DripError;
use crate::format::{FileSearchOptions, open_maybe_compressed_bufread};
use crate::matcher::{ColumnFilter, FieldPredicate, Matcher, SearchQuery};
use crate::model::{FileStats, MatchKind, MatchSpan, SearchEvent};
use crate::text::{format_full_column_path, join_field_path};

const UTF8_BOM: &[u8; 3] = b"\xEF\xBB\xBF";
const SCHEMA_ONLY_SAMPLE_LINES: u64 = 1000;

fn strip_utf8_bom(bytes: &[u8]) -> &[u8] {
    bytes.strip_prefix(UTF8_BOM).unwrap_or(bytes)
}

fn skip_optional_utf8_bom<R: Read>(mut reader: R) -> io::Result<impl Read> {
    let mut prefix = [0u8; 3];
    let mut read = 0usize;
    while read < prefix.len() {
        match reader.read(&mut prefix[read..]) {
            Ok(0) => break,
            Ok(n) => read += n,
            Err(err) if err.kind() == io::ErrorKind::Interrupted => continue,
            Err(err) => return Err(err),
        }
    }
    let replay = if read == 3 && &prefix == UTF8_BOM {
        Vec::new()
    } else {
        prefix[..read].to_vec()
    };
    Ok(Cursor::new(replay).chain(reader))
}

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

/// Search a JSONL / NDJSON file (plain, `.gz`, or `.zst`) sequentially line by line.
pub(crate) fn search_jsonl_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let reader = open_maybe_compressed_bufread(path)?;
    search_jsonl_reader(path, reader, query, opts, cancel, sink)
}

/// Search any buffered JSONL / NDJSON reader using `path` for emitted coordinates.
pub(crate) fn search_jsonl_reader<R: BufRead>(
    path: &Path,
    mut reader: R,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let mut stats = FileStats::default();
    if !opts.effective_table_filter()?.allows_unnamed() {
        return Ok(stats);
    }
    let col_filter = opts.effective_column_filter()?;
    let max_depth = opts.effective_max_field_depth();
    let mut depth_truncated = false;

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

    let mut line_buf = Vec::with_capacity(4096);
    let mut row_idx = 0u64;
    let mut is_first_line = true;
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
        let slice = if is_first_line {
            is_first_line = false;
            strip_utf8_bom(&line_buf)
        } else {
            &line_buf
        };
        let trimmed = trim_ascii_whitespace(slice);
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
                    &col_filter,
                    max_depth,
                    &mut depth_truncated,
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
                    &col_filter,
                    max_depth,
                    &mut depth_truncated,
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

    if depth_truncated && opts.warn_on_depth_truncation() {
        sink(FileSearchOptions::depth_truncation_warning(path));
    }

    Ok(stats)
}

/// Search a standalone `.json` / `.json.gz` / `.json.zst` file (array of objects -> rows, or single object -> row 0).
pub(crate) fn search_json_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    if cancel.load(Ordering::Relaxed) {
        return Ok(FileStats::default());
    }
    let reader = open_maybe_compressed_bufread(path)?;
    search_json_reader(path, reader, query, opts, cancel, sink)
}

/// Search any buffered JSON reader using `path` for emitted coordinates.
pub(crate) fn search_json_reader<R: BufRead>(
    path: &Path,
    reader: R,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let mut stats = FileStats::default();
    if !opts.effective_table_filter()?.allows_unnamed() {
        return Ok(stats);
    }
    let col_filter = opts.effective_column_filter()?;
    let max_depth = opts.effective_max_field_depth();
    let mut depth_truncated = false;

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

    let reader = skip_optional_utf8_bom(reader)?;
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
                        &col_filter,
                        max_depth,
                        &mut depth_truncated,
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
                        &col_filter,
                        max_depth,
                        &mut depth_truncated,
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
                        &col_filter,
                        max_depth,
                        &mut depth_truncated,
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
                        &col_filter,
                        max_depth,
                        &mut depth_truncated,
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

    if depth_truncated && opts.warn_on_depth_truncation() {
        sink(FileSearchOptions::depth_truncation_warning(path));
    }

    Ok(stats)
}

fn json_top_allowed(val: &Value, top_col: &str, col_filter: &ColumnFilter) -> Option<bool> {
    let is_container = matches!(val, Value::Object(_) | Value::Array(_));
    if is_container {
        if !col_filter.may_match_container(top_col) {
            return None;
        }
    } else if !col_filter.matches_flat(top_col) {
        return None;
    }
    Some(col_filter.matches_path(top_col))
}

#[allow(clippy::too_many_arguments)]
fn search_json_record_pattern(
    path: &Path,
    row_idx: u64,
    record: &Value,
    matcher: &Matcher,
    col_filter: &ColumnFilter,
    max_depth: usize,
    depth_truncated: &mut bool,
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
                let Some(top_allowed) = json_top_allowed(child, top_col, col_filter) else {
                    continue;
                };
                if opts.scope.values {
                    seen_top_cols.insert(top_col.clone());
                }

                if top_allowed && opts.scope.schema && seen_schema_paths.insert(top_col.clone()) {
                    let spans = matcher.find_spans(top_col);
                    if !spans.is_empty() {
                        stats.schema_matches += 1;
                        sink(SearchEvent::Match {
                            path: path.to_path_buf(),
                            archive_path: Vec::new(),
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
                    col_filter,
                    top_allowed,
                    0,
                    max_depth,
                    depth_truncated,
                    opts,
                    stats,
                    seen_schema_paths,
                    sink,
                );
            }
        }
        other => {
            let top_col = "value";
            if let Some(top_allowed) = json_top_allowed(other, top_col, col_filter) {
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
                    col_filter,
                    top_allowed,
                    0,
                    max_depth,
                    depth_truncated,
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
    col_filter: &ColumnFilter,
    inherited: bool,
    depth: usize,
    max_depth: usize,
    depth_truncated: &mut bool,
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
        Value::String(s) => {
            if inherited {
                emit_json_scalar_match(
                    path, row_idx, top_col, prefix, s, matcher, opts, stats, sink,
                );
            }
        }
        Value::Number(n) if opts.all_types => {
            if inherited {
                let s = n.to_string();
                emit_json_scalar_match(
                    path, row_idx, top_col, prefix, &s, matcher, opts, stats, sink,
                );
            }
        }
        Value::Bool(b) if opts.all_types => {
            if inherited {
                let s = if *b { "true" } else { "false" };
                emit_json_scalar_match(
                    path, row_idx, top_col, prefix, s, matcher, opts, stats, sink,
                );
            }
        }
        Value::Object(map) => {
            if map.is_empty() {
                return;
            }
            if depth >= max_depth {
                *depth_truncated = true;
                return;
            }
            for (k, child) in map {
                if let Some(limit) = opts.max_count
                    && stats.total_matches() >= limit
                {
                    break;
                }
                let child_path = join_field_path(prefix, k);
                let full_display = format_full_column_path(top_col, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full_display);
                if child_allowed
                    && opts.scope.schema
                    && seen_schema_paths.insert(full_display.clone())
                {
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
                            archive_path: Vec::new(),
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
                if child_allowed || matches!(child, Value::Object(_) | Value::Array(_)) {
                    walk_json_pattern(
                        path,
                        row_idx,
                        top_col,
                        &child_path,
                        child,
                        matcher,
                        col_filter,
                        child_allowed,
                        depth + 1,
                        max_depth,
                        depth_truncated,
                        opts,
                        stats,
                        seen_schema_paths,
                        sink,
                    );
                }
            }
        }
        Value::Array(items) => {
            if items.is_empty() {
                return;
            }
            if depth >= max_depth {
                *depth_truncated = true;
                return;
            }
            let elem_path = join_field_path(prefix, "[]");
            let full_display = format_full_column_path(top_col, Some(&elem_path));
            let elem_allowed = inherited || col_filter.matches_path(&full_display);
            for item in items {
                if let Some(limit) = opts.max_count
                    && stats.total_matches() >= limit
                {
                    break;
                }
                if elem_allowed || matches!(item, Value::Object(_) | Value::Array(_)) {
                    walk_json_pattern(
                        path,
                        row_idx,
                        top_col,
                        &elem_path,
                        item,
                        matcher,
                        col_filter,
                        elem_allowed,
                        depth + 1,
                        max_depth,
                        depth_truncated,
                        opts,
                        stats,
                        seen_schema_paths,
                        sink,
                    );
                }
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
            archive_path: Vec::new(),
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
    col_filter: &ColumnFilter,
    max_depth: usize,
    depth_truncated: &mut bool,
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
                let Some(top_allowed) = json_top_allowed(child, top_col, col_filter) else {
                    continue;
                };
                seen_top_cols.insert(top_col.clone());
                walk_json_where(
                    top_col,
                    "",
                    child,
                    preds,
                    col_filter,
                    top_allowed,
                    0,
                    max_depth,
                    depth_truncated,
                    &mut pred_matched,
                    &mut hits,
                );
            }
        }
        other => {
            let top_col = "value";
            if let Some(top_allowed) = json_top_allowed(other, top_col, col_filter) {
                seen_top_cols.insert(top_col.to_owned());
                walk_json_where(
                    top_col,
                    "",
                    other,
                    preds,
                    col_filter,
                    top_allowed,
                    0,
                    max_depth,
                    depth_truncated,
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
                archive_path: Vec::new(),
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

#[allow(clippy::too_many_arguments)]
fn walk_json_where(
    top_col: &str,
    prefix: &str,
    val: &Value,
    preds: &[FieldPredicate],
    col_filter: &ColumnFilter,
    inherited: bool,
    depth: usize,
    max_depth: usize,
    depth_truncated: &mut bool,
    pred_matched: &mut [bool],
    hits: &mut Vec<JsonWhereHit>,
) {
    match val {
        Value::Object(map) => {
            if map.is_empty() {
                return;
            }
            if depth >= max_depth {
                *depth_truncated = true;
                return;
            }
            for (k, child) in map {
                let child_path = join_field_path(prefix, k);
                let full_display = format_full_column_path(top_col, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full_display);
                if child_allowed || matches!(child, Value::Object(_) | Value::Array(_)) {
                    walk_json_where(
                        top_col,
                        &child_path,
                        child,
                        preds,
                        col_filter,
                        child_allowed,
                        depth + 1,
                        max_depth,
                        depth_truncated,
                        pred_matched,
                        hits,
                    );
                }
            }
        }
        Value::Array(items) => {
            if items.is_empty() {
                return;
            }
            if depth >= max_depth {
                *depth_truncated = true;
                return;
            }
            let elem_path = join_field_path(prefix, "[]");
            let full_display = format_full_column_path(top_col, Some(&elem_path));
            let elem_allowed = inherited || col_filter.matches_path(&full_display);
            for item in items {
                if elem_allowed || matches!(item, Value::Object(_) | Value::Array(_)) {
                    walk_json_where(
                        top_col,
                        &elem_path,
                        item,
                        preds,
                        col_filter,
                        elem_allowed,
                        depth + 1,
                        max_depth,
                        depth_truncated,
                        pred_matched,
                        hits,
                    );
                }
            }
        }
        scalar => {
            if !inherited {
                return;
            }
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

fn format_json_head_cell(val: &Value) -> Option<String> {
    match val {
        Value::Null => None,
        Value::String(s) => Some(s.clone()),
        Value::Bool(b) => Some(b.to_string()),
        Value::Number(n) => Some(n.to_string()),
        Value::Array(_) | Value::Object(_) => Some(val.to_string()),
    }
}

fn build_json_head_table(
    records: &[Value],
    total_rows: Option<u64>,
    has_more_rows: bool,
    opts: &crate::head::HeadFileOptions,
) -> Vec<crate::head::HeadTable> {
    if records.is_empty() {
        return Vec::new();
    }

    let mut all_cols: Vec<String> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut nested_flags: Vec<bool> = Vec::new();

    for rec in records {
        match rec {
            Value::Object(map) => {
                for (k, v) in map {
                    let is_nested = matches!(v, Value::Object(_) | Value::Array(_));
                    if seen.insert(k.clone()) {
                        all_cols.push(k.clone());
                        nested_flags.push(is_nested);
                    } else if is_nested && let Some(idx) = all_cols.iter().position(|c| c == k) {
                        nested_flags[idx] = true;
                    }
                }
            }
            _ => {
                if seen.insert("value".to_owned()) {
                    all_cols.push("value".to_owned());
                    nested_flags.push(matches!(rec, Value::Array(_)));
                }
            }
        }
    }

    let col_refs: Vec<&str> = all_cols.iter().map(String::as_str).collect();
    let (selected, columns_truncated) = crate::head::select_head_columns(
        &col_refs,
        Some(&nested_flags),
        &opts.col_filter,
        opts.max_columns,
    );
    if selected.is_empty() && columns_truncated.is_none() {
        return Vec::new();
    }

    let columns: Vec<String> = selected.iter().map(|&i| all_cols[i].clone()).collect();
    let rows = if opts.rows == 0 {
        Vec::new()
    } else {
        records
            .iter()
            .take(opts.rows)
            .map(|rec| {
                selected
                    .iter()
                    .map(|&col_idx| {
                        let col_name = &all_cols[col_idx];
                        match rec {
                            Value::Object(map) => map.get(col_name).and_then(format_json_head_cell),
                            other if col_name == "value" => format_json_head_cell(other),
                            _ => None,
                        }
                    })
                    .collect()
            })
            .collect()
    };

    vec![crate::head::HeadTable {
        name: None,
        object_type: None,
        total_rows,
        columns,
        columns_truncated,
        rows,
        has_more_rows,
    }]
}

/// Preview the first rows of a JSONL / NDJSON file (plain, `.gz`, or `.zst`).
pub(crate) fn head_jsonl_cancellable(
    path: &Path,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    if !opts.table_filter.allows_unnamed() || cancel.load(Ordering::Relaxed) {
        return Ok(Vec::new());
    }
    let reader = open_maybe_compressed_bufread(path)?;
    head_jsonl_reader(reader, opts, cancel)
}

/// Preview the first rows of any buffered JSONL / NDJSON reader.
pub(crate) fn head_jsonl_reader<R: BufRead>(
    mut reader: R,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    if !opts.table_filter.allows_unnamed() || cancel.load(Ordering::Relaxed) {
        return Ok(Vec::new());
    }

    let sample_target = opts.rows.max(1);
    let mut records = Vec::with_capacity(sample_target.min(64));
    let mut has_more_rows = false;
    let mut line_buf = Vec::with_capacity(4096);
    let mut is_first_line = true;

    loop {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        line_buf.clear();
        let bytes_read = reader.read_until(b'\n', &mut line_buf)?;
        if bytes_read == 0 {
            break;
        }
        let slice = if is_first_line {
            is_first_line = false;
            strip_utf8_bom(&line_buf)
        } else {
            &line_buf
        };
        let trimmed = trim_ascii_whitespace(slice);
        if trimmed.is_empty() {
            continue;
        }
        if records.len() >= sample_target {
            has_more_rows = true;
            break;
        }
        let record: Value = serde_json::from_slice(trimmed)?;
        records.push(record);
    }

    Ok(build_json_head_table(
        &records,
        None,
        has_more_rows || records.len() > opts.rows,
        opts,
    ))
}

/// Preview the first rows of a standalone `.json` / `.json.gz` / `.json.zst` file.
pub(crate) fn head_json_cancellable(
    path: &Path,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    if !opts.table_filter.allows_unnamed() || cancel.load(Ordering::Relaxed) {
        return Ok(Vec::new());
    }
    let reader = open_maybe_compressed_bufread(path)?;
    head_json_reader(reader, opts, cancel)
}

/// Preview the first rows of any buffered JSON reader.
pub(crate) fn head_json_reader<R: BufRead>(
    reader: R,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    if !opts.table_filter.allows_unnamed() || cancel.load(Ordering::Relaxed) {
        return Ok(Vec::new());
    }

    let reader = skip_optional_utf8_bom(reader)?;
    let root: Value = serde_json::from_reader(reader)?;
    let (records, total_rows, has_more_rows) = match root {
        Value::Array(items) => {
            let total = items.len() as u64;
            let sample_target = opts.rows.max(1).min(items.len());
            let has_more = total > opts.rows as u64;
            (
                items.into_iter().take(sample_target).collect(),
                Some(total),
                has_more,
            )
        }
        single => {
            let has_more = opts.rows == 0;
            (vec![single], Some(1), has_more)
        }
    };

    Ok(build_json_head_table(
        &records,
        total_rows,
        has_more_rows,
        opts,
    ))
}
