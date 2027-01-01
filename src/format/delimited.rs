//! Streaming CSV/TSV (plain, `.gz`, and `.zst`) search adapter.

use std::collections::HashSet;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::DripError;
use crate::format::{FileSearchOptions, open_maybe_compressed_bufread};
use crate::matcher::{FieldPredicate, SearchQuery};
use crate::model::{FileStats, MatchKind, MatchSpan, SearchEvent};

/// Search a CSV or TSV file (plain, `.gz`, or `.zst`) sequentially using buffered streaming.
pub(crate) fn search_delimited_cancellable(
    path: &Path,
    delimiter: u8,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let reader = open_maybe_compressed_bufread(path)?;
    search_delimited_reader(path, reader, delimiter, query, opts, cancel, sink)
}

/// Search any delimited `Read` stream using `path` for emitted coordinates.
pub(crate) fn search_delimited_reader<R: Read>(
    path: &Path,
    reader: R,
    delimiter: u8,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let col_filter = opts.effective_column_filter()?;
    if !opts.effective_table_filter()?.allows_unnamed() {
        return Ok(FileStats::default());
    }
    let mut csv_reader = csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .has_headers(true)
        .flexible(true)
        .buffer_capacity(64 * 1024)
        .from_reader(reader);

    let byte_headers = csv_reader.byte_headers()?;
    if byte_headers.is_empty() {
        return Ok(FileStats::default());
    }

    let headers: Vec<String> = byte_headers
        .iter()
        .enumerate()
        .map(|(idx, raw)| {
            let decoded = String::from_utf8_lossy(raw);
            if idx == 0 {
                decoded.trim_start_matches('\u{FEFF}').to_owned()
            } else {
                decoded.into_owned()
            }
        })
        .collect();

    let mut stats = FileStats::default();

    if let SearchQuery::Pattern(matcher) = query
        && opts.scope.schema
    {
        for col in &headers {
            if let Some(limit) = opts.max_count
                && stats.total_matches() >= limit
            {
                break;
            }
            if !col_filter.matches_flat(col) {
                continue;
            }
            let spans = matcher.find_spans(col);
            if !spans.is_empty() {
                stats.schema_matches += 1;
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
                    archive_path: Vec::new(),
                    table: None,
                    kind: MatchKind::Schema {
                        column: col.clone(),
                        field_path: None,
                        data_type: "Utf8".to_owned(),
                        spans,
                    },
                });
            }
        }
    }

    if !opts.scope.values
        || cancel.load(Ordering::Relaxed)
        || opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
    {
        return Ok(stats);
    }

    let selected_indices: Vec<usize>;
    let where_col_indices: Vec<Vec<usize>>;

    match query {
        SearchQuery::Pattern(_) => {
            selected_indices = headers
                .iter()
                .enumerate()
                .filter_map(|(idx, col)| col_filter.matches_flat(col).then_some(idx))
                .collect();
            where_col_indices = Vec::new();
            stats.columns_scanned = selected_indices.len();
            if selected_indices.is_empty() && !col_filter.is_empty() {
                return Ok(stats);
            }
        }
        SearchQuery::Where(preds) => {
            if preds.is_empty() {
                return Ok(stats);
            }
            selected_indices = Vec::new();
            let mut per_pred = Vec::with_capacity(preds.len());
            let mut unique_cols = HashSet::new();
            for pred in preds {
                let mut cols = Vec::new();
                for (idx, header) in headers.iter().enumerate() {
                    if col_filter.matches_flat(header) && pred.matches_column(header) {
                        cols.push(idx);
                        unique_cols.insert(idx);
                    }
                }
                if cols.is_empty() {
                    // Header lacks any column matching this predicate: skip row scan.
                    return Ok(stats);
                }
                per_pred.push(cols);
            }
            stats.columns_scanned = unique_cols.len();
            where_col_indices = per_pred;
        }
    }

    let mut record = csv::ByteRecord::new();
    let mut row_idx = 0u64;

    while csv_reader.read_byte_record(&mut record)? {
        if (row_idx & 1023) == 0 && cancel.load(Ordering::Relaxed) {
            break;
        }
        if let Some(limit) = opts.max_count
            && stats.total_matches() >= limit
        {
            break;
        }

        match query {
            SearchQuery::Pattern(matcher) => {
                for &col_idx in &selected_indices {
                    if let Some(limit) = opts.max_count
                        && stats.total_matches() >= limit
                    {
                        break;
                    }
                    let Some(raw) = record.get(col_idx) else {
                        continue;
                    };
                    let val = String::from_utf8_lossy(raw);
                    let spans = matcher.find_spans(&val);
                    if !spans.is_empty() {
                        stats.value_matches += 1;
                        sink(SearchEvent::Match {
                            path: path.to_path_buf(),
                            archive_path: Vec::new(),
                            table: None,
                            kind: MatchKind::Value {
                                row: row_idx,
                                column: headers[col_idx].clone(),
                                field_path: None,
                                value: val.into_owned(),
                                spans,
                            },
                        });
                    }
                }

                // Flexible/ragged rows with more fields than header columns (only when no -c filter).
                if col_filter.is_empty() && record.len() > headers.len() {
                    for extra_idx in headers.len()..record.len() {
                        if let Some(limit) = opts.max_count
                            && stats.total_matches() >= limit
                        {
                            break;
                        }
                        let raw = &record[extra_idx];
                        let val = String::from_utf8_lossy(raw);
                        let spans = matcher.find_spans(&val);
                        if !spans.is_empty() {
                            stats.value_matches += 1;
                            sink(SearchEvent::Match {
                                path: path.to_path_buf(),
                                archive_path: Vec::new(),
                                table: None,
                                kind: MatchKind::Value {
                                    row: row_idx,
                                    column: format!("column_{extra_idx}"),
                                    field_path: None,
                                    value: val.into_owned(),
                                    spans,
                                },
                            });
                        }
                    }
                }
            }
            SearchQuery::Where(preds) => {
                stats.value_matches += eval_where_row(
                    path,
                    row_idx,
                    &headers,
                    &record,
                    preds,
                    &where_col_indices,
                    opts.max_count
                        .map(|l| l.saturating_sub(stats.total_matches())),
                    sink,
                );
            }
        }

        row_idx += 1;
        stats.rows_scanned = row_idx;
    }

    Ok(stats)
}

#[allow(clippy::too_many_arguments)]
fn eval_where_row(
    path: &Path,
    row_idx: u64,
    headers: &[String],
    record: &csv::ByteRecord,
    preds: &[FieldPredicate],
    where_col_indices: &[Vec<usize>],
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    if remaining == Some(0) {
        return 0;
    }

    if preds.len() == 1 {
        let pred = &preds[0];
        let mut emitted = 0u64;
        for &col_idx in &where_col_indices[0] {
            if let Some(limit) = remaining
                && emitted >= limit
            {
                break;
            }
            let Some(raw) = record.get(col_idx) else {
                continue;
            };
            let val = String::from_utf8_lossy(raw);
            if pred.matches_text_cell(&val) {
                emitted += 1;
                let value = val.into_owned();
                let len = value.len();
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
                    archive_path: Vec::new(),
                    table: None,
                    kind: MatchKind::Value {
                        row: row_idx,
                        column: headers[col_idx].clone(),
                        field_path: None,
                        value,
                        spans: vec![MatchSpan { start: 0, end: len }],
                    },
                });
            }
        }
        return emitted;
    }

    // Multiple --where clauses: every predicate must match at least one cell on this row.
    let mut row_hits: Vec<(usize, String)> = Vec::new();
    for (pred, cols) in preds.iter().zip(where_col_indices.iter()) {
        let mut pred_hit = false;
        for &col_idx in cols {
            let Some(raw) = record.get(col_idx) else {
                continue;
            };
            let val = String::from_utf8_lossy(raw);
            if pred.matches_text_cell(&val) {
                pred_hit = true;
                row_hits.push((col_idx, val.into_owned()));
            }
        }
        if !pred_hit {
            return 0;
        }
    }

    let mut emitted = 0u64;
    for (col_idx, value) in row_hits {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        emitted += 1;
        let len = value.len();
        sink(SearchEvent::Match {
            path: path.to_path_buf(),
            archive_path: Vec::new(),
            table: None,
            kind: MatchKind::Value {
                row: row_idx,
                column: headers[col_idx].clone(),
                field_path: None,
                value,
                spans: vec![MatchSpan { start: 0, end: len }],
            },
        });
    }
    emitted
}

/// Preview the first rows of a CSV or TSV file (plain, `.gz`, or `.zst`).
pub(crate) fn head_delimited_cancellable(
    path: &Path,
    delimiter: u8,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    if !opts.table_filter.allows_unnamed() || cancel.load(Ordering::Relaxed) {
        return Ok(Vec::new());
    }
    let reader = open_maybe_compressed_bufread(path)?;
    head_delimited_reader(reader, delimiter, opts, cancel)
}

/// Preview the first rows of any delimited `Read` stream.
pub(crate) fn head_delimited_reader<R: Read>(
    reader: R,
    delimiter: u8,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    if !opts.table_filter.allows_unnamed() || cancel.load(Ordering::Relaxed) {
        return Ok(Vec::new());
    }

    let mut csv_reader = csv::ReaderBuilder::new()
        .delimiter(delimiter)
        .has_headers(true)
        .flexible(true)
        .buffer_capacity(64 * 1024)
        .from_reader(reader);

    let byte_headers = csv_reader.byte_headers()?;
    if byte_headers.is_empty() {
        return Ok(Vec::new());
    }

    let headers: Vec<String> = byte_headers
        .iter()
        .enumerate()
        .map(|(idx, raw)| {
            let decoded = String::from_utf8_lossy(raw);
            if idx == 0 {
                decoded.trim_start_matches('\u{FEFF}').to_owned()
            } else {
                decoded.into_owned()
            }
        })
        .collect();
    let header_refs: Vec<&str> = headers.iter().map(String::as_str).collect();
    let (selected, columns_truncated) =
        crate::head::select_head_columns(&header_refs, None, &opts.col_filter, opts.max_columns);
    if selected.is_empty() && columns_truncated.is_none() {
        return Ok(Vec::new());
    }

    let columns: Vec<String> = selected.iter().map(|&i| headers[i].clone()).collect();
    let mut rows = Vec::with_capacity(opts.rows.min(64));
    let mut has_more_rows = false;
    let mut record = csv::ByteRecord::new();

    while csv_reader.read_byte_record(&mut record)? {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        if rows.len() >= opts.rows {
            has_more_rows = true;
            break;
        }
        let row = selected
            .iter()
            .map(|&col_idx| {
                record
                    .get(col_idx)
                    .map(|raw| String::from_utf8_lossy(raw).into_owned())
            })
            .collect();
        rows.push(row);
    }

    Ok(vec![crate::head::HeadTable {
        name: None,
        object_type: None,
        total_rows: None,
        columns,
        columns_truncated,
        rows,
        has_more_rows,
    }])
}
