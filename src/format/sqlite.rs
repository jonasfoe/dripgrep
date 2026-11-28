//! Read-only SQLite database search adapter (`.sqlite`, `.sqlite3`, and magic-sniffed `.db`).

use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rusqlite::types::ValueRef;
use rusqlite::{Connection, OpenFlags};

use crate::error::DripError;
use crate::format::FileSearchOptions;
use crate::matcher::{FieldPredicate, Matcher, SearchQuery};
use crate::model::{FileStats, MatchKind, MatchSpan, SearchEvent};
use crate::text::column_allowed;

struct SqliteCol {
    name: String,
    data_type: String,
}

fn quote_sqlite_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn matches_sqlite_value(pred: &FieldPredicate, val: ValueRef<'_>) -> Option<String> {
    match val {
        ValueRef::Text(bytes) => {
            let s = String::from_utf8_lossy(bytes);
            pred.matches_text_cell(&s).then(|| s.into_owned())
        }
        ValueRef::Integer(v) => {
            let matched = pred.value_i64() == Some(v)
                || (v >= 0 && pred.value_u64() == Some(v as u64))
                || pred.value_f64().is_some_and(|f| f == v as f64)
                || pred
                    .value_bool()
                    .is_some_and(|b| (v == 1 && b) || (v == 0 && !b));
            matched.then(|| v.to_string())
        }
        ValueRef::Real(f) => {
            (f.is_finite() && pred.value_f64().is_some_and(|t| t == f)).then(|| f.to_string())
        }
        ValueRef::Null | ValueRef::Blob(_) => None,
    }
}

/// Search all user tables in a SQLite database read-only, emitting `table: Some(...)` coordinates.
pub(crate) fn search_sqlite_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let conn = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    conn.busy_timeout(Duration::from_millis(500))?;
    let _ = conn.execute_batch("PRAGMA query_only = ON;");

    let tables: Vec<String> = {
        let mut stmt = conn.prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    let mut stats = FileStats::default();

    for table_name in tables {
        if cancel.load(Ordering::Relaxed)
            || opts
                .max_count
                .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }

        let quoted_table = quote_sqlite_ident(&table_name);
        let cols: Vec<SqliteCol> = {
            let pragma_sql = format!("PRAGMA table_info({quoted_table})");
            let mut stmt = conn.prepare(&pragma_sql)?;
            let rows = stmt.query_map([], |row| {
                let name = row.get::<_, String>(1)?;
                let raw_type = row.get::<_, String>(2)?;
                let data_type = if raw_type.trim().is_empty() {
                    "Any".to_owned()
                } else {
                    raw_type
                };
                Ok(SqliteCol { name, data_type })
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        match query {
            SearchQuery::Pattern(matcher) => {
                search_sqlite_table_pattern(
                    path,
                    &conn,
                    &table_name,
                    &quoted_table,
                    &cols,
                    matcher,
                    opts,
                    &mut stats,
                    cancel,
                    sink,
                )?;
            }
            SearchQuery::Where(preds) => {
                if !opts.scope.values || preds.is_empty() {
                    continue;
                }
                search_sqlite_table_where(
                    path,
                    &conn,
                    &table_name,
                    &quoted_table,
                    &cols,
                    preds,
                    opts,
                    &mut stats,
                    cancel,
                    sink,
                )?;
            }
        }
    }

    Ok(stats)
}

#[allow(clippy::too_many_arguments)]
fn search_sqlite_table_pattern(
    path: &Path,
    conn: &Connection,
    table_name: &str,
    quoted_table: &str,
    cols: &[SqliteCol],
    matcher: &Matcher,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    if opts.scope.metadata
        && opts.columns.is_empty()
        && !opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
    {
        let spans = matcher.find_spans(table_name);
        if !spans.is_empty() {
            stats.metadata_matches += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                table: Some(table_name.to_owned()),
                kind: MatchKind::Metadata {
                    key: "table".to_owned(),
                    value: table_name.to_owned(),
                    key_spans: Vec::new(),
                    spans,
                },
            });
        }
    }

    if opts.scope.schema {
        for col in cols {
            if let Some(limit) = opts.max_count
                && stats.total_matches() >= limit
            {
                break;
            }
            if !column_allowed(&col.name, &opts.columns) {
                continue;
            }
            let spans = matcher.find_spans(&col.name);
            if !spans.is_empty() {
                stats.schema_matches += 1;
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
                    table: Some(table_name.to_owned()),
                    kind: MatchKind::Schema {
                        column: col.name.clone(),
                        field_path: None,
                        data_type: col.data_type.clone(),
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
        return Ok(());
    }

    let selected: Vec<&SqliteCol> = cols
        .iter()
        .filter(|c| column_allowed(&c.name, &opts.columns))
        .collect();
    if selected.is_empty() {
        return Ok(());
    }
    stats.columns_scanned += selected.len();

    let select_list = selected
        .iter()
        .map(|c| quote_sqlite_ident(&c.name))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {select_list} FROM {quoted_table} NOT INDEXED");
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;

    let mut row_idx = 0u64;
    while let Some(row) = rows.next()? {
        if (row_idx & 1023) == 0 && cancel.load(Ordering::Relaxed) {
            break;
        }
        if let Some(limit) = opts.max_count
            && stats.total_matches() >= limit
        {
            break;
        }

        for (pos, col) in selected.iter().enumerate() {
            if let Some(limit) = opts.max_count
                && stats.total_matches() >= limit
            {
                break;
            }
            let ValueRef::Text(bytes) = row.get_ref(pos)? else {
                continue;
            };
            let val = String::from_utf8_lossy(bytes);
            let spans = matcher.find_spans(&val);
            if !spans.is_empty() {
                stats.value_matches += 1;
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
                    table: Some(table_name.to_owned()),
                    kind: MatchKind::Value {
                        row: row_idx,
                        column: col.name.clone(),
                        field_path: None,
                        value: val.into_owned(),
                        spans,
                    },
                });
            }
        }

        row_idx += 1;
        stats.rows_scanned += 1;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn search_sqlite_table_where(
    path: &Path,
    conn: &Connection,
    table_name: &str,
    quoted_table: &str,
    cols: &[SqliteCol],
    preds: &[FieldPredicate],
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    let mut per_pred_cols: Vec<Vec<usize>> = Vec::with_capacity(preds.len());
    let mut unique_indices = BTreeSet::new();

    for pred in preds {
        let mut matched_cols = Vec::new();
        for (idx, col) in cols.iter().enumerate() {
            if column_allowed(&col.name, &opts.columns) && pred.matches_column(&col.name) {
                matched_cols.push(idx);
                unique_indices.insert(idx);
            }
        }
        if matched_cols.is_empty() {
            // Table lacks any column matching this predicate: prune without scanning rows.
            return Ok(());
        }
        per_pred_cols.push(matched_cols);
    }

    let ordered_indices: Vec<usize> = unique_indices.into_iter().collect();
    let idx_to_pos: HashMap<usize, usize> = ordered_indices
        .iter()
        .enumerate()
        .map(|(pos, &col_idx)| (col_idx, pos))
        .collect();
    stats.columns_scanned += ordered_indices.len();

    let select_list = ordered_indices
        .iter()
        .map(|&idx| quote_sqlite_ident(&cols[idx].name))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {select_list} FROM {quoted_table} NOT INDEXED");
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query([])?;

    let mut row_idx = 0u64;
    while let Some(row) = rows.next()? {
        if (row_idx & 1023) == 0 && cancel.load(Ordering::Relaxed) {
            break;
        }
        if let Some(limit) = opts.max_count
            && stats.total_matches() >= limit
        {
            break;
        }

        if preds.len() == 1 {
            let pred = &preds[0];
            for &col_idx in &per_pred_cols[0] {
                if let Some(limit) = opts.max_count
                    && stats.total_matches() >= limit
                {
                    break;
                }
                let pos = idx_to_pos[&col_idx];
                if let Some(val) = matches_sqlite_value(pred, row.get_ref(pos)?) {
                    stats.value_matches += 1;
                    let len = val.len();
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
                        table: Some(table_name.to_owned()),
                        kind: MatchKind::Value {
                            row: row_idx,
                            column: cols[col_idx].name.clone(),
                            field_path: None,
                            value: val,
                            spans: vec![MatchSpan { start: 0, end: len }],
                        },
                    });
                }
            }
        } else {
            let mut row_hits: Vec<(usize, String)> = Vec::new();
            let mut all_matched = true;
            for (pred, pred_cols) in preds.iter().zip(per_pred_cols.iter()) {
                let mut this_pred_hit = false;
                for &col_idx in pred_cols {
                    let pos = idx_to_pos[&col_idx];
                    if let Some(val) = matches_sqlite_value(pred, row.get_ref(pos)?) {
                        this_pred_hit = true;
                        row_hits.push((col_idx, val));
                    }
                }
                if !this_pred_hit {
                    all_matched = false;
                    break;
                }
            }

            if all_matched {
                for (col_idx, val) in row_hits {
                    if let Some(limit) = opts.max_count
                        && stats.total_matches() >= limit
                    {
                        break;
                    }
                    stats.value_matches += 1;
                    let len = val.len();
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
                        table: Some(table_name.to_owned()),
                        kind: MatchKind::Value {
                            row: row_idx,
                            column: cols[col_idx].name.clone(),
                            field_path: None,
                            value: val,
                            spans: vec![MatchSpan { start: 0, end: len }],
                        },
                    });
                }
            }
        }

        row_idx += 1;
        stats.rows_scanned += 1;
    }

    Ok(())
}
