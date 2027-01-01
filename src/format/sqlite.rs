//! Read-only SQLite database search adapter (`.sqlite`, `.sqlite3`, and magic-sniffed `.db`).

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use rusqlite::types::ValueRef;
use rusqlite::{Connection, ErrorCode, OpenFlags};

use crate::error::DripError;
use crate::format::FileSearchOptions;
use crate::matcher::{ColumnFilter, FieldPredicate, Matcher, SearchQuery};
use crate::model::{FileStats, MatchKind, MatchSpan, SearchEvent};

struct SqliteCol {
    name: String,
    data_type: String,
}

fn quote_sqlite_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn matches_sqlite_value(
    pred: &FieldPredicate,
    val: ValueRef<'_>,
    binary_as_utf8: bool,
) -> Option<String> {
    match val {
        ValueRef::Text(bytes) => {
            let s = String::from_utf8_lossy(bytes);
            pred.matches_text_cell(&s).then(|| s.into_owned())
        }
        ValueRef::Blob(bytes) if binary_as_utf8 => {
            let s = std::str::from_utf8(bytes).ok()?;
            pred.matches_text_cell(s).then(|| s.to_owned())
        }
        ValueRef::Integer(v) => {
            let matched = pred.matches_i64(v)
                || pred
                    .value_bool()
                    .is_some_and(|b| (v == 1 && b) || (v == 0 && !b));
            matched.then(|| v.to_string())
        }
        ValueRef::Real(f) => {
            (f.is_finite() && pred.value_f64().is_some_and(|t| t == f)).then(|| f.to_string())
        }
        ValueRef::Null => None,
        ValueRef::Blob(_) => None,
    }
}

fn is_sqlite_lock_error(err: &rusqlite::Error) -> bool {
    matches!(
        err.sqlite_error_code(),
        Some(ErrorCode::DatabaseBusy | ErrorCode::DatabaseLocked)
    )
}

fn build_immutable_uri_from_str(raw: &str) -> String {
    let mut s = raw.replace('\\', "/");
    if s.len() >= 8 && s[..8].eq_ignore_ascii_case("//?/UNC/") {
        s = format!("//{}", &s[8..]);
    } else if let Some(stripped) = s.strip_prefix("//?/") {
        s = stripped.to_owned();
    }

    let mut encoded = String::with_capacity(s.len() + 36);
    if s.starts_with("//") {
        // UNC path (`//host/share/...`): `file://` + `//host/...` produces `file:////host/...`
        // (empty authority in SQLite's `sqlite3ParseUri`, avoiding `invalid uri authority`).
        encoded.push_str("file://");
    } else {
        encoded.push_str("file:");
    }
    for ch in s.chars() {
        match ch {
            '%' => encoded.push_str("%25"),
            '?' => encoded.push_str("%3F"),
            '#' => encoded.push_str("%23"),
            _ => encoded.push(ch),
        }
    }
    encoded.push_str("?mode=ro&immutable=1");
    encoded
}

fn build_immutable_uri(path: &Path) -> String {
    let abs = if path.is_absolute() {
        path.to_path_buf()
    } else if let Ok(cwd) = std::env::current_dir() {
        cwd.join(path)
    } else {
        path.to_path_buf()
    };
    build_immutable_uri_from_str(&abs.to_string_lossy())
}

/// Search all user tables in a SQLite database read-only, emitting `table: Some(...)` coordinates.
///
/// Falls back to SQLite's `?mode=ro&immutable=1` URI if another process holds a file lock.
pub(crate) fn search_sqlite_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    search_sqlite_file(path, path, query, opts, cancel, sink)
}

/// Search a SQLite database at `disk_path` while emitting `logical_path` on events.
pub(crate) fn search_sqlite_file(
    disk_path: &Path,
    logical_path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let col_filter = opts.effective_column_filter()?;
    let table_filter = opts.effective_table_filter()?;
    let (mut conn, tables, mut used_immutable) =
        open_sqlite_and_list_tables(disk_path, &table_filter)?;

    let mut stats = FileStats::default();
    let emitted_any = std::cell::Cell::new(false);
    let mut emit = |ev: SearchEvent| {
        emitted_any.set(true);
        sink(ev);
    };

    crate::format::emit_table_matches(
        logical_path,
        &[],
        tables
            .iter()
            .map(|t| std::borrow::Cow::Borrowed(t.as_str())),
        "table",
        query,
        &col_filter,
        opts,
        &mut stats,
        cancel,
        &mut emit,
    );

    if !opts.scope.schema && !opts.scope.values {
        return Ok(stats);
    }
    if matches!(query, SearchQuery::Where(p) if !opts.scope.values || p.is_empty()) {
        return Ok(stats);
    }

    for table_name in tables {
        if cancel.load(Ordering::Relaxed)
            || opts
                .max_count
                .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }

        let res = scan_sqlite_table(
            logical_path,
            &conn,
            &table_name,
            query,
            &col_filter,
            opts,
            &mut stats,
            cancel,
            &mut emit,
        );
        if let Err(err) = res {
            if !used_immutable
                && !emitted_any.get()
                && matches!(&err, DripError::Sqlite(e) if is_sqlite_lock_error(e))
            {
                let uri = build_immutable_uri(disk_path);
                if let Ok(imm_conn) = open_sqlite_conn(disk_path, Some(&uri)) {
                    conn = imm_conn;
                    used_immutable = true;
                    if let Err(retry_err) = scan_sqlite_table(
                        logical_path,
                        &conn,
                        &table_name,
                        query,
                        &col_filter,
                        opts,
                        &mut stats,
                        cancel,
                        &mut emit,
                    ) {
                        emit(SearchEvent::Warning {
                            path: logical_path.to_path_buf(),
                            archive_path: Vec::new(),
                            code: retry_err.warning_code(),
                            message: format!("table '{table_name}': {retry_err}"),
                        });
                    }
                    continue;
                }
            }
            emit(SearchEvent::Warning {
                path: logical_path.to_path_buf(),
                archive_path: Vec::new(),
                code: err.warning_code(),
                message: format!("table '{table_name}': {err}"),
            });
        }
    }

    Ok(stats)
}

fn open_sqlite_conn(
    disk_path: &Path,
    immutable_uri: Option<&str>,
) -> Result<Connection, DripError> {
    let conn = if let Some(uri) = immutable_uri {
        Connection::open_with_flags(
            uri,
            OpenFlags::SQLITE_OPEN_READ_ONLY
                | OpenFlags::SQLITE_OPEN_URI
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?
    } else {
        let c = Connection::open_with_flags(
            disk_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        c.busy_timeout(Duration::from_millis(250))?;
        c
    };
    let _ = conn.execute_batch("PRAGMA query_only = ON; PRAGMA trusted_schema = OFF;");
    Ok(conn)
}

fn list_sqlite_tables(
    conn: &Connection,
    table_filter: &crate::matcher::TableFilter,
) -> Result<Vec<String>, DripError> {
    let mut stmt = conn.prepare(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    )?;
    let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
    let tables = rows
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .filter(|t| table_filter.matches_named(t))
        .collect();
    Ok(tables)
}

fn open_sqlite_and_list_tables(
    disk_path: &Path,
    table_filter: &crate::matcher::TableFilter,
) -> Result<(Connection, Vec<String>, bool), DripError> {
    let attempt = |uri: Option<&str>| -> Result<(Connection, Vec<String>), DripError> {
        let conn = open_sqlite_conn(disk_path, uri)?;
        let tables = list_sqlite_tables(&conn, table_filter)?;
        Ok((conn, tables))
    };

    match attempt(None) {
        Ok((conn, tables)) => Ok((conn, tables, false)),
        Err(DripError::Sqlite(ref err)) if is_sqlite_lock_error(err) => {
            let uri = build_immutable_uri(disk_path);
            let (conn, tables) = attempt(Some(&uri))?;
            Ok((conn, tables, true))
        }
        Err(err) => Err(err),
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_sqlite_table(
    logical_path: &Path,
    conn: &Connection,
    table_name: &str,
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    let quoted_table = quote_sqlite_ident(table_name);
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
        SearchQuery::Pattern(matcher) => search_sqlite_table_pattern(
            logical_path,
            conn,
            table_name,
            &quoted_table,
            &cols,
            matcher,
            col_filter,
            opts,
            stats,
            cancel,
            sink,
        ),
        SearchQuery::Where(preds) => {
            if !opts.scope.values || preds.is_empty() {
                return Ok(());
            }
            search_sqlite_table_where(
                logical_path,
                conn,
                table_name,
                &quoted_table,
                &cols,
                preds,
                col_filter,
                opts,
                stats,
                cancel,
                sink,
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn search_sqlite_table_pattern(
    path: &Path,
    conn: &Connection,
    table_name: &str,
    quoted_table: &str,
    cols: &[SqliteCol],
    matcher: &Matcher,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    if opts.scope.schema {
        for col in cols {
            if let Some(limit) = opts.max_count
                && stats.total_matches() >= limit
            {
                break;
            }
            if !col_filter.matches_flat(&col.name) {
                continue;
            }
            let spans = matcher.find_spans(&col.name);
            if !spans.is_empty() {
                stats.schema_matches += 1;
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
                    archive_path: Vec::new(),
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
        .filter(|c| col_filter.matches_flat(&c.name))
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
            let val: Cow<'_, str> = match row.get_ref(pos)? {
                ValueRef::Text(bytes) => String::from_utf8_lossy(bytes),
                ValueRef::Blob(bytes) if opts.binary_as_utf8 => {
                    let Ok(s) = std::str::from_utf8(bytes) else {
                        continue;
                    };
                    Cow::Owned(s.to_owned())
                }
                ValueRef::Integer(v) if opts.all_types => Cow::Owned(v.to_string()),
                ValueRef::Real(f) if opts.all_types && f.is_finite() => Cow::Owned(f.to_string()),
                _ => continue,
            };
            let spans = matcher.find_spans(&val);
            if !spans.is_empty() {
                stats.value_matches += 1;
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
                    archive_path: Vec::new(),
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
    col_filter: &ColumnFilter,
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
            if col_filter.matches_flat(&col.name) && pred.matches_column(&col.name) {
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
                if let Some(val) =
                    matches_sqlite_value(pred, row.get_ref(pos)?, opts.binary_as_utf8)
                {
                    stats.value_matches += 1;
                    let len = val.len();
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
                        archive_path: Vec::new(),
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
                    if let Some(val) =
                        matches_sqlite_value(pred, row.get_ref(pos)?, opts.binary_as_utf8)
                    {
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
                        archive_path: Vec::new(),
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

/// Preview the first rows of user tables in a SQLite database read-only.
pub(crate) fn head_sqlite_cancellable(
    path: &Path,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    head_sqlite_file(path, opts, cancel)
}

/// Preview the first rows of a SQLite database at `disk_path` with `?mode=ro&immutable=1` fallback.
pub(crate) fn head_sqlite_file(
    disk_path: &Path,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    match try_head_sqlite(disk_path, None, opts, cancel) {
        Ok(tables) => Ok(tables),
        Err(DripError::Sqlite(ref err)) if is_sqlite_lock_error(err) => {
            let uri = build_immutable_uri(disk_path);
            try_head_sqlite(disk_path, Some(&uri), opts, cancel)
        }
        Err(err) => Err(err),
    }
}

fn format_sqlite_head_value(val: ValueRef<'_>, binary_as_utf8: bool) -> Option<String> {
    match val {
        ValueRef::Null => None,
        ValueRef::Integer(v) => Some(v.to_string()),
        ValueRef::Real(f) => Some(f.to_string()),
        ValueRef::Text(bytes) => Some(String::from_utf8_lossy(bytes).into_owned()),
        ValueRef::Blob(bytes) => Some(crate::head::format_binary_cell(bytes, binary_as_utf8)),
    }
}

fn try_head_sqlite(
    disk_path: &Path,
    immutable_uri: Option<&str>,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    let conn = if let Some(uri) = immutable_uri {
        Connection::open_with_flags(
            uri,
            OpenFlags::SQLITE_OPEN_READ_ONLY
                | OpenFlags::SQLITE_OPEN_URI
                | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?
    } else {
        let c = Connection::open_with_flags(
            disk_path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        c.busy_timeout(Duration::from_millis(250))?;
        c
    };
    let _ = conn.execute_batch("PRAGMA query_only = ON; PRAGMA trusted_schema = OFF;");

    let tables: Vec<String> = {
        let mut stmt = conn.prepare(
            "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
        )?;
        let rows = stmt.query_map([], |row| row.get::<_, String>(0))?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    let mut out = Vec::new();
    let fetch_limit = i64::try_from(opts.rows.saturating_add(1)).unwrap_or(i64::MAX);

    for table_name in tables {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        if !opts.table_filter.matches_named(&table_name) {
            continue;
        }

        let quoted_table = quote_sqlite_ident(&table_name);
        let pragma_sql = format!("PRAGMA table_info({quoted_table})");
        let col_names: Vec<String> = {
            let mut stmt = conn.prepare(&pragma_sql)?;
            let rows = stmt.query_map([], |row| row.get::<_, String>(1))?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        if col_names.is_empty() {
            continue;
        }

        let col_refs: Vec<&str> = col_names.iter().map(String::as_str).collect();
        let (selected, columns_truncated) =
            crate::head::select_head_columns(&col_refs, None, &opts.col_filter, opts.max_columns);
        if selected.is_empty() && columns_truncated.is_none() {
            continue;
        }

        let columns: Vec<String> = selected.iter().map(|&i| col_names[i].clone()).collect();
        let mut rows = Vec::new();
        let mut has_more_rows = false;

        if !selected.is_empty() {
            let select_list = columns
                .iter()
                .map(|c| quote_sqlite_ident(c))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("SELECT {select_list} FROM {quoted_table} LIMIT ?1");
            let mut stmt = conn.prepare(&sql)?;
            let mut query_rows = stmt.query([fetch_limit])?;
            while let Some(row) = query_rows.next()? {
                if cancel.load(Ordering::Relaxed) {
                    break;
                }
                if rows.len() >= opts.rows {
                    has_more_rows = true;
                    break;
                }
                let mut cells = Vec::with_capacity(columns.len());
                for col_idx in 0..columns.len() {
                    let val = row.get_ref(col_idx)?;
                    cells.push(format_sqlite_head_value(val, opts.binary_as_utf8));
                }
                rows.push(cells);
            }
        }

        out.push(crate::head::HeadTable {
            name: Some(table_name),
            object_type: Some("table".to_owned()),
            total_rows: None,
            columns,
            columns_truncated,
            rows,
            has_more_rows,
        });
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::build_immutable_uri_from_str;

    #[test]
    fn builds_unc_and_posix_immutable_uris() {
        assert_eq!(
            build_immutable_uri_from_str("/home/jonas/data/a#b?1%.sqlite"),
            "file:/home/jonas/data/a%23b%3F1%25.sqlite?mode=ro&immutable=1"
        );
        assert_eq!(
            build_immutable_uri_from_str(r"C:\data\chinook.sqlite"),
            "file:C:/data/chinook.sqlite?mode=ro&immutable=1"
        );
        assert_eq!(
            build_immutable_uri_from_str(r"\\?\C:\data\chinook.sqlite"),
            "file:C:/data/chinook.sqlite?mode=ro&immutable=1"
        );
        assert_eq!(
            build_immutable_uri_from_str(r"\\wsl.localhost\Ubuntu\home\chinook.sqlite"),
            "file:////wsl.localhost/Ubuntu/home/chinook.sqlite?mode=ro&immutable=1"
        );
        assert_eq!(
            build_immutable_uri_from_str(r"\\?\UNC\wsl.localhost\Ubuntu\home\chinook.sqlite"),
            "file:////wsl.localhost/Ubuntu/home/chinook.sqlite?mode=ro&immutable=1"
        );
    }
}
