//! Read-only DuckDB database search adapter (`.duckdb`, `.ddb`, and magic-sniffed `.db`).

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_schema::{FieldRef, Schema};
use duckdb::types::ValueRef;
use duckdb::{AccessMode, Config, Connection};

use crate::credentials::CredentialTarget;
use crate::error::DripError;
use crate::format::FileSearchOptions;
use crate::matcher::{ColumnFilter, FieldPredicate, Matcher, SearchQuery};
use crate::model::{FileStats, MatchKind, MatchSpan, SearchEvent};
use crate::text::{
    BatchSearchPlan, BatchWherePlan, NestedPlan, WherePlan, search_record_batch_where_with_plan,
    search_record_batch_with_plan, search_schema_filtered,
};

struct DuckDbCol {
    name: String,
    data_type: String,
}

fn quote_duckdb_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn is_duckdb_nested_type(data_type: &str) -> bool {
    let upper = data_type.trim().to_ascii_uppercase();
    !upper.contains("VARIANT")
        && !upper.starts_with("UNION")
        && (upper.starts_with("STRUCT(") || upper.starts_with("MAP(") || upper.ends_with(']'))
}

fn probe_duckdb_arrow_schema(
    conn: &Connection,
    qualified_table: &str,
    col_names: &[&str],
) -> HashMap<String, FieldRef> {
    if col_names.is_empty() {
        return HashMap::new();
    }
    let select_list = col_names
        .iter()
        .map(|name| quote_duckdb_ident(name))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {select_list} FROM {qualified_table} LIMIT 0");
    if let Ok(mut stmt) = conn.prepare(&sql)
        && let Ok(stream) = stmt.stream_arrow([])
    {
        return stream
            .get_schema()
            .fields()
            .iter()
            .map(|f| (f.name().clone(), f.clone()))
            .collect();
    }

    let mut probed = HashMap::new();
    for name in col_names {
        let single_sql = format!(
            "SELECT {} FROM {qualified_table} LIMIT 0",
            quote_duckdb_ident(name)
        );
        if let Ok(mut stmt) = conn.prepare(&single_sql)
            && let Ok(stream) = stmt.stream_arrow([])
            && let Some(field) = stream.get_schema().fields().first()
        {
            probed.insert((*name).to_owned(), field.clone());
        }
    }
    probed
}

fn can_stream_duckdb_arrow_cols(
    conn: &Connection,
    qualified_table: &str,
    col_names: &[&str],
) -> bool {
    if col_names.is_empty() {
        return false;
    }
    let select_list = col_names
        .iter()
        .map(|name| quote_duckdb_ident(name))
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {select_list} FROM {qualified_table} LIMIT 0");
    conn.prepare(&sql)
        .and_then(|mut stmt| stmt.stream_arrow([]).map(|_| ()))
        .is_ok()
}

fn is_duckdb_text_type(data_type: &str) -> bool {
    let upper = data_type.to_ascii_uppercase();
    upper.contains("CHAR") || upper == "TEXT" || upper == "STRING"
}

fn is_duckdb_variant_type(data_type: &str) -> bool {
    data_type.eq_ignore_ascii_case("VARIANT")
}

fn is_duckdb_blob_type(data_type: &str) -> bool {
    let upper = data_type.to_ascii_uppercase();
    matches!(upper.as_str(), "BLOB" | "BYTEA" | "BINARY" | "VARBINARY")
        || upper.contains("BLOB")
        || upper.contains("BINARY")
}

fn is_duckdb_binary_type(data_type: &str) -> bool {
    let upper = data_type.to_ascii_uppercase();
    is_duckdb_blob_type(data_type) || matches!(upper.as_str(), "BIT" | "GEOMETRY")
}

fn is_variant_text_like(variant_type: &str) -> bool {
    let upper = variant_type.to_ascii_uppercase();
    matches!(upper.as_str(), "VARCHAR" | "CHAR" | "TEXT" | "STRING")
        || upper.starts_with("OBJECT")
        || upper.starts_with("ARRAY")
}

fn matches_i64_pred(pred: &FieldPredicate, v: i64) -> Option<String> {
    pred.matches_i64(v).then(|| v.to_string())
}

fn matches_u64_pred(pred: &FieldPredicate, v: u64) -> Option<String> {
    pred.matches_u64(v).then(|| v.to_string())
}

fn matches_duckdb_value(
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
        ValueRef::TinyInt(v) => matches_i64_pred(pred, i64::from(v)),
        ValueRef::SmallInt(v) => matches_i64_pred(pred, i64::from(v)),
        ValueRef::Int(v) => matches_i64_pred(pred, i64::from(v)),
        ValueRef::BigInt(v) => matches_i64_pred(pred, v),
        ValueRef::HugeInt(v) => i64::try_from(v)
            .ok()
            .and_then(|iv| matches_i64_pred(pred, iv)),
        ValueRef::UTinyInt(v) => matches_u64_pred(pred, u64::from(v)),
        ValueRef::USmallInt(v) => matches_u64_pred(pred, u64::from(v)),
        ValueRef::UInt(v) => matches_u64_pred(pred, u64::from(v)),
        ValueRef::UBigInt(v) => matches_u64_pred(pred, v),
        ValueRef::UHugeInt(v) => u64::try_from(v)
            .ok()
            .and_then(|uv| matches_u64_pred(pred, uv)),
        ValueRef::Float(f) => (f.is_finite() && pred.value_f64().is_some_and(|t| f == (t as f32)))
            .then(|| f.to_string()),
        ValueRef::Double(f) => {
            (f.is_finite() && pred.value_f64().is_some_and(|t| t == f)).then(|| f.to_string())
        }
        ValueRef::Decimal(d) => {
            let s = d.to_string();
            pred.matches_text_cell(&s).then_some(s)
        }
        ValueRef::Boolean(b) => (pred.value_bool() == Some(b)).then(|| b.to_string()),
        _ => None,
    }
}

fn escape_sql_literal(value: &str) -> String {
    value.replace('\'', "''")
}

fn is_duckdb_encrypted_error(err: &duckdb::Error, disk_path: &Path) -> bool {
    let mut lower = err.to_string().to_ascii_lowercase();
    let raw_path = disk_path.to_string_lossy().to_ascii_lowercase();
    if !raw_path.is_empty() {
        lower = lower.replace(&raw_path, "");
        let escaped = escape_sql_literal(&raw_path);
        if escaped != raw_path {
            lower = lower.replace(&escaped, "");
        }
        let slashed = raw_path.replace('\\', "/");
        if slashed != raw_path {
            lower = lower.replace(&slashed, "");
        }
    }
    lower.contains("is encrypted")
        || lower.contains("encrypted database")
        || lower.contains("encryption key")
        || lower.contains("wrong encryption key")
        || lower.contains("decryption")
        || lower.contains("cipher")
}

fn open_encrypted_duckdb(
    disk_path: &Path,
    candidates: &[String],
    cancel: &AtomicBool,
) -> Result<Option<Connection>, DripError> {
    if candidates.is_empty() {
        return Err(DripError::Encrypted(
            "encrypted DuckDB database requires a password (use --password, --password-file, or --try-default-passwords)".to_owned(),
        ));
    }

    let escaped_path = escape_sql_literal(&disk_path.to_string_lossy());
    for pw in candidates {
        if cancel.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let config = Config::default()
            .threads(1)?
            .enable_autoload_extension(false)?;
        let conn = Connection::open_in_memory_with_flags(config)?;
        let escaped_pw = escape_sql_literal(pw);
        let attach_sql = format!(
            "ATTACH '{escaped_path}' AS __dripgrep_enc (READ_ONLY, ENCRYPTION_KEY '{escaped_pw}'); USE __dripgrep_enc;"
        );
        match conn.execute_batch(&attach_sql) {
            Ok(()) => {
                let _ = conn.execute_batch("SET enable_external_access = false;");
                return Ok(Some(conn));
            }
            Err(err) if is_duckdb_encrypted_error(&err, disk_path) => continue,
            Err(err) => return Err(DripError::DuckDb(err)),
        }
    }

    if cancel.load(Ordering::Relaxed) {
        return Ok(None);
    }

    Err(DripError::Encrypted(
        "encrypted DuckDB database could not be decrypted with the supplied password(s)".to_owned(),
    ))
}

fn open_duckdb_connection_candidates(
    disk_path: &Path,
    candidates: impl FnOnce() -> Vec<String>,
    cancel: &AtomicBool,
) -> Result<Option<Connection>, DripError> {
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)?
        .threads(1)?
        .enable_autoload_extension(false)?;
    match Connection::open_with_flags(disk_path, config) {
        Ok(conn) => {
            let _ = conn.execute_batch("SET enable_external_access = false;");
            Ok(Some(conn))
        }
        Err(open_err) => {
            if is_duckdb_encrypted_error(&open_err, disk_path) {
                let list = candidates();
                open_encrypted_duckdb(disk_path, &list, cancel)
            } else {
                Err(DripError::DuckDb(open_err))
            }
        }
    }
}

fn open_duckdb_connection(
    disk_path: &Path,
    logical_path: &Path,
    archive_path: &[String],
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
) -> Result<Option<Connection>, DripError> {
    open_duckdb_connection_candidates(
        disk_path,
        || opts.password_candidates(CredentialTarget::archive_member(logical_path, archive_path)),
        cancel,
    )
}

/// Search all base tables in a DuckDB database read-only, emitting `table: Some(...)` coordinates.
pub(crate) fn search_duckdb_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    search_duckdb_file(path, path, &[], query, opts, cancel, sink)
}

/// Search a DuckDB database at `disk_path` while using `logical_path` + `archive_path`
/// for credential lookup and emitted event paths.
pub(crate) fn search_duckdb_file(
    disk_path: &Path,
    logical_path: &Path,
    archive_path: &[String],
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let col_filter = opts.effective_column_filter()?;
    let table_filter = opts.effective_table_filter()?;
    let max_depth = opts.effective_max_field_depth();
    let mut depth_truncated = false;

    let Some(conn) = open_duckdb_connection(disk_path, logical_path, archive_path, opts, cancel)?
    else {
        return Ok(FileStats::default());
    };

    let tables: Vec<(String, String)> = {
        let mut stmt = conn.prepare(
            "SELECT table_schema, table_name
             FROM information_schema.tables
             WHERE table_type = 'BASE TABLE'
               AND table_catalog = current_database()
               AND table_schema NOT IN ('information_schema', 'pg_catalog')
             ORDER BY table_schema, table_name",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    let mut stats = FileStats::default();

    let table_labels: Vec<String> = tables
        .iter()
        .map(|(schema_name, table_name)| {
            if schema_name == "main" {
                table_name.clone()
            } else {
                format!("{schema_name}.{table_name}")
            }
        })
        .collect();

    let (tables, table_labels): (Vec<(String, String)>, Vec<String>) = tables
        .into_iter()
        .zip(table_labels)
        .filter(|(_, label)| table_filter.matches_named(label))
        .unzip();

    let row_counts: HashMap<(String, String), u64> = if opts.collect_row_counts {
        conn.prepare(
            "SELECT schema_name, table_name, estimated_size
             FROM duckdb_tables()
             WHERE database_name = current_database()
               AND NOT internal",
        )
        .and_then(|mut stmt| {
            let mapped = stmt.query_map([], |row| {
                let schema_name = row.get::<_, String>(0)?;
                let table_name = row.get::<_, String>(1)?;
                let est = row.get::<_, Option<i64>>(2)?;
                Ok((
                    schema_name,
                    table_name,
                    est.and_then(|v| u64::try_from(v).ok()),
                ))
            })?;
            let mut map = HashMap::new();
            for entry in mapped.flatten() {
                if let Some(count) = entry.2 {
                    map.insert((entry.0, entry.1), count);
                }
            }
            Ok(map)
        })
        .unwrap_or_default()
    } else {
        HashMap::new()
    };

    crate::format::emit_table_matches_with_rows(
        logical_path,
        archive_path,
        tables.iter().zip(table_labels.iter()).map(|(key, label)| {
            (
                std::borrow::Cow::Borrowed(label.as_str()),
                row_counts.get(key).copied(),
            )
        }),
        "table",
        query,
        &col_filter,
        opts,
        &mut stats,
        cancel,
        sink,
    );

    if !opts.scope.schema && !opts.scope.values {
        return Ok(stats);
    }
    if matches!(query, SearchQuery::Where(p) if !opts.scope.values || p.is_empty()) {
        return Ok(stats);
    }

    for ((schema_name, table_name), table_label) in tables.into_iter().zip(table_labels) {
        if cancel.load(Ordering::Relaxed)
            || opts
                .max_count
                .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }

        let qualified_table = format!(
            "{}.{}",
            quote_duckdb_ident(&schema_name),
            quote_duckdb_ident(&table_name)
        );

        let cols: Vec<DuckDbCol> = {
            let mut stmt = conn.prepare(
                "SELECT column_name, data_type
                 FROM information_schema.columns
                 WHERE table_catalog = current_database()
                   AND table_schema = ?1
                   AND table_name = ?2
                 ORDER BY ordinal_position",
            )?;
            let rows = stmt.query_map([&schema_name, &table_name], |row| {
                Ok(DuckDbCol {
                    name: row.get::<_, String>(0)?,
                    data_type: row.get::<_, String>(1)?,
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };

        let nested_candidates: Vec<&str> = cols
            .iter()
            .filter(|c| {
                is_duckdb_nested_type(&c.data_type) && col_filter.may_match_container(&c.name)
            })
            .map(|c| c.name.as_str())
            .collect();
        let arrow_nested = probe_duckdb_arrow_schema(&conn, &qualified_table, &nested_candidates);

        match query {
            SearchQuery::Pattern(matcher) => {
                search_duckdb_table_pattern(
                    logical_path,
                    &conn,
                    &table_label,
                    &qualified_table,
                    &cols,
                    &arrow_nested,
                    matcher,
                    &col_filter,
                    max_depth,
                    &mut depth_truncated,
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
                search_duckdb_table_where(
                    logical_path,
                    &conn,
                    &table_label,
                    &qualified_table,
                    &cols,
                    &arrow_nested,
                    preds,
                    &col_filter,
                    &mut depth_truncated,
                    opts,
                    &mut stats,
                    cancel,
                    sink,
                )?;
            }
        }
    }

    if depth_truncated && opts.warn_on_depth_truncation() {
        sink(FileSearchOptions::depth_truncation_warning(logical_path));
    }

    Ok(stats)
}

#[allow(clippy::too_many_arguments)]
fn search_duckdb_table_pattern(
    path: &Path,
    conn: &Connection,
    table_label: &str,
    qualified_table: &str,
    cols: &[DuckDbCol],
    arrow_nested: &HashMap<String, FieldRef>,
    matcher: &Matcher,
    col_filter: &ColumnFilter,
    max_depth: usize,
    depth_truncated: &mut bool,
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
            if let Some(field) = arrow_nested.get(&col.name) {
                let single_schema = Schema::new(vec![field.as_ref().clone()]);
                let remaining = opts
                    .max_count
                    .map(|limit| limit.saturating_sub(stats.total_matches()));
                stats.schema_matches += search_schema_filtered(
                    path,
                    Some(table_label),
                    &single_schema,
                    matcher,
                    col_filter,
                    max_depth,
                    depth_truncated,
                    remaining,
                    sink,
                );
                continue;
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
                    table: Some(table_label.to_owned()),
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

    let scan = opts.arrow_scan_options();
    let mut arrow_selected: Vec<&str> = Vec::new();
    let mut sql_selected: Vec<&DuckDbCol> = Vec::new();
    for col in cols {
        if let Some(field) = arrow_nested.get(&col.name) {
            if NestedPlan::build_root(
                field.data_type(),
                field.name(),
                col_filter,
                scan,
                depth_truncated,
            )
            .is_some()
            {
                arrow_selected.push(col.name.as_str());
            }
        } else if col_filter.matches_flat(&col.name)
            && ((opts.binary_as_utf8 && is_duckdb_blob_type(&col.data_type))
                || if opts.all_types {
                    !is_duckdb_binary_type(&col.data_type)
                } else {
                    is_duckdb_text_type(&col.data_type) || is_duckdb_variant_type(&col.data_type)
                })
        {
            sql_selected.push(col);
        }
    }

    if arrow_selected.is_empty() && sql_selected.is_empty() {
        return Ok(());
    }
    stats.columns_scanned += arrow_selected.len() + sql_selected.len();

    let mut table_rows_scanned = 0u64;

    if !sql_selected.is_empty() {
        let mut select_exprs = Vec::with_capacity(sql_selected.len() * 2);
        let mut col_slots: Vec<(&str, usize, Option<usize>)> =
            Vec::with_capacity(sql_selected.len());
        for col in &sql_selected {
            let quoted = quote_duckdb_ident(&col.name);
            let val_slot = select_exprs.len();
            if is_duckdb_variant_type(&col.data_type) {
                select_exprs.push(format!("CAST({quoted} AS VARCHAR)"));
                let typeof_slot = if !opts.all_types {
                    let slot = select_exprs.len();
                    select_exprs.push(format!("variant_typeof({quoted})"));
                    Some(slot)
                } else {
                    None
                };
                col_slots.push((col.name.as_str(), val_slot, typeof_slot));
            } else if is_duckdb_text_type(&col.data_type) || is_duckdb_blob_type(&col.data_type) {
                select_exprs.push(quoted);
                col_slots.push((col.name.as_str(), val_slot, None));
            } else {
                select_exprs.push(format!("CAST({quoted} AS VARCHAR)"));
                col_slots.push((col.name.as_str(), val_slot, None));
            }
        }
        let select_list = select_exprs.join(", ");
        let sql = format!("SELECT {select_list} FROM {qualified_table}");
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

            for &(col_name, val_slot, typeof_slot) in &col_slots {
                if let Some(limit) = opts.max_count
                    && stats.total_matches() >= limit
                {
                    break;
                }
                if let Some(tpos) = typeof_slot {
                    let is_text = matches!(
                        row.get_ref(tpos)?,
                        ValueRef::Text(b) if is_variant_text_like(&String::from_utf8_lossy(b))
                    );
                    if !is_text {
                        continue;
                    }
                }
                let val: Cow<'_, str> = match row.get_ref(val_slot)? {
                    ValueRef::Text(bytes) => String::from_utf8_lossy(bytes),
                    ValueRef::Blob(bytes) if opts.binary_as_utf8 => {
                        let Ok(s) = std::str::from_utf8(bytes) else {
                            continue;
                        };
                        Cow::Owned(s.to_owned())
                    }
                    _ => continue,
                };
                let spans = matcher.find_spans(&val);
                if !spans.is_empty() {
                    stats.value_matches += 1;
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
                        archive_path: Vec::new(),
                        table: Some(table_label.to_owned()),
                        kind: MatchKind::Value {
                            row: row_idx,
                            column: col_name.to_owned(),
                            field_path: None,
                            value: val.into_owned(),
                            spans,
                        },
                    });
                }
            }

            row_idx += 1;
        }
        table_rows_scanned = table_rows_scanned.max(row_idx);
    }

    if !arrow_selected.is_empty()
        && !cancel.load(Ordering::Relaxed)
        && !opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
    {
        let select_list = arrow_selected
            .iter()
            .map(|name| quote_duckdb_ident(name))
            .collect::<Vec<_>>()
            .join(", ");
        let sql = format!("SELECT {select_list} FROM {qualified_table}");
        let mut stmt = conn.prepare(&sql)?;
        let stream = stmt.stream_arrow([])?;
        let mut row_offset = 0u64;
        let mut dummy_truncated = false;
        let mut search_plan: Option<BatchSearchPlan> = None;

        for batch_res in stream {
            if cancel.load(Ordering::Relaxed) {
                break;
            }
            let batch = batch_res?;
            let batch_rows = batch.num_rows() as u64;
            let remaining = opts
                .max_count
                .map(|limit| limit.saturating_sub(stats.total_matches()));
            let plan = search_plan.get_or_insert_with(|| {
                BatchSearchPlan::build(
                    batch.schema().as_ref(),
                    col_filter,
                    scan,
                    &mut dummy_truncated,
                )
            });
            stats.value_matches += search_record_batch_with_plan(
                path,
                Some(table_label),
                &batch,
                row_offset,
                matcher,
                plan,
                remaining,
                sink,
            );
            row_offset += batch_rows;
            if let Some(limit) = opts.max_count
                && stats.total_matches() >= limit
            {
                break;
            }
        }
        table_rows_scanned = table_rows_scanned.max(row_offset);
    }

    stats.rows_scanned += table_rows_scanned;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn search_duckdb_table_where(
    path: &Path,
    conn: &Connection,
    table_label: &str,
    qualified_table: &str,
    cols: &[DuckDbCol],
    arrow_nested: &HashMap<String, FieldRef>,
    preds: &[FieldPredicate],
    col_filter: &ColumnFilter,
    depth_truncated: &mut bool,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    let scan = opts.arrow_scan_options();
    let mut per_pred_cols: Vec<Vec<usize>> = Vec::with_capacity(preds.len());
    let mut unique_indices = BTreeSet::new();
    let mut touches_nested = false;

    for pred in preds {
        let mut matched_cols = Vec::new();
        for (idx, col) in cols.iter().enumerate() {
            let matched = if let Some(field) = arrow_nested.get(&col.name) {
                if WherePlan::build_root(
                    field.data_type(),
                    field.name(),
                    col_filter,
                    pred,
                    scan,
                    depth_truncated,
                )
                .is_some()
                {
                    touches_nested = true;
                    true
                } else {
                    false
                }
            } else {
                col_filter.matches_flat(&col.name) && pred.matches_column(&col.name)
            };
            if matched {
                matched_cols.push(idx);
                unique_indices.insert(idx);
            }
        }
        if matched_cols.is_empty() {
            return Ok(());
        }
        per_pred_cols.push(matched_cols);
    }

    let ordered_indices: Vec<usize> = unique_indices.into_iter().collect();

    if touches_nested {
        let needed_names: Vec<&str> = ordered_indices
            .iter()
            .map(|&idx| cols[idx].name.as_str())
            .collect();
        if can_stream_duckdb_arrow_cols(conn, qualified_table, &needed_names) {
            stats.columns_scanned += ordered_indices.len();
            let select_list = needed_names
                .iter()
                .map(|name| quote_duckdb_ident(name))
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("SELECT {select_list} FROM {qualified_table}");
            let mut stmt = conn.prepare(&sql)?;
            let stream = stmt.stream_arrow([])?;
            let mut row_offset = 0u64;
            let mut dummy_truncated = false;
            let mut where_plan: Option<BatchWherePlan> = None;
            for batch_res in stream {
                if cancel.load(Ordering::Relaxed) {
                    break;
                }
                let batch = batch_res?;
                let batch_rows = batch.num_rows() as u64;
                let remaining = opts
                    .max_count
                    .map(|limit| limit.saturating_sub(stats.total_matches()));
                let plan = where_plan.get_or_insert_with(|| {
                    BatchWherePlan::build(
                        batch.schema().as_ref(),
                        preds,
                        col_filter,
                        scan,
                        &mut dummy_truncated,
                    )
                });
                stats.value_matches += search_record_batch_where_with_plan(
                    path,
                    Some(table_label),
                    &batch,
                    row_offset,
                    preds,
                    plan,
                    remaining,
                    sink,
                );
                row_offset += batch_rows;
                if let Some(limit) = opts.max_count
                    && stats.total_matches() >= limit
                {
                    break;
                }
            }
            stats.rows_scanned += row_offset;
            return Ok(());
        } else {
            // Try projecting non-nested unstreamable columns (e.g. VARIANT/DECIMAL) as VARCHAR
            // alongside nested columns so multi-clause `--where` still streams via Arrow.
            let mixed_select = ordered_indices
                .iter()
                .map(|&idx| {
                    let name = cols[idx].name.as_str();
                    let quoted = quote_duckdb_ident(name);
                    if arrow_nested.contains_key(name)
                        || can_stream_duckdb_arrow_cols(conn, qualified_table, &[name])
                    {
                        quoted
                    } else {
                        format!("CAST({quoted} AS VARCHAR) AS {quoted}")
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            let probe_sql = format!("SELECT {mixed_select} FROM {qualified_table} LIMIT 0");
            let can_mixed_stream = conn
                .prepare(&probe_sql)
                .and_then(|mut stmt| stmt.stream_arrow([]).map(|_| ()))
                .is_ok();
            if can_mixed_stream {
                stats.columns_scanned += ordered_indices.len();
                let sql = format!("SELECT {mixed_select} FROM {qualified_table}");
                let mut stmt = conn.prepare(&sql)?;
                let stream = stmt.stream_arrow([])?;
                let mut row_offset = 0u64;
                let mut dummy_truncated = false;
                let mut where_plan: Option<BatchWherePlan> = None;
                for batch_res in stream {
                    if cancel.load(Ordering::Relaxed) {
                        break;
                    }
                    let batch = batch_res?;
                    let batch_rows = batch.num_rows() as u64;
                    let remaining = opts
                        .max_count
                        .map(|limit| limit.saturating_sub(stats.total_matches()));
                    let plan = where_plan.get_or_insert_with(|| {
                        BatchWherePlan::build(
                            batch.schema().as_ref(),
                            preds,
                            col_filter,
                            scan,
                            &mut dummy_truncated,
                        )
                    });
                    stats.value_matches += search_record_batch_where_with_plan(
                        path,
                        Some(table_label),
                        &batch,
                        row_offset,
                        preds,
                        plan,
                        remaining,
                        sink,
                    );
                    row_offset += batch_rows;
                    if let Some(limit) = opts.max_count
                        && stats.total_matches() >= limit
                    {
                        break;
                    }
                }
                stats.rows_scanned += row_offset;
                return Ok(());
            }
        }
        if preds.len() == 1 {
            // Fall back to Arrow-only for nested columns and SQL for remaining columns.
            let mut arrow_names = Vec::new();
            let mut sql_indices = Vec::new();
            for &idx in &ordered_indices {
                if arrow_nested.contains_key(&cols[idx].name) {
                    arrow_names.push(cols[idx].name.as_str());
                } else {
                    sql_indices.push(idx);
                }
            }
            stats.columns_scanned += ordered_indices.len();
            let mut table_rows = 0u64;
            if !sql_indices.is_empty() {
                table_rows = table_rows.max(search_duckdb_sql_where(
                    path,
                    conn,
                    table_label,
                    qualified_table,
                    cols,
                    preds,
                    &[sql_indices.clone()],
                    &sql_indices,
                    opts,
                    stats,
                    cancel,
                    sink,
                )?);
            }
            if !arrow_names.is_empty()
                && !cancel.load(Ordering::Relaxed)
                && !opts
                    .max_count
                    .is_some_and(|limit| stats.total_matches() >= limit)
            {
                let select_list = arrow_names
                    .iter()
                    .map(|name| quote_duckdb_ident(name))
                    .collect::<Vec<_>>()
                    .join(", ");
                let sql = format!("SELECT {select_list} FROM {qualified_table}");
                let mut stmt = conn.prepare(&sql)?;
                let stream = stmt.stream_arrow([])?;
                let mut row_offset = 0u64;
                let mut dummy_truncated = false;
                let mut where_plan: Option<BatchWherePlan> = None;
                for batch_res in stream {
                    if cancel.load(Ordering::Relaxed) {
                        break;
                    }
                    let batch = batch_res?;
                    let batch_rows = batch.num_rows() as u64;
                    let remaining = opts
                        .max_count
                        .map(|limit| limit.saturating_sub(stats.total_matches()));
                    let plan = where_plan.get_or_insert_with(|| {
                        BatchWherePlan::build(
                            batch.schema().as_ref(),
                            preds,
                            col_filter,
                            scan,
                            &mut dummy_truncated,
                        )
                    });
                    stats.value_matches += search_record_batch_where_with_plan(
                        path,
                        Some(table_label),
                        &batch,
                        row_offset,
                        preds,
                        plan,
                        remaining,
                        sink,
                    );
                    row_offset += batch_rows;
                    if let Some(limit) = opts.max_count
                        && stats.total_matches() >= limit
                    {
                        break;
                    }
                }
                table_rows = table_rows.max(row_offset);
            }
            stats.rows_scanned += table_rows;
            return Ok(());
        }
    }

    stats.columns_scanned += ordered_indices.len();
    let rows_scanned = search_duckdb_sql_where(
        path,
        conn,
        table_label,
        qualified_table,
        cols,
        preds,
        &per_pred_cols,
        &ordered_indices,
        opts,
        stats,
        cancel,
        sink,
    )?;
    stats.rows_scanned += rows_scanned;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn search_duckdb_sql_where(
    path: &Path,
    conn: &Connection,
    table_label: &str,
    qualified_table: &str,
    cols: &[DuckDbCol],
    preds: &[FieldPredicate],
    per_pred_cols: &[Vec<usize>],
    ordered_indices: &[usize],
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<u64, DripError> {
    let idx_to_pos: HashMap<usize, usize> = ordered_indices
        .iter()
        .enumerate()
        .map(|(pos, &col_idx)| (col_idx, pos))
        .collect();

    let select_list = ordered_indices
        .iter()
        .map(|&idx| {
            let quoted = quote_duckdb_ident(&cols[idx].name);
            if is_duckdb_variant_type(&cols[idx].data_type) {
                format!("CAST({quoted} AS VARCHAR)")
            } else {
                quoted
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let sql = format!("SELECT {select_list} FROM {qualified_table}");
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
                    matches_duckdb_value(pred, row.get_ref(pos)?, opts.binary_as_utf8)
                {
                    stats.value_matches += 1;
                    let len = val.len();
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
                        archive_path: Vec::new(),
                        table: Some(table_label.to_owned()),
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
                        matches_duckdb_value(pred, row.get_ref(pos)?, opts.binary_as_utf8)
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
                        table: Some(table_label.to_owned()),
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
    }

    Ok(row_idx)
}

/// Preview the first rows of base tables in a DuckDB database read-only.
pub(crate) fn head_duckdb_cancellable(
    path: &Path,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    head_duckdb_file(path, path, &[], opts, cancel)
}

/// Preview the first rows of a DuckDB database at `disk_path` using `logical_path` + `archive_path`
/// for credential lookup.
pub(crate) fn head_duckdb_file(
    disk_path: &Path,
    logical_path: &Path,
    archive_path: &[String],
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    let Some(conn) = open_duckdb_connection_candidates(
        disk_path,
        || opts.password_candidates(CredentialTarget::archive_member(logical_path, archive_path)),
        cancel,
    )?
    else {
        return Ok(Vec::new());
    };

    let tables: Vec<(String, String)> = {
        let mut stmt = conn.prepare(
            "SELECT table_schema, table_name
             FROM information_schema.tables
             WHERE table_type = 'BASE TABLE'
               AND table_catalog = current_database()
               AND table_schema NOT IN ('information_schema', 'pg_catalog')
             ORDER BY table_schema, table_name",
        )?;
        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?;
        rows.collect::<Result<Vec<_>, _>>()?
    };

    let row_counts: HashMap<(String, String), u64> = conn
        .prepare(
            "SELECT schema_name, table_name, estimated_size
             FROM duckdb_tables()
             WHERE database_name = current_database()
               AND NOT internal",
        )
        .and_then(|mut stmt| {
            let mapped = stmt.query_map([], |row| {
                let schema_name = row.get::<_, String>(0)?;
                let table_name = row.get::<_, String>(1)?;
                let est = row.get::<_, Option<i64>>(2)?;
                Ok((
                    schema_name,
                    table_name,
                    est.and_then(|v| u64::try_from(v).ok()),
                ))
            })?;
            let mut map = HashMap::new();
            for entry in mapped.flatten() {
                if let Some(count) = entry.2 {
                    map.insert((entry.0, entry.1), count);
                }
            }
            Ok(map)
        })
        .unwrap_or_default();

    let mut out = Vec::new();
    let fetch_limit = opts.rows.saturating_add(1);

    for (schema_name, table_name) in tables {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        let table_label = if schema_name == "main" {
            table_name.clone()
        } else {
            format!("{schema_name}.{table_name}")
        };
        if !opts.table_filter.matches_named(&table_label) {
            continue;
        }

        let total_rows = row_counts
            .get(&(schema_name.clone(), table_name.clone()))
            .copied();

        let cols: Vec<DuckDbCol> = {
            let mut stmt = conn.prepare(
                "SELECT column_name, data_type
                 FROM information_schema.columns
                 WHERE table_catalog = current_database()
                   AND table_schema = ?1
                   AND table_name = ?2
                 ORDER BY ordinal_position",
            )?;
            let rows = stmt.query_map([&schema_name, &table_name], |row| {
                Ok(DuckDbCol {
                    name: row.get::<_, String>(0)?,
                    data_type: row.get::<_, String>(1)?,
                })
            })?;
            rows.collect::<Result<Vec<_>, _>>()?
        };
        if cols.is_empty() {
            continue;
        }

        let col_refs: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
        let nested_flags: Vec<bool> = cols
            .iter()
            .map(|c| is_duckdb_nested_type(&c.data_type))
            .collect();
        let (selected, columns_truncated) = crate::head::select_head_columns(
            &col_refs,
            Some(&nested_flags),
            &opts.col_filter,
            opts.max_columns,
        );
        if selected.is_empty() && columns_truncated.is_none() {
            continue;
        }

        let columns: Vec<String> = selected.iter().map(|&i| cols[i].name.clone()).collect();
        let mut rows = Vec::new();
        let mut has_more_rows = false;

        if !selected.is_empty() {
            let qualified_table = format!(
                "{}.{}",
                quote_duckdb_ident(&schema_name),
                quote_duckdb_ident(&table_name)
            );
            let select_list = selected
                .iter()
                .map(|&i| {
                    let q = quote_duckdb_ident(&cols[i].name);
                    if is_duckdb_blob_type(&cols[i].data_type) {
                        q
                    } else {
                        format!("CAST({q} AS VARCHAR)")
                    }
                })
                .collect::<Vec<_>>()
                .join(", ");
            let sql = format!("SELECT {select_list} FROM {qualified_table} LIMIT {fetch_limit}");
            let mut stmt = conn.prepare(&sql)?;
            let mut query_rows = stmt.query([])?;
            while let Some(row) = query_rows.next()? {
                if cancel.load(Ordering::Relaxed) {
                    break;
                }
                if rows.len() >= opts.rows {
                    has_more_rows = true;
                    break;
                }
                let mut cells = Vec::with_capacity(selected.len());
                for (pos, &col_idx) in selected.iter().enumerate() {
                    let val = row.get_ref(pos)?;
                    let cell = if is_duckdb_blob_type(&cols[col_idx].data_type) {
                        match val {
                            ValueRef::Null => None,
                            ValueRef::Blob(bytes) => {
                                Some(crate::head::format_binary_cell(bytes, opts.binary_as_utf8))
                            }
                            ValueRef::Text(bytes) => {
                                Some(String::from_utf8_lossy(bytes).into_owned())
                            }
                            other => Some(format!("{other:?}")),
                        }
                    } else {
                        match val {
                            ValueRef::Null => None,
                            ValueRef::Text(bytes) => {
                                Some(String::from_utf8_lossy(bytes).into_owned())
                            }
                            ValueRef::Blob(bytes) => {
                                Some(crate::head::format_binary_cell(bytes, opts.binary_as_utf8))
                            }
                            ValueRef::Boolean(b) => Some(b.to_string()),
                            ValueRef::TinyInt(v) => Some(v.to_string()),
                            ValueRef::SmallInt(v) => Some(v.to_string()),
                            ValueRef::Int(v) => Some(v.to_string()),
                            ValueRef::BigInt(v) => Some(v.to_string()),
                            ValueRef::HugeInt(v) => Some(v.to_string()),
                            ValueRef::UTinyInt(v) => Some(v.to_string()),
                            ValueRef::USmallInt(v) => Some(v.to_string()),
                            ValueRef::UInt(v) => Some(v.to_string()),
                            ValueRef::UBigInt(v) => Some(v.to_string()),
                            ValueRef::Float(f) => Some(f.to_string()),
                            ValueRef::Double(f) => Some(f.to_string()),
                            ValueRef::Decimal(d) => Some(d.to_string()),
                            other => Some(format!("{other:?}")),
                        }
                    };
                    cells.push(cell);
                }
                rows.push(cells);
            }
        }

        let effective_total = total_rows.or(if !has_more_rows && !selected.is_empty() {
            Some(rows.len() as u64)
        } else {
            None
        });
        out.push(crate::head::HeadTable {
            name: Some(table_label),
            object_type: Some("table".to_owned()),
            total_rows: effective_total,
            columns,
            columns_truncated,
            rows,
            has_more_rows,
        });
    }

    Ok(out)
}
