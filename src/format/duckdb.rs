//! Read-only DuckDB database search adapter (`.duckdb`, `.ddb`, and magic-sniffed `.db`).

use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use duckdb::types::ValueRef;
use duckdb::{AccessMode, Config, Connection};

use crate::error::DripError;
use crate::format::FileSearchOptions;
use crate::matcher::{FieldPredicate, Matcher, SearchQuery};
use crate::model::{FileStats, MatchKind, MatchSpan, SearchEvent};
use crate::text::column_allowed;

struct DuckDbCol {
    name: String,
    data_type: String,
}

fn quote_duckdb_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

fn is_duckdb_text_type(data_type: &str) -> bool {
    let upper = data_type.to_ascii_uppercase();
    upper.contains("CHAR") || upper == "TEXT" || upper == "STRING"
}

fn is_duckdb_variant_type(data_type: &str) -> bool {
    data_type.eq_ignore_ascii_case("VARIANT")
}

fn is_duckdb_binary_type(data_type: &str) -> bool {
    let upper = data_type.to_ascii_uppercase();
    matches!(
        upper.as_str(),
        "BLOB" | "BYTEA" | "BINARY" | "VARBINARY" | "BIT" | "GEOMETRY"
    ) || upper.contains("BLOB")
        || upper.contains("BINARY")
}

fn is_variant_text_like(variant_type: &str) -> bool {
    let upper = variant_type.to_ascii_uppercase();
    matches!(upper.as_str(), "VARCHAR" | "CHAR" | "TEXT" | "STRING")
        || upper.starts_with("OBJECT")
        || upper.starts_with("ARRAY")
}

fn matches_i64_pred(pred: &FieldPredicate, v: i64) -> Option<String> {
    let matched = pred.value_i64() == Some(v)
        || (v >= 0 && pred.value_u64() == Some(v as u64))
        || pred.value_f64().is_some_and(|f| f == v as f64);
    matched.then(|| v.to_string())
}

fn matches_u64_pred(pred: &FieldPredicate, v: u64) -> Option<String> {
    let matched = pred.value_u64() == Some(v)
        || i64::try_from(v)
            .ok()
            .is_some_and(|iv| pred.value_i64() == Some(iv))
        || pred.value_f64().is_some_and(|f| f == v as f64);
    matched.then(|| v.to_string())
}

fn matches_duckdb_value(pred: &FieldPredicate, val: ValueRef<'_>) -> Option<String> {
    match val {
        ValueRef::Text(bytes) => {
            let s = String::from_utf8_lossy(bytes);
            pred.matches_text_cell(&s).then(|| s.into_owned())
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
        ValueRef::Float(f) => (f.is_finite()
            && pred.value_f64().is_some_and(|t| f == (t as f32)))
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

/// Search all base tables in a DuckDB database read-only, emitting `table: Some(...)` coordinates.
pub(crate) fn search_duckdb_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let config = Config::default()
        .access_mode(AccessMode::ReadOnly)?
        .threads(1)?
        .enable_autoload_extension(false)?;
    let conn = Connection::open_with_flags(path, config)?;
    let _ = conn.execute_batch("SET enable_external_access = false;");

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

    for (schema_name, table_name) in tables {
        if cancel.load(Ordering::Relaxed)
            || opts
                .max_count
                .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }

        let table_label = if schema_name == "main" {
            table_name.clone()
        } else {
            format!("{schema_name}.{table_name}")
        };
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

        match query {
            SearchQuery::Pattern(matcher) => {
                search_duckdb_table_pattern(
                    path,
                    &conn,
                    &table_label,
                    &qualified_table,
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
                search_duckdb_table_where(
                    path,
                    &conn,
                    &table_label,
                    &qualified_table,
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
fn search_duckdb_table_pattern(
    path: &Path,
    conn: &Connection,
    table_label: &str,
    qualified_table: &str,
    cols: &[DuckDbCol],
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
        let spans = matcher.find_spans(table_label);
        if !spans.is_empty() {
            stats.metadata_matches += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                table: Some(table_label.to_owned()),
                kind: MatchKind::Metadata {
                    key: "table".to_owned(),
                    value: table_label.to_owned(),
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

    let selected: Vec<&DuckDbCol> = cols
        .iter()
        .filter(|c| {
            column_allowed(&c.name, &opts.columns)
                && if opts.all_types {
                    !is_duckdb_binary_type(&c.data_type)
                } else {
                    is_duckdb_text_type(&c.data_type) || is_duckdb_variant_type(&c.data_type)
                }
        })
        .collect();
    if selected.is_empty() {
        return Ok(());
    }
    stats.columns_scanned += selected.len();

    let mut select_exprs = Vec::with_capacity(selected.len() * 2);
    let mut col_slots: Vec<(&str, usize, Option<usize>)> = Vec::with_capacity(selected.len());
    for col in &selected {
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
        } else if is_duckdb_text_type(&col.data_type) {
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
            let ValueRef::Text(bytes) = row.get_ref(val_slot)? else {
                continue;
            };
            let val = String::from_utf8_lossy(bytes);
            let spans = matcher.find_spans(&val);
            if !spans.is_empty() {
                stats.value_matches += 1;
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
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
        stats.rows_scanned += 1;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn search_duckdb_table_where(
    path: &Path,
    conn: &Connection,
    table_label: &str,
    qualified_table: &str,
    cols: &[DuckDbCol],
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
                if let Some(val) = matches_duckdb_value(pred, row.get_ref(pos)?) {
                    stats.value_matches += 1;
                    let len = val.len();
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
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
                    if let Some(val) = matches_duckdb_value(pred, row.get_ref(pos)?) {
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
        stats.rows_scanned += 1;
    }

    Ok(())
}
