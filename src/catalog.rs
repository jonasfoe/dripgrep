//! Metadata-fast schema catalog discovery and formatting for `dripgrep --catalog`.

use std::collections::HashMap;
use std::io::{self, Write};
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use serde::Serialize;

use crate::SearchConfig;
use crate::error::DripError;
use crate::format::SearchScope;
use crate::model::{DiscoveryStats, Format, MatchKind, SearchEvent, WarningCode, format_event_path};
use crate::output::{
    ANSI_PATH, ANSI_RESET, ANSI_TABLE, ANSI_TAG, ANSI_WARN, OutputFormat,
    format_column_path, write_styled, write_type_parens,
};
use crate::search_paths_internal;

/// Column entry within a cataloged table or file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CatalogColumn {
    pub column: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field_path: Option<String>,
    pub data_type: String,
}

/// Table, sheet, dataset group, or unnamed single-file schema within a [`CatalogEntry`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CatalogTable {
    pub name: Option<String>,
    pub object_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rows: Option<u64>,
    pub columns: Vec<CatalogColumn>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns_truncated: Option<usize>,
}

/// Catalog summary for a single data file or archive member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CatalogEntry {
    pub path: PathBuf,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub archive_path: Vec<String>,
    pub format: Format,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<u64>,
    pub tables: Vec<CatalogTable>,
}

/// Streaming NDJSON event emitted in `--catalog` mode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum CatalogEvent {
    Catalog(CatalogEntry),
    Warning {
        path: PathBuf,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        archive_path: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<WarningCode>,
        message: String,
    },
}

/// Aggregate summary returned by [`catalog_paths_cancellable`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CatalogSummary {
    pub files_cataloged: u64,
    pub warnings: u64,
    pub discovery: DiscoveryStats,
}

struct PendingCatalog {
    path: PathBuf,
    archive_path: Vec<String>,
    format: Format,
    tables: Vec<CatalogTable>,
    matched_tables: Vec<bool>,
    table_indices: HashMap<Option<String>, usize>,
}

impl PendingCatalog {
    fn new(path: PathBuf, archive_path: Vec<String>, format: Format) -> Self {
        Self {
            path,
            archive_path,
            format,
            tables: Vec::new(),
            matched_tables: Vec::new(),
            table_indices: HashMap::new(),
        }
    }

    fn ensure_table_idx(
        &mut self,
        name: Option<String>,
        object_type: Option<String>,
        rows: Option<u64>,
    ) -> usize {
        if let Some(&idx) = self.table_indices.get(&name) {
            let tbl = &mut self.tables[idx];
            if tbl.object_type.is_none() && object_type.is_some() {
                tbl.object_type = object_type;
            }
            if tbl.rows.is_none() && rows.is_some() {
                tbl.rows = rows;
            }
            return idx;
        }
        let idx = self.tables.len();
        self.table_indices.insert(name.clone(), idx);
        self.tables.push(CatalogTable {
            name,
            object_type,
            rows,
            columns: Vec::new(),
            columns_truncated: None,
        });
        self.matched_tables.push(false);
        idx
    }
}

/// Discover and catalog structured data files without scanning row values.
///
/// Honors format filters (`-t`/`-T`, `--no-text`), archive flags (`-z`, `--no-archives`),
/// `--respect-gitignore`, `-c`/`--icolumn`, `--max-field-depth`, and password config.
/// `config.max_count` acts as an optional per-table column cap in catalog mode rather than
/// truncating tables.
pub fn catalog_paths(
    config: &SearchConfig,
    sink: &mut dyn FnMut(CatalogEvent),
) -> Result<CatalogSummary, DripError> {
    let cancel = Arc::new(AtomicBool::new(false));
    catalog_paths_cancellable(config, cancel, &mut |ev| {
        sink(ev);
        ControlFlow::Continue(())
    })
}

/// Cancellable variant of [`catalog_paths`].
pub fn catalog_paths_cancellable(
    config: &SearchConfig,
    cancel: Arc<AtomicBool>,
    sink: &mut dyn FnMut(CatalogEvent) -> ControlFlow<()>,
) -> Result<CatalogSummary, DripError> {
    let mut inner = config.clone();
    inner.pattern = String::new();
    inner.patterns.clear();
    inner.where_clauses.clear();
    let col_filter = crate::matcher::ColumnFilter::new(&config.columns, &config.icolumns)?;
    let tables_only = config.scope.tables && !config.scope.schema;
    let has_col_filter = !col_filter.is_empty();
    inner.scope = if tables_only && !has_col_filter {
        SearchScope::tables_only()
    } else {
        SearchScope::schema_only()
    };
    if has_col_filter {
        // Filter columns in the catalog collector instead of inside adapters so
        // multi-table adapters still emit table `object_type` and `rows` metadata.
        inner.columns.clear();
        inner.icolumns.clear();
    }
    let max_cols_per_table = config.max_count.map(|n| n as usize);
    inner.max_count = None;

    let has_table_filter = !config.tables.is_empty();
    let mut summary = CatalogSummary::default();
    let mut pending: Option<PendingCatalog> = None;

    let inner_summary = search_paths_internal(&inner, true, cancel, &mut |event| match event {
        SearchEvent::Begin {
            path,
            archive_path,
            format,
        } => {
            pending = Some(PendingCatalog::new(path, archive_path, format));
            ControlFlow::Continue(())
        }
        SearchEvent::Match { table, kind, .. } => {
            if let Some(cur) = pending.as_mut() {
                match kind {
                    MatchKind::Table {
                        object_type, rows, ..
                    } => {
                        cur.ensure_table_idx(table, Some(object_type), rows);
                    }
                    MatchKind::Schema {
                        column,
                        field_path,
                        data_type,
                        ..
                    } => {
                        if has_col_filter {
                            let full_path = format_column_path(&column, field_path.as_deref());
                            if !col_filter.matches_path(full_path.as_ref()) {
                                return ControlFlow::Continue(());
                            }
                        }
                        let idx = cur.ensure_table_idx(table, None, None);
                        cur.matched_tables[idx] = true;
                        if !tables_only {
                            let tbl = &mut cur.tables[idx];
                            if let Some(limit) = max_cols_per_table
                                && tbl.columns.len() >= limit
                            {
                                *tbl.columns_truncated.get_or_insert(0) += 1;
                            } else {
                                tbl.columns.push(CatalogColumn {
                                    column,
                                    field_path,
                                    data_type,
                                });
                            }
                        }
                    }
                    MatchKind::Value { .. } | MatchKind::Metadata { .. } => {}
                }
            }
            ControlFlow::Continue(())
        }
        SearchEvent::Warning {
            path,
            archive_path,
            code,
            message,
        } => {
            // Fatal per-file warnings emit no `End` event and the next `Begin`
            // replaces `pending`, so keep `pending` intact for non-fatal in-scan
            // warnings (e.g. `depth_truncated` or a broken virtual table).
            summary.warnings += 1;
            sink(CatalogEvent::Warning {
                path,
                archive_path,
                code,
                message,
            })
        }
        SearchEvent::End { stats, .. } => {
            let Some(mut cur) = pending.take() else {
                return ControlFlow::Continue(());
            };
            if has_col_filter {
                cur.tables = cur
                    .tables
                    .into_iter()
                    .zip(cur.matched_tables)
                    .filter_map(|(tbl, matched)| matched.then_some(tbl))
                    .collect();
                if cur.tables.is_empty() {
                    return ControlFlow::Continue(());
                }
            } else if has_table_filter && cur.tables.is_empty() {
                return ControlFlow::Continue(());
            } else if cur.tables.is_empty() {
                cur.tables.push(CatalogTable {
                    name: None,
                    object_type: None,
                    rows: stats.rows_total,
                    columns: Vec::new(),
                    columns_truncated: None,
                });
            }
            if cur.tables.len() == 1
                && cur.tables[0].name.is_none()
                && cur.tables[0].rows.is_none()
            {
                cur.tables[0].rows = stats.rows_total;
            }

            let size_bytes = if cur.archive_path.is_empty() {
                std::fs::metadata(&cur.path).ok().map(|m| m.len())
            } else {
                None
            };
            summary.files_cataloged += 1;
            sink(CatalogEvent::Catalog(CatalogEntry {
                path: cur.path,
                archive_path: cur.archive_path,
                format: cur.format,
                size_bytes,
                tables: cur.tables,
            }))
        }
    })?;

    summary.discovery = inner_summary.discovery;
    Ok(summary)
}

/// Format [`CatalogEvent`]s to stdout/stderr matching `dripgrep`'s three output modes:
/// TTY (`--heading`), piped (`--no-heading`), and NDJSON (`--json`).
pub struct CatalogPrinter<W: Write, E: Write> {
    format: OutputFormat,
    out: W,
    err: E,
    heading: bool,
    color_out: bool,
    color_err: bool,
    any_entry_printed: bool,
}

impl<W: Write, E: Write> CatalogPrinter<W, E> {
    pub fn new(format: OutputFormat, out: W, err: E) -> Self {
        Self {
            format,
            out,
            err,
            heading: true,
            color_out: false,
            color_err: false,
            any_entry_printed: false,
        }
    }

    pub fn with_heading(mut self, heading: bool) -> Self {
        self.heading = heading;
        self
    }

    pub fn with_color_streams(mut self, color_out: bool, color_err: bool) -> Self {
        self.color_out = color_out;
        self.color_err = color_err;
        self
    }

    pub fn write_event(&mut self, event: &CatalogEvent) -> io::Result<()> {
        match self.format {
            OutputFormat::Json => {
                serde_json::to_writer(&mut self.out, event).map_err(io::Error::other)?;
                self.out.write_all(b"\n")
            }
            OutputFormat::Human => self.write_human(event),
        }
    }

    pub fn flush(&mut self) -> io::Result<()> {
        self.out.flush()?;
        self.err.flush()
    }

    fn write_human(&mut self, event: &CatalogEvent) -> io::Result<()> {
        match event {
            CatalogEvent::Catalog(entry) => {
                let display_path = format_event_path(&entry.path, &entry.archive_path);
                if self.heading {
                    self.write_heading_entry(&display_path, entry)
                } else {
                    self.write_compact_entry(&display_path, entry)
                }
            }
            CatalogEvent::Warning {
                path,
                archive_path,
                message,
                ..
            } => {
                let display_path = format_event_path(path, archive_path);
                write_styled(&mut self.err, "warning:", ANSI_WARN, self.color_err)?;
                writeln!(self.err, " {display_path}: {message}")
            }
        }
    }

    fn write_heading_entry(&mut self, display_path: &str, entry: &CatalogEntry) -> io::Result<()> {
        if self.any_entry_printed {
            writeln!(self.out)?;
        }
        self.any_entry_printed = true;
        let color = self.color_out;
        let single_unnamed = entry.tables.len() == 1 && entry.tables[0].name.is_none();

        write_styled(&mut self.out, display_path, ANSI_PATH, color)?;
        let mut meta = vec![entry.format.id().to_owned()];
        if let Some(size) = entry.size_bytes {
            meta.push(format_bytes(size));
        }
        if single_unnamed && let Some(rows) = entry.tables[0].rows {
            meta.push(format_rows(rows, true));
        }
        write!(self.out, " ")?;
        write_meta_brackets(&mut self.out, &meta.join(", "), color)?;
        writeln!(self.out)?;

        if single_unnamed {
            let tbl = &entry.tables[0];
            if !tbl.columns.is_empty() || tbl.columns_truncated.is_some() {
                self.out.write_all(b"  ")?;
                write_columns(&mut self.out, &tbl.columns, tbl.columns_truncated, color)?;
                writeln!(self.out)?;
            }
        } else {
            for tbl in &entry.tables {
                self.out.write_all(b"  ")?;
                let obj = tbl.object_type.as_deref().unwrap_or("table");
                write_styled(&mut self.out, &format!("[{obj}]"), ANSI_TAG, color)?;
                if let Some(name) = tbl.name.as_deref() {
                    self.out.write_all(b" ")?;
                    write_styled(&mut self.out, name, ANSI_TABLE, color)?;
                }
                if let Some(rows) = tbl.rows {
                    self.out.write_all(b" ")?;
                    write_type_parens(&mut self.out, &format_rows(rows, true), color)?;
                }
                if !tbl.columns.is_empty() || tbl.columns_truncated.is_some() {
                    self.out.write_all(b": ")?;
                    write_columns(&mut self.out, &tbl.columns, tbl.columns_truncated, color)?;
                }
                writeln!(self.out)?;
            }
        }
        Ok(())
    }

    fn write_compact_entry(&mut self, display_path: &str, entry: &CatalogEntry) -> io::Result<()> {
        let color = self.color_out;
        let single_unnamed = entry.tables.len() == 1 && entry.tables[0].name.is_none();

        if single_unnamed {
            let tbl = &entry.tables[0];
            write_styled(&mut self.out, display_path, ANSI_PATH, color)?;
            let mut meta = vec![entry.format.id().to_owned()];
            if let Some(size) = entry.size_bytes {
                meta.push(format_bytes(size));
            }
            if let Some(rows) = tbl.rows {
                meta.push(format_rows(rows, false));
            }
            self.out.write_all(b":")?;
            write_meta_brackets(&mut self.out, &meta.join(", "), color)?;
            if !tbl.columns.is_empty() || tbl.columns_truncated.is_some() {
                self.out.write_all(b":")?;
                write_columns(&mut self.out, &tbl.columns, tbl.columns_truncated, color)?;
            }
            writeln!(self.out)?;
        } else {
            for tbl in &entry.tables {
                write_styled(&mut self.out, display_path, ANSI_PATH, color)?;
                self.out.write_all(b":")?;
                if let Some(name) = tbl.name.as_deref() {
                    write_styled(&mut self.out, name, ANSI_TABLE, color)?;
                    self.out.write_all(b":")?;
                }
                let obj = tbl.object_type.as_deref().unwrap_or("table");
                let mut meta = vec![obj.to_owned(), entry.format.id().to_owned()];
                if let Some(size) = entry.size_bytes {
                    meta.push(format_bytes(size));
                }
                if let Some(rows) = tbl.rows {
                    meta.push(format_rows(rows, false));
                }
                write_meta_brackets(&mut self.out, &meta.join(", "), color)?;
                if !tbl.columns.is_empty() || tbl.columns_truncated.is_some() {
                    self.out.write_all(b":")?;
                    write_columns(&mut self.out, &tbl.columns, tbl.columns_truncated, color)?;
                }
                writeln!(self.out)?;
            }
        }
        Ok(())
    }
}

fn write_meta_brackets<W: Write>(out: &mut W, text: &str, color: bool) -> io::Result<()> {
    if color {
        write!(out, "{ANSI_TAG}[{text}]{ANSI_RESET}")
    } else {
        write!(out, "[{text}]")
    }
}

fn write_columns<W: Write>(
    out: &mut W,
    columns: &[CatalogColumn],
    truncated: Option<usize>,
    color: bool,
) -> io::Result<()> {
    for (idx, col) in columns.iter().enumerate() {
        if idx > 0 {
            out.write_all(b", ")?;
        }
        let path = format_column_path(&col.column, col.field_path.as_deref());
        out.write_all(path.as_bytes())?;
        out.write_all(b" ")?;
        write_type_parens(out, &col.data_type, color)?;
    }
    if let Some(more) = truncated
        && more > 0
    {
        if !columns.is_empty() {
            out.write_all(b", ")?;
        }
        write!(out, "... (+{more} more)")?;
    }
    Ok(())
}

/// Format a byte count into a short human-readable string (`B`, `KB`, `MB`, `GB`).
pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let b = bytes as f64;
    if bytes < 1024 {
        format!("{bytes} B")
    } else if b < MB {
        format!("{:.1} KB", b / KB)
    } else if b < GB {
        format!("{:.1} MB", b / MB)
    } else {
        format!("{:.1} GB", b / GB)
    }
}

fn format_rows(rows: u64, with_commas: bool) -> String {
    let label = if rows == 1 { "row" } else { "rows" };
    if with_commas {
        format!("{} {label}", format_with_commas(rows))
    } else {
        format!("{rows} {label}")
    }
}

pub(crate) fn format_with_commas(n: u64) -> String {
    let s = n.to_string();
    let len = s.len();
    if len <= 3 {
        return s;
    }
    let mut out = String::with_capacity(len + (len - 1) / 3);
    for (i, ch) in s.chars().enumerate() {
        if i > 0 && (len - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(ch);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn format_bytes_and_commas() {
        assert_eq!(format_bytes(512), "512 B");
        assert_eq!(format_bytes(1024), "1.0 KB");
        assert_eq!(format_bytes(18_636), "18.2 KB");
        assert_eq!(format_bytes(42 * 1024 * 1024), "42.0 MB");
        assert_eq!(format_with_commas(0), "0");
        assert_eq!(format_with_commas(999), "999");
        assert_eq!(format_with_commas(1250), "1,250");
        assert_eq!(format_with_commas(1_204_000), "1,204,000");
    }

    #[test]
    fn heading_and_compact_formatting() {
        let single = CatalogEvent::Catalog(CatalogEntry {
            path: PathBuf::from("data/sample.parquet"),
            archive_path: Vec::new(),
            format: Format::Parquet,
            size_bytes: Some(18_636),
            tables: vec![CatalogTable {
                name: None,
                object_type: None,
                rows: Some(1250),
                columns: vec![
                    CatalogColumn {
                        column: "date".to_owned(),
                        field_path: None,
                        data_type: "Timestamp(ns)".to_owned(),
                    },
                    CatalogColumn {
                        column: "ticker".to_owned(),
                        field_path: None,
                        data_type: "Utf8".to_owned(),
                    },
                ],
                columns_truncated: Some(3),
            }],
        });
        let multi = CatalogEvent::Catalog(CatalogEntry {
            path: PathBuf::from("data/warehouse.duckdb"),
            archive_path: Vec::new(),
            format: Format::DuckDb,
            size_bytes: Some(42 * 1024 * 1024),
            tables: vec![
                CatalogTable {
                    name: Some("orders".to_owned()),
                    object_type: Some("table".to_owned()),
                    rows: Some(85_210),
                    columns: vec![CatalogColumn {
                        column: "order_id".to_owned(),
                        field_path: None,
                        data_type: "Int64".to_owned(),
                    }],
                    columns_truncated: None,
                },
                CatalogTable {
                    name: Some("events".to_owned()),
                    object_type: Some("table".to_owned()),
                    rows: None,
                    columns: Vec::new(),
                    columns_truncated: None,
                },
            ],
        });

        let mut head_out = Vec::new();
        let mut head_err = Vec::new();
        let mut head = CatalogPrinter::new(OutputFormat::Human, &mut head_out, &mut head_err)
            .with_heading(true);
        head.write_event(&single).unwrap();
        head.write_event(&multi).unwrap();
        assert_eq!(
            String::from_utf8(head_out).unwrap(),
            "data/sample.parquet [parquet, 18.2 KB, 1,250 rows]\n  date (Timestamp(ns)), ticker (Utf8), ... (+3 more)\n\ndata/warehouse.duckdb [duckdb, 42.0 MB]\n  [table] orders (85,210 rows): order_id (Int64)\n  [table] events\n"
        );

        let mut pipe_out = Vec::new();
        let mut pipe_err = Vec::new();
        let mut pipe = CatalogPrinter::new(OutputFormat::Human, &mut pipe_out, &mut pipe_err)
            .with_heading(false);
        pipe.write_event(&single).unwrap();
        pipe.write_event(&multi).unwrap();
        assert_eq!(
            String::from_utf8(pipe_out).unwrap(),
            "data/sample.parquet:[parquet, 18.2 KB, 1250 rows]:date (Timestamp(ns)), ticker (Utf8), ... (+3 more)\ndata/warehouse.duckdb:orders:[table, duckdb, 42.0 MB, 85210 rows]:order_id (Int64)\ndata/warehouse.duckdb:events:[table, duckdb, 42.0 MB]\n"
        );
    }
}
