//! Bounded row-preview (`dripgrep --head`) discovery, extraction helpers, and formatting.

use std::borrow::Cow;
use std::collections::HashSet;
use std::io::{self, Write};
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};

use arrow_array::cast::AsArray;
use arrow_array::{Array, RecordBatch};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{ArrowError, DataType};
use serde::Serialize;

use crate::catalog::{format_bytes, format_with_commas};
use crate::credentials::{CredentialTarget, PasswordConfig, PasswordStore};
use crate::error::DripError;
use crate::format::archive::{
    ArchiveOptions, DEFAULT_MAX_ARCHIVE_DEPTH, DEFAULT_MAX_ARCHIVE_MEMBER_SIZE,
    DEFAULT_MAX_CONCURRENT_TEMP_BYTES, TempSpillBudget, head_archive_cancellable,
};
use crate::format::head_file_cancellable;
use crate::matcher::{ColumnFilter, TableFilter};
use crate::model::{DiscoveryStats, Format, WarningCode, format_event_path};
use crate::output::{
    ANSI_PATH, ANSI_RESET, ANSI_TABLE, ANSI_TAG, ANSI_TYPE, ANSI_WARN, OutputFormat, write_styled,
};
use crate::scheduler::{EngineBudget, effective_threads};
use crate::walk::{
    DiscoveredItem, TargetKind, WalkOptions, discover_items_streaming_with_stats,
    discover_items_with_stats,
};

/// Default number of preview rows returned per table when `-m` / `limit` is omitted.
pub const DEFAULT_HEAD_ROWS: usize = 5;
/// Maximum display characters per cell in TTY `--heading` mode.
const TTY_MAX_CELL_CHARS: usize = 60;

/// High-level configuration for running a `--head` preview across files and directories.
#[derive(Debug, Clone)]
pub struct HeadConfig {
    /// Paths to preview (files and/or directories).
    pub paths: Vec<PathBuf>,
    /// Directory traversal and format filtering options.
    pub walk: WalkOptions,
    /// Optional case-sensitive column path/glob filters (empty = all).
    pub columns: Vec<String>,
    /// Optional case-insensitive column path/glob filters (empty = all).
    pub icolumns: Vec<String>,
    /// Optional case-insensitive table/sheet/group glob filters (empty = all).
    pub tables: Vec<String>,
    /// Maximum preview rows per table.
    pub rows: usize,
    /// Optional cap on displayed columns per table (`None` = all).
    pub max_columns: Option<usize>,
    /// Render valid UTF-8 binary/BLOB cells as text instead of `<binary N B>`.
    pub binary_as_utf8: bool,
    /// Maximum decompressed/extracted bytes per archive member (`None` = 512 MiB; `Some(0)` = unlimited).
    pub max_archive_member_size: Option<u64>,
    /// Maximum nested archive-in-archive recursion depth (`None` = default 1).
    pub max_archive_depth: Option<usize>,
    /// Password rules, password files, env vars, and opt-in defaults for encrypted files/archives.
    pub passwords: PasswordConfig,
    /// When `true`, emit entries in deterministic sorted path order (`--sort path`).
    pub sort_by_path: bool,
}

impl HeadConfig {
    /// Create a default configuration previewing the first [`DEFAULT_HEAD_ROWS`] rows of `paths`.
    pub fn new(paths: Vec<PathBuf>) -> Self {
        Self {
            paths,
            walk: WalkOptions::default(),
            columns: Vec::new(),
            icolumns: Vec::new(),
            tables: Vec::new(),
            rows: DEFAULT_HEAD_ROWS,
            max_columns: None,
            binary_as_utf8: false,
            max_archive_member_size: None,
            max_archive_depth: None,
            passwords: PasswordConfig::default(),
            sort_by_path: false,
        }
    }
}

/// Preview rows for a single table, sheet, dataset, or unnamed single-table file.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HeadTable {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_rows: Option<u64>,
    pub columns: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub columns_truncated: Option<usize>,
    pub rows: Vec<Vec<Option<String>>>,
    pub has_more_rows: bool,
}

/// Preview payload for a single data file or archive member.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct HeadEntry {
    pub path: PathBuf,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub archive_path: Vec<String>,
    pub format: Format,
    pub tables: Vec<HeadTable>,
}

/// Streaming NDJSON event emitted in `--head` mode.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum HeadEvent {
    Head(HeadEntry),
    Warning {
        path: PathBuf,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        archive_path: Vec<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        code: Option<WarningCode>,
        message: String,
    },
}

/// Aggregate summary returned by [`head_paths`] and [`head_paths_cancellable`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HeadSummary {
    pub files_sampled: u64,
    pub warnings: u64,
    pub discovery: DiscoveryStats,
}

/// Compiled per-file options passed to format-specific `head_*` adapters.
#[derive(Clone)]
pub(crate) struct HeadFileOptions {
    pub(crate) rows: usize,
    pub(crate) max_columns: Option<usize>,
    pub(crate) binary_as_utf8: bool,
    pub(crate) col_filter: ColumnFilter,
    pub(crate) table_filter: TableFilter,
    pub(crate) passwords: Option<Arc<PasswordStore>>,
}

impl HeadFileOptions {
    pub(crate) fn password_candidates(&self, target: CredentialTarget<'_>) -> Vec<String> {
        self.passwords
            .as_ref()
            .map(|store| store.candidates(target))
            .unwrap_or_default()
    }
}

/// Filter and optionally cap column indices in natural table order.
///
/// Returns `(selected_indices, columns_truncated)` where `columns_truncated` is `Some(k)`
/// when `k` matching columns were omitted due to `max_columns`.
pub(crate) fn select_head_columns(
    names: &[&str],
    nested_flags: Option<&[bool]>,
    col_filter: &ColumnFilter,
    max_columns: Option<usize>,
) -> (Vec<usize>, Option<usize>) {
    let mut matched = Vec::with_capacity(names.len());
    for (idx, name) in names.iter().enumerate() {
        let is_nested = nested_flags
            .and_then(|flags| flags.get(idx))
            .copied()
            .unwrap_or(false);
        let ok = if is_nested {
            col_filter.may_match_container(name)
        } else {
            col_filter.matches_flat(name)
        };
        if ok {
            matched.push(idx);
        }
    }

    if let Some(limit) = max_columns
        && matched.len() > limit
    {
        let dropped = matched.len() - limit;
        matched.truncate(limit);
        (matched, Some(dropped))
    } else {
        (matched, None)
    }
}

/// Format raw binary / BLOB bytes for preview output.
pub(crate) fn format_binary_cell(bytes: &[u8], binary_as_utf8: bool) -> String {
    if binary_as_utf8 && let Ok(s) = std::str::from_utf8(bytes) {
        return s.to_owned();
    }
    format!("<binary {}>", format_bytes(bytes.len() as u64))
}

/// Escape tabs and line breaks so TSV rows stay strictly single-line.
pub(crate) fn escape_tsv_cell(s: &str) -> Cow<'_, str> {
    if !s.contains(['\t', '\n', '\r']) {
        return Cow::Borrowed(s);
    }
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\t' => out.push_str("\\t"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(ch),
        }
    }
    Cow::Owned(out)
}

/// Truncate `s` to at most `max_chars` Unicode scalar values, appending `…` when truncated.
pub(crate) fn truncate_preview_chars(s: &str, max_chars: usize) -> Cow<'_, str> {
    if let Some((byte_idx, _)) = s.char_indices().nth(max_chars) {
        Cow::Owned(format!("{}…", &s[..byte_idx]))
    } else {
        Cow::Borrowed(s)
    }
}

/// Format a human-readable row summary for TTY headings, piped headers, and MCP output.
pub(crate) fn format_row_summary(
    shown: usize,
    total_rows: Option<u64>,
    has_more_rows: bool,
) -> String {
    if let Some(total) = total_rows {
        if shown as u64 == total && !has_more_rows {
            if total == 1 {
                "1 row".to_owned()
            } else {
                format!("{} rows", format_with_commas(total))
            }
        } else {
            format!("showing {shown} of {} rows", format_with_commas(total))
        }
    } else if has_more_rows {
        format!("first {shown}+ rows")
    } else if shown == 1 {
        "1 row".to_owned()
    } else {
        format!("{shown} rows")
    }
}

/// Format a single cell from an Arrow `Array` into `Option<String>` (`None` = SQL/Arrow NULL).
pub(crate) fn format_arrow_cell(
    array: &dyn Array,
    row_idx: usize,
    binary_as_utf8: bool,
) -> Option<String> {
    if array.is_null(row_idx) {
        return None;
    }
    match array.data_type() {
        DataType::Binary => Some(format_binary_cell(
            array.as_binary::<i32>().value(row_idx),
            binary_as_utf8,
        )),
        DataType::LargeBinary => Some(format_binary_cell(
            array.as_binary::<i64>().value(row_idx),
            binary_as_utf8,
        )),
        DataType::BinaryView => Some(format_binary_cell(
            array.as_binary_view().value(row_idx),
            binary_as_utf8,
        )),
        DataType::FixedSizeBinary(_) => Some(format_binary_cell(
            array.as_fixed_size_binary().value(row_idx),
            binary_as_utf8,
        )),
        dt => match ArrayFormatter::try_new(array, &FormatOptions::default()) {
            Ok(formatter) => Some(formatter.value(row_idx).to_string()),
            Err(_) => Some(format!("<{dt}>")),
        },
    }
}

/// Drain up to `limit + 1` rows from an iterator of Arrow `RecordBatch`es.
pub(crate) type HeadRows = Vec<Vec<Option<String>>>;

pub(crate) fn record_batches_to_head_rows<I>(
    batches: I,
    limit: usize,
    binary_as_utf8: bool,
) -> Result<(HeadRows, bool), DripError>
where
    I: IntoIterator<Item = Result<RecordBatch, ArrowError>>,
{
    let mut rows = Vec::with_capacity(limit.min(64));
    let mut has_more = false;

    for batch_res in batches {
        let batch = batch_res?;
        let num_rows = batch.num_rows();
        if num_rows == 0 {
            continue;
        }
        if rows.len() >= limit {
            has_more = true;
            break;
        }

        let num_cols = batch.num_columns();
        let formatters: Vec<Option<ArrayFormatter<'_>>> = (0..num_cols)
            .map(|c| {
                let arr = batch.column(c);
                match arr.data_type() {
                    DataType::Binary
                    | DataType::LargeBinary
                    | DataType::BinaryView
                    | DataType::FixedSizeBinary(_) => None,
                    _ => ArrayFormatter::try_new(arr.as_ref(), &FormatOptions::default()).ok(),
                }
            })
            .collect();

        let take = (limit - rows.len()).min(num_rows);
        for row_idx in 0..take {
            let mut row = Vec::with_capacity(num_cols);
            for (c, formatter) in formatters.iter().enumerate() {
                let arr = batch.column(c).as_ref();
                if arr.is_null(row_idx) {
                    row.push(None);
                } else if let Some(fmt) = formatter {
                    row.push(Some(fmt.value(row_idx).to_string()));
                } else {
                    row.push(format_arrow_cell(arr, row_idx, binary_as_utf8));
                }
            }
            rows.push(row);
        }

        if take < num_rows {
            has_more = true;
            break;
        }
    }

    Ok((rows, has_more))
}

/// Preview the first rows of structured data files and archives.
pub fn head_paths(
    config: &HeadConfig,
    sink: &mut dyn FnMut(HeadEvent),
) -> Result<HeadSummary, DripError> {
    let cancel = Arc::new(AtomicBool::new(false));
    head_paths_cancellable(config, cancel, &mut |ev| {
        sink(ev);
        ControlFlow::Continue(())
    })
}

/// Cancellable variant of [`head_paths`].
pub fn head_paths_cancellable(
    config: &HeadConfig,
    cancel: Arc<AtomicBool>,
    sink: &mut dyn FnMut(HeadEvent) -> ControlFlow<()>,
) -> Result<HeadSummary, DripError> {
    crate::walk::validate_virtual_paths(&config.paths)?;
    crate::walk::validate_walk_options(&config.walk)?;
    let col_filter = ColumnFilter::new(&config.columns, &config.icolumns)?;
    let table_filter = TableFilter::new(&config.tables)?;
    let passwords = if config.passwords.rules.is_empty()
        && config.passwords.files.is_empty()
        && !config.passwords.try_default_passwords
        && !config.passwords.read_env
    {
        None
    } else {
        Some(Arc::new(PasswordStore::from_config(&config.passwords)?))
    };
    let file_opts = HeadFileOptions {
        rows: config.rows,
        max_columns: config.max_columns,
        binary_as_utf8: config.binary_as_utf8,
        col_filter,
        table_filter,
        passwords,
    };

    let archive_opts = ArchiveOptions {
        max_member_size: config
            .max_archive_member_size
            .unwrap_or(DEFAULT_MAX_ARCHIVE_MEMBER_SIZE),
        max_depth: config
            .max_archive_depth
            .unwrap_or(DEFAULT_MAX_ARCHIVE_DEPTH),
    };
    let engine_budget = EngineBudget::new(effective_threads(0));
    let spill_budget = TempSpillBudget::new(DEFAULT_MAX_CONCURRENT_TEMP_BYTES);

    let mut summary = HeadSummary::default();
    let walk_stats = Arc::new(Mutex::new(DiscoveryStats::default()));
    let mut handle_item = |item: DiscoveredItem,
                           seen_paths: &mut HashSet<(PathBuf, Option<Vec<String>>)>,
                           seen_warnings: &mut HashSet<(PathBuf, Option<WarningCode>, String)>|
     -> bool {
        if cancel.load(Ordering::Relaxed) {
            return true;
        }
        let target = match item {
            DiscoveredItem::Target(t) => t,
            DiscoveredItem::Warning(w) => {
                let key = (w.path.clone(), w.code, w.message.clone());
                if !seen_warnings.insert(key) {
                    return false;
                }
                summary.warnings += 1;
                if sink(HeadEvent::Warning {
                    path: w.path,
                    archive_path: Vec::new(),
                    code: w.code,
                    message: w.message,
                })
                .is_break()
                {
                    cancel.store(true, Ordering::Release);
                    return true;
                }
                return false;
            }
        };
        let dedup_key = (
            target.path.clone(),
            target.member_path().map(<[String]>::to_vec),
        );
        if !seen_paths.insert(dedup_key) {
            return false;
        }
        match target.kind {
            TargetKind::Data(format) => {
                match head_file_cancellable(&target.path, format, &file_opts, &cancel) {
                    Ok(tables) => {
                        if tables.is_empty() {
                            return false;
                        }
                        summary.files_sampled += 1;
                        summary.discovery.record_scanned(format);
                        if sink(HeadEvent::Head(HeadEntry {
                            path: target.path,
                            archive_path: Vec::new(),
                            format,
                            tables,
                        }))
                        .is_break()
                        {
                            cancel.store(true, Ordering::Release);
                            return true;
                        }
                    }
                    Err(err) => {
                        summary.warnings += 1;
                        if sink(HeadEvent::Warning {
                            path: target.path,
                            archive_path: Vec::new(),
                            code: err.warning_code(),
                            message: err.to_string(),
                        })
                        .is_break()
                        {
                            cancel.store(true, Ordering::Release);
                            return true;
                        }
                    }
                }
            }
            TargetKind::Archive {
                kind,
                explicit_file,
                member_path,
            } => {
                let mut stopped = false;
                head_archive_cancellable(
                    &target.path,
                    kind,
                    explicit_file,
                    member_path.as_deref(),
                    &config.walk,
                    &file_opts,
                    archive_opts,
                    &engine_budget,
                    &spill_budget,
                    &cancel,
                    &mut |ev| {
                        if stopped || cancel.load(Ordering::Relaxed) {
                            return;
                        }
                        match &ev {
                            HeadEvent::Head(entry) => {
                                summary.files_sampled += 1;
                                summary.discovery.record_scanned(entry.format);
                            }
                            HeadEvent::Warning { code, .. } => {
                                summary.warnings += 1;
                                if matches!(code, Some(WarningCode::CompressedArchiveSkipped)) {
                                    summary.discovery.skipped_compressed_members += 1;
                                }
                            }
                        }
                        if sink(ev).is_break() {
                            stopped = true;
                            cancel.store(true, Ordering::Release);
                        }
                    },
                );
                if stopped || cancel.load(Ordering::Relaxed) {
                    return true;
                }
            }
        }
        false
    };

    let mut seen_paths: HashSet<(PathBuf, Option<Vec<String>>)> = HashSet::new();
    let mut seen_warnings: HashSet<(PathBuf, Option<WarningCode>, String)> = HashSet::new();

    if config.sort_by_path {
        let mut local_stats = DiscoveryStats::default();
        let items = discover_items_with_stats(&config.paths, &config.walk, &mut local_stats);
        for item in items {
            if handle_item(item, &mut seen_paths, &mut seen_warnings) {
                break;
            }
        }
        summary.discovery.merge_skips(&local_stats);
    } else {
        let (tx, rx) = mpsc::sync_channel(64);
        let paths = config.paths.clone();
        let walk = config.walk.clone();
        let walk_cancel = Arc::clone(&cancel);
        let walk_stats_tx = Arc::clone(&walk_stats);

        std::thread::scope(|s| {
            s.spawn(move || {
                discover_items_streaming_with_stats(
                    &paths,
                    &walk,
                    2,
                    &walk_cancel,
                    tx,
                    walk_stats_tx,
                );
            });

            for item in rx {
                if handle_item(item, &mut seen_paths, &mut seen_warnings) {
                    break;
                }
            }
            // `rx` drops here before the scope joins the walker thread, unblocking any pending send.
        });

        if let Ok(guard) = walk_stats.lock() {
            summary.discovery.merge_skips(&guard);
        }
    }

    Ok(summary)
}

/// Format [`HeadEvent`]s to stdout/stderr matching `dripgrep`'s three output modes:
/// TTY aligned tables (`--heading`), piped TSV (`--no-heading`), and NDJSON (`--json`).
pub struct HeadPrinter<W: Write, E: Write> {
    format: OutputFormat,
    out: W,
    err: E,
    heading: bool,
    color_out: bool,
    color_err: bool,
    any_entry_printed: bool,
}

impl<W: Write, E: Write> HeadPrinter<W, E> {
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

    pub fn write_event(&mut self, event: &HeadEvent) -> io::Result<()> {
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

    fn write_human(&mut self, event: &HeadEvent) -> io::Result<()> {
        match event {
            HeadEvent::Head(entry) => {
                let display_path = format_event_path(&entry.path, &entry.archive_path);
                if self.heading {
                    self.write_heading_entry(&display_path, entry)
                } else {
                    self.write_tsv_entry(&display_path, entry)
                }
            }
            HeadEvent::Warning {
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

    fn write_heading_entry(&mut self, display_path: &str, entry: &HeadEntry) -> io::Result<()> {
        if self.any_entry_printed {
            writeln!(self.out)?;
        }
        self.any_entry_printed = true;
        let color = self.color_out;
        let single_unnamed = entry.tables.len() == 1 && entry.tables[0].name.is_none();

        if single_unnamed {
            let tbl = &entry.tables[0];
            let summary = format_row_summary(tbl.rows.len(), tbl.total_rows, tbl.has_more_rows);
            write_styled(&mut self.out, display_path, ANSI_PATH, color)?;
            write!(self.out, " ")?;
            write_styled(
                &mut self.out,
                &format!("[{}, {summary}]", entry.format.id()),
                ANSI_TAG,
                color,
            )?;
            writeln!(self.out)?;
            self.write_aligned_table(tbl, "  ", color)?;
        } else {
            write_styled(&mut self.out, display_path, ANSI_PATH, color)?;
            write!(self.out, " ")?;
            write_styled(
                &mut self.out,
                &format!("[{}]", entry.format.id()),
                ANSI_TAG,
                color,
            )?;
            writeln!(self.out)?;
            for (idx, tbl) in entry.tables.iter().enumerate() {
                if idx > 0 {
                    writeln!(self.out)?;
                }
                let obj = tbl.object_type.as_deref().unwrap_or("table");
                let summary = format_row_summary(tbl.rows.len(), tbl.total_rows, tbl.has_more_rows);
                self.out.write_all(b"  ")?;
                write_styled(&mut self.out, &format!("[{obj}]"), ANSI_TAG, color)?;
                if let Some(name) = tbl.name.as_deref() {
                    self.out.write_all(b" ")?;
                    write_styled(&mut self.out, name, ANSI_TABLE, color)?;
                }
                self.out.write_all(b" ")?;
                write_styled(&mut self.out, &format!("({summary})"), ANSI_TYPE, color)?;
                writeln!(self.out)?;
                self.write_aligned_table(tbl, "    ", color)?;
            }
        }
        Ok(())
    }

    fn write_aligned_table(
        &mut self,
        tbl: &HeadTable,
        indent: &str,
        color: bool,
    ) -> io::Result<()> {
        if tbl.columns.is_empty() && tbl.columns_truncated.is_none() {
            return Ok(());
        }

        let headers: Vec<String> = tbl
            .columns
            .iter()
            .map(|c| {
                let escaped = escape_tsv_cell(c);
                truncate_preview_chars(&escaped, TTY_MAX_CELL_CHARS).into_owned()
            })
            .collect();
        let mut widths: Vec<usize> = headers.iter().map(|h| h.chars().count()).collect();

        let rendered_rows: Vec<Vec<(String, bool)>> = tbl
            .rows
            .iter()
            .map(|row| {
                row.iter()
                    .enumerate()
                    .map(|(col_idx, cell)| {
                        let (text, is_null) = match cell {
                            Some(val) => {
                                let escaped = escape_tsv_cell(val);
                                (
                                    truncate_preview_chars(&escaped, TTY_MAX_CELL_CHARS)
                                        .into_owned(),
                                    false,
                                )
                            }
                            None => ("NULL".to_owned(), true),
                        };
                        if let Some(w) = widths.get_mut(col_idx) {
                            *w = (*w).max(text.chars().count());
                        }
                        (text, is_null)
                    })
                    .collect()
            })
            .collect();

        if !headers.is_empty() {
            self.out.write_all(indent.as_bytes())?;
            for (idx, h) in headers.iter().enumerate() {
                if idx > 0 {
                    self.out.write_all(b"  ")?;
                }
                let pad = if idx + 1 < headers.len() {
                    widths[idx].saturating_sub(h.chars().count())
                } else {
                    0
                };
                write_styled(&mut self.out, h, ANSI_TAG, color)?;
                for _ in 0..pad {
                    self.out.write_all(b" ")?;
                }
            }
            writeln!(self.out)?;

            for row in &rendered_rows {
                self.out.write_all(indent.as_bytes())?;
                for (idx, (text, is_null)) in row.iter().enumerate() {
                    if idx > 0 {
                        self.out.write_all(b"  ")?;
                    }
                    let pad = if idx + 1 < row.len() {
                        widths
                            .get(idx)
                            .copied()
                            .unwrap_or(0)
                            .saturating_sub(text.chars().count())
                    } else {
                        0
                    };
                    if *is_null && color {
                        write!(self.out, "{ANSI_TYPE}{text}{ANSI_RESET}")?;
                    } else {
                        self.out.write_all(text.as_bytes())?;
                    }
                    for _ in 0..pad {
                        self.out.write_all(b" ")?;
                    }
                }
                writeln!(self.out)?;
            }
        }

        if let Some(more) = tbl.columns_truncated {
            writeln!(self.out, "{indent}... (+{more} more columns)")?;
        }
        Ok(())
    }

    fn write_tsv_entry(&mut self, display_path: &str, entry: &HeadEntry) -> io::Result<()> {
        for tbl in &entry.tables {
            if self.any_entry_printed {
                writeln!(self.out)?;
            }
            self.any_entry_printed = true;

            let summary = format_row_summary(tbl.rows.len(), tbl.total_rows, tbl.has_more_rows);
            if let Some(name) = tbl.name.as_deref() {
                let obj = tbl.object_type.as_deref().unwrap_or("table");
                writeln!(
                    self.out,
                    "# {display_path}:{name} [{obj}, {}, {summary}]",
                    entry.format.id()
                )?;
            } else {
                writeln!(
                    self.out,
                    "# {display_path} [{}, {summary}]",
                    entry.format.id()
                )?;
            }

            for (idx, col) in tbl.columns.iter().enumerate() {
                if idx > 0 {
                    self.out.write_all(b"\t")?;
                }
                self.out.write_all(escape_tsv_cell(col).as_bytes())?;
            }
            if let Some(more) = tbl.columns_truncated {
                if !tbl.columns.is_empty() {
                    self.out.write_all(b"\t")?;
                }
                write!(self.out, "... (+{more} more)")?;
            }
            writeln!(self.out)?;

            for row in &tbl.rows {
                for (idx, cell) in row.iter().enumerate() {
                    if idx > 0 {
                        self.out.write_all(b"\t")?;
                    }
                    match cell {
                        Some(val) => self.out.write_all(escape_tsv_cell(val).as_bytes())?,
                        None => self.out.write_all(b"NULL")?,
                    }
                }
                writeln!(self.out)?;
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn table_and_column_selection_helpers() {
        let tf = TableFilter::new(&["user*".to_owned(), "Track".to_owned()]).unwrap();
        assert!(tf.matches_named("Users"));
        assert!(tf.matches_named("track"));
        assert!(!tf.matches_named("Orders"));
        assert!(!tf.allows_unnamed());

        let cf = ColumnFilter::new(&["address".to_owned(), "id".to_owned()], &[]).unwrap();
        let names = ["id", "name", "address", "email"];
        let nested = [false, false, true, false];
        let (sel, trunc) = select_head_columns(&names, Some(&nested), &cf, None);
        assert_eq!(sel, vec![0, 2]);
        assert_eq!(trunc, None);

        let all = ColumnFilter::default();
        let (sel2, trunc2) = select_head_columns(&names, None, &all, Some(2));
        assert_eq!(sel2, vec![0, 1]);
        assert_eq!(trunc2, Some(2));
    }

    #[test]
    fn row_summary_and_tsv_escaping() {
        assert_eq!(
            format_row_summary(5, Some(3503), true),
            "showing 5 of 3,503 rows"
        );
        assert_eq!(format_row_summary(1, Some(1), false), "1 row");
        assert_eq!(format_row_summary(3, Some(3), false), "3 rows");
        assert_eq!(format_row_summary(5, None, true), "first 5+ rows");
        assert_eq!(format_row_summary(2, None, false), "2 rows");
        assert_eq!(escape_tsv_cell("a\tb\nc\rd"), "a\\tb\\nc\\rd");
        assert_eq!(format_binary_cell(b"hello", true), "hello");
        assert_eq!(format_binary_cell(b"\xff\xfe", true), "<binary 2 B>");
        assert_eq!(format_binary_cell(b"hello", false), "<binary 5 B>");
    }

    #[test]
    fn printer_heading_tsv_and_json_modes() {
        let ev = HeadEvent::Head(HeadEntry {
            path: PathBuf::from("data.csv"),
            archive_path: Vec::new(),
            format: Format::Csv,
            tables: vec![HeadTable {
                name: None,
                object_type: None,
                total_rows: None,
                columns: vec!["id".to_owned(), "note".to_owned()],
                columns_truncated: Some(1),
                rows: vec![
                    vec![Some("1".to_owned()), Some("a\tb".to_owned())],
                    vec![Some("2".to_owned()), None],
                ],
                has_more_rows: true,
            }],
        });

        let mut heading_out = Vec::new();
        HeadPrinter::new(OutputFormat::Human, &mut heading_out, Vec::new())
            .with_heading(true)
            .write_event(&ev)
            .unwrap();
        let h = String::from_utf8(heading_out).unwrap();
        assert!(h.contains("data.csv [csv, first 2+ rows]"));
        assert!(h.contains("id  note"));
        assert!(h.contains("1   a\\tb"));
        assert!(h.contains("2   NULL"));
        assert!(h.contains("... (+1 more columns)"));

        let mut tsv_out = Vec::new();
        HeadPrinter::new(OutputFormat::Human, &mut tsv_out, Vec::new())
            .with_heading(false)
            .write_event(&ev)
            .unwrap();
        let t = String::from_utf8(tsv_out).unwrap();
        assert_eq!(
            t,
            "# data.csv [csv, first 2+ rows]\nid\tnote\t... (+1 more)\n1\ta\\tb\n2\tNULL\n"
        );

        let mut json_out = Vec::new();
        HeadPrinter::new(OutputFormat::Json, &mut json_out, Vec::new())
            .write_event(&ev)
            .unwrap();
        let val: serde_json::Value = serde_json::from_slice(&json_out).unwrap();
        assert_eq!(val["type"], "head");
        assert_eq!(val["tables"][0]["rows"][1][1], serde_json::Value::Null);
    }
}
