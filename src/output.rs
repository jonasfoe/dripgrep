//! Human-readable and NDJSON output printers for [`SearchEvent`].

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use serde::Serialize;

use crate::catalog::format_with_commas;
use crate::model::{
    DiscoveryStats, FileStats, Format, MatchKind, MatchSpan, SearchEvent, format_event_path,
};

pub(crate) const ANSI_RESET: &str = "\x1b[0m";
pub(crate) const ANSI_PATH: &str = "\x1b[35m";
pub(crate) const ANSI_TABLE: &str = "\x1b[33m";
const ANSI_ROW: &str = "\x1b[32m";
const ANSI_COL: &str = "\x1b[36m";
pub(crate) const ANSI_TAG: &str = "\x1b[36m";
pub(crate) const ANSI_TYPE: &str = "\x1b[2m";
const ANSI_MATCH: &str = "\x1b[1;31m";
pub(crate) const ANSI_WARN: &str = "\x1b[1;33m";

/// Output mode selected by the CLI or caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OutputFormat {
    #[default]
    Human,
    Json,
}

/// Output granularity for [`Printer`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum PrintMode {
    /// Emit individual match lines or NDJSON match events (default).
    #[default]
    Matches,
    /// Emit only paths of targets with at least one match (`-l` / `--files-with-matches`).
    FilesWithMatches,
    /// Emit per-target match counts for targets with at least one match (`--count`).
    Count,
}

#[derive(Serialize)]
struct FileMatchEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    path: &'a Path,
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    archive_path: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    format: Option<Format>,
}

#[derive(Serialize)]
struct CountMatchEvent<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    path: &'a Path,
    #[serde(skip_serializing_if = "<[String]>::is_empty")]
    archive_path: &'a [String],
    #[serde(skip_serializing_if = "Option::is_none")]
    format: Option<Format>,
    count: u64,
    stats: FileStats,
}

/// Formats [`SearchEvent`]s to an output stream (`out`) and optional warning stream (`err`).
pub struct Printer<W: Write, E: Write> {
    format: OutputFormat,
    mode: PrintMode,
    out: W,
    err: E,
    heading: bool,
    color_out: bool,
    color_err: bool,
    current_target: Option<(PathBuf, Vec<String>)>,
    current_format: Option<Format>,
    printed_header: bool,
    any_file_printed: bool,
}

impl<W: Write, E: Write> Printer<W, E> {
    /// Create a new printer writing matches to `out` and warnings (in human mode) to `err`.
    ///
    /// Human output defaults to grouped file headings (`heading = true`) without ANSI colors;
    /// use [`Printer::with_heading`], [`Printer::with_mode`], and [`Printer::with_color`] /
    /// [`Printer::with_color_streams`] to configure layout and terminal styling.
    pub fn new(format: OutputFormat, out: W, err: E) -> Self {
        Self {
            format,
            mode: PrintMode::Matches,
            out,
            err,
            heading: true,
            color_out: false,
            color_err: false,
            current_target: None,
            current_format: None,
            printed_header: false,
            any_file_printed: false,
        }
    }

    /// Set output granularity ([`PrintMode::Matches`], [`PrintMode::FilesWithMatches`], or [`PrintMode::Count`]).
    pub fn with_mode(mut self, mode: PrintMode) -> Self {
        self.mode = mode;
        self
    }

    /// Control whether human output groups matches under a file-path heading (`true`)
    /// or prefixes every match line with its file path (`false`).
    pub fn with_heading(mut self, heading: bool) -> Self {
        self.heading = heading;
        self
    }

    /// Enable or disable ANSI color escapes on both stdout and stderr in human mode.
    ///
    /// Ignored in [`OutputFormat::Json`] mode so NDJSON output is always valid JSON.
    pub fn with_color(mut self, color: bool) -> Self {
        self.color_out = color;
        self.color_err = color;
        self
    }

    /// Independently enable or disable ANSI color escapes for stdout (`color_out`)
    /// and stderr (`color_err`) in human mode.
    ///
    /// Ignored in [`OutputFormat::Json`] mode.
    pub fn with_color_streams(mut self, color_out: bool, color_err: bool) -> Self {
        self.color_out = color_out;
        self.color_err = color_err;
        self
    }

    /// Emit a single [`SearchEvent`].
    pub fn write_event(&mut self, event: &SearchEvent) -> io::Result<()> {
        match self.mode {
            PrintMode::Matches => match self.format {
                OutputFormat::Json => {
                    serde_json::to_writer(&mut self.out, event).map_err(io::Error::other)?;
                    self.out.write_all(b"\n")
                }
                OutputFormat::Human => self.write_human(event),
            },
            PrintMode::FilesWithMatches => self.write_files_with_matches(event),
            PrintMode::Count => self.write_count(event),
        }
    }

    fn write_warning(
        &mut self,
        path: &Path,
        archive_path: &[String],
        message: &str,
        event: &SearchEvent,
    ) -> io::Result<()> {
        match self.format {
            OutputFormat::Json => {
                serde_json::to_writer(&mut self.out, event).map_err(io::Error::other)?;
                self.out.write_all(b"\n")
            }
            OutputFormat::Human => {
                let display_path = format_event_path(path, archive_path);
                write_styled(&mut self.err, "warning:", ANSI_WARN, self.color_err)?;
                writeln!(self.err, " {display_path}: {message}")
            }
        }
    }

    fn write_files_with_matches(&mut self, event: &SearchEvent) -> io::Result<()> {
        match event {
            SearchEvent::Begin {
                path,
                archive_path,
                format,
            } => {
                self.current_target = Some((path.clone(), archive_path.clone()));
                self.current_format = Some(*format);
                self.printed_header = false;
                Ok(())
            }
            SearchEvent::Match {
                path, archive_path, ..
            } => {
                let already_printed =
                    self.printed_header && self.is_current_target(path, archive_path);
                if already_printed {
                    return Ok(());
                }
                let fmt = if self.is_current_target(path, archive_path) {
                    self.current_format
                } else {
                    None
                };
                self.current_target = Some((path.clone(), archive_path.clone()));
                self.printed_header = true;
                match self.format {
                    OutputFormat::Json => {
                        let ev = FileMatchEvent {
                            event_type: "file",
                            path,
                            archive_path,
                            format: fmt,
                        };
                        serde_json::to_writer(&mut self.out, &ev).map_err(io::Error::other)?;
                        self.out.write_all(b"\n")
                    }
                    OutputFormat::Human => {
                        let display_path = format_event_path(path, archive_path);
                        write_styled(&mut self.out, &display_path, ANSI_PATH, self.color_out)?;
                        writeln!(self.out)
                    }
                }
            }
            SearchEvent::Warning {
                path,
                archive_path,
                message,
                ..
            } => self.write_warning(path, archive_path, message, event),
            SearchEvent::End { .. } => {
                self.current_format = None;
                self.printed_header = false;
                Ok(())
            }
        }
    }

    fn write_count(&mut self, event: &SearchEvent) -> io::Result<()> {
        match event {
            SearchEvent::Begin {
                path,
                archive_path,
                format,
            } => {
                self.current_target = Some((path.clone(), archive_path.clone()));
                self.current_format = Some(*format);
                self.printed_header = false;
                Ok(())
            }
            SearchEvent::Match { .. } => Ok(()),
            SearchEvent::Warning {
                path,
                archive_path,
                message,
                ..
            } => self.write_warning(path, archive_path, message, event),
            SearchEvent::End {
                path,
                archive_path,
                stats,
            } => {
                let count = stats.total_matches();
                let fmt = if self.is_current_target(path, archive_path) {
                    self.current_format
                } else {
                    None
                };
                self.current_format = None;
                self.printed_header = false;
                if count == 0 {
                    return Ok(());
                }
                match self.format {
                    OutputFormat::Json => {
                        let ev = CountMatchEvent {
                            event_type: "count",
                            path,
                            archive_path,
                            format: fmt,
                            count,
                            stats: *stats,
                        };
                        serde_json::to_writer(&mut self.out, &ev).map_err(io::Error::other)?;
                        self.out.write_all(b"\n")
                    }
                    OutputFormat::Human => {
                        let display_path = format_event_path(path, archive_path);
                        write_styled(&mut self.out, &display_path, ANSI_PATH, self.color_out)?;
                        writeln!(self.out, ":{count}")
                    }
                }
            }
        }
    }

    /// Flush buffered output and warning streams.
    pub fn flush(&mut self) -> io::Result<()> {
        self.out.flush()?;
        self.err.flush()
    }

    fn is_current_target(&self, path: &Path, archive_path: &[String]) -> bool {
        self.current_target
            .as_ref()
            .is_some_and(|(cur_path, cur_arch)| {
                cur_path == path && cur_arch.as_slice() == archive_path
            })
    }

    fn write_human(&mut self, event: &SearchEvent) -> io::Result<()> {
        match event {
            SearchEvent::Begin {
                path, archive_path, ..
            } => {
                self.current_target = Some((path.clone(), archive_path.clone()));
                self.printed_header = false;
                Ok(())
            }
            SearchEvent::Match {
                path,
                archive_path,
                table,
                kind,
                ..
            } => {
                let display_path = format_event_path(path, archive_path);
                let color = self.color_out;
                if self.heading {
                    if !self.printed_header || !self.is_current_target(path, archive_path) {
                        if self.any_file_printed {
                            writeln!(self.out)?;
                        }
                        write_styled(&mut self.out, &display_path, ANSI_PATH, color)?;
                        writeln!(self.out)?;
                        self.current_target = Some((path.clone(), archive_path.clone()));
                        self.printed_header = true;
                        self.any_file_printed = true;
                    }
                    self.out.write_all(b"  ")?;
                    if !matches!(kind, MatchKind::Table { .. })
                        && let Some(tbl) = table
                    {
                        write_styled(&mut self.out, tbl, ANSI_TABLE, color)?;
                        self.out.write_all(b":")?;
                    }
                    match kind {
                        MatchKind::Table {
                            object_type, spans, ..
                        } => {
                            let tbl = table.as_deref().unwrap_or("");
                            write_styled(
                                &mut self.out,
                                &format!("[{object_type}]"),
                                ANSI_TAG,
                                color,
                            )?;
                            self.out.write_all(b" ")?;
                            write_highlighted(&mut self.out, tbl, spans, color)?;
                            writeln!(self.out)
                        }
                        MatchKind::Schema {
                            column,
                            field_path,
                            data_type,
                            spans,
                        } => {
                            let col = format_column_path(column, field_path.as_deref());
                            write_styled(&mut self.out, "[schema]", ANSI_TAG, color)?;
                            self.out.write_all(b" ")?;
                            write_highlighted(&mut self.out, &col, spans, color)?;
                            self.out.write_all(b" ")?;
                            write_type_parens(&mut self.out, data_type, color)?;
                            writeln!(self.out)
                        }
                        MatchKind::Value {
                            row,
                            column,
                            field_path,
                            value,
                            spans,
                        } => {
                            let col = format_column_path(column, field_path.as_deref());
                            write_styled_u64(&mut self.out, *row, ANSI_ROW, color)?;
                            self.out.write_all(b":")?;
                            write_styled(&mut self.out, &col, ANSI_COL, color)?;
                            self.out.write_all(b": ")?;
                            write_highlighted(&mut self.out, value, spans, color)?;
                            writeln!(self.out)
                        }
                        MatchKind::Metadata {
                            key,
                            value,
                            key_spans,
                            spans,
                        } => {
                            write_styled(&mut self.out, "[metadata]", ANSI_TAG, color)?;
                            self.out.write_all(b" ")?;
                            write_highlighted(&mut self.out, key, key_spans, color)?;
                            self.out.write_all(b": ")?;
                            write_highlighted(&mut self.out, value, spans, color)?;
                            writeln!(self.out)
                        }
                    }
                } else {
                    write_styled(&mut self.out, &display_path, ANSI_PATH, color)?;
                    self.out.write_all(b":")?;
                    if !matches!(kind, MatchKind::Table { .. })
                        && let Some(tbl) = table
                    {
                        write_styled(&mut self.out, tbl, ANSI_TABLE, color)?;
                        self.out.write_all(b":")?;
                    }
                    match kind {
                        MatchKind::Table {
                            object_type, spans, ..
                        } => {
                            let tbl = table.as_deref().unwrap_or("");
                            write_styled(
                                &mut self.out,
                                &format!("[{object_type}]"),
                                ANSI_TAG,
                                color,
                            )?;
                            self.out.write_all(b":")?;
                            write_highlighted(&mut self.out, tbl, spans, color)?;
                            writeln!(self.out)
                        }
                        MatchKind::Schema {
                            column,
                            field_path,
                            data_type,
                            spans,
                        } => {
                            let col = format_column_path(column, field_path.as_deref());
                            write_styled(&mut self.out, "[schema]", ANSI_TAG, color)?;
                            self.out.write_all(b":")?;
                            write_highlighted(&mut self.out, &col, spans, color)?;
                            self.out.write_all(b" ")?;
                            write_type_parens(&mut self.out, data_type, color)?;
                            writeln!(self.out)
                        }
                        MatchKind::Value {
                            row,
                            column,
                            field_path,
                            value,
                            spans,
                        } => {
                            let col = format_column_path(column, field_path.as_deref());
                            write_styled_u64(&mut self.out, *row, ANSI_ROW, color)?;
                            self.out.write_all(b":")?;
                            write_styled(&mut self.out, &col, ANSI_COL, color)?;
                            self.out.write_all(b": ")?;
                            write_highlighted(&mut self.out, value, spans, color)?;
                            writeln!(self.out)
                        }
                        MatchKind::Metadata {
                            key,
                            value,
                            key_spans,
                            spans,
                        } => {
                            write_styled(&mut self.out, "[metadata]", ANSI_TAG, color)?;
                            self.out.write_all(b":")?;
                            write_highlighted(&mut self.out, key, key_spans, color)?;
                            self.out.write_all(b": ")?;
                            write_highlighted(&mut self.out, value, spans, color)?;
                            writeln!(self.out)
                        }
                    }
                }
            }
            SearchEvent::Warning {
                path,
                archive_path,
                message,
                ..
            } => {
                let display_path = format_event_path(path, archive_path);
                write_styled(&mut self.err, "warning:", ANSI_WARN, self.color_err)?;
                writeln!(self.err, " {display_path}: {message}")
            }
            SearchEvent::End { .. } => Ok(()),
        }
    }
}

pub(crate) fn format_column_path<'a>(column: &'a str, field_path: Option<&str>) -> Cow<'a, str> {
    match field_path {
        None | Some("") => Cow::Borrowed(column),
        Some(fp) if fp.starts_with("[]") => Cow::Owned(format!("{column}{fp}")),
        Some(fp) => Cow::Owned(format!("{column}.{fp}")),
    }
}

pub(crate) fn single_line(s: &str) -> Cow<'_, str> {
    if !s.contains(['\n', '\r']) {
        return Cow::Borrowed(s);
    }
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            _ => out.push(ch),
        }
    }
    Cow::Owned(out)
}

pub(crate) fn write_styled<W: Write>(
    out: &mut W,
    text: &str,
    style: &str,
    color: bool,
) -> io::Result<()> {
    if color {
        out.write_all(style.as_bytes())?;
        out.write_all(text.as_bytes())?;
        out.write_all(ANSI_RESET.as_bytes())
    } else {
        out.write_all(text.as_bytes())
    }
}

fn write_styled_u64<W: Write>(out: &mut W, num: u64, style: &str, color: bool) -> io::Result<()> {
    if color {
        write!(out, "{style}{num}{ANSI_RESET}")
    } else {
        write!(out, "{num}")
    }
}

pub(crate) fn write_type_parens<W: Write>(
    out: &mut W,
    data_type: &str,
    color: bool,
) -> io::Result<()> {
    if color {
        write!(out, "{ANSI_TYPE}({data_type}){ANSI_RESET}")
    } else {
        write!(out, "({data_type})")
    }
}

fn write_single_line_slice<W: Write>(out: &mut W, s: &str) -> io::Result<()> {
    out.write_all(single_line(s).as_bytes())
}

/// Write `raw` with `\n`/`\r` escaped to single-line form, highlighting valid non-empty
/// byte-offset `spans` when `color` is enabled.
fn write_highlighted<W: Write>(
    out: &mut W,
    raw: &str,
    spans: &[MatchSpan],
    color: bool,
) -> io::Result<()> {
    if !color || spans.is_empty() {
        return write_single_line_slice(out, raw);
    }

    let mut valid: Vec<(usize, usize)> = spans
        .iter()
        .filter_map(|s| {
            let start = s.start.min(raw.len());
            let end = s.end.min(raw.len());
            if start < end && raw.is_char_boundary(start) && raw.is_char_boundary(end) {
                Some((start, end))
            } else {
                None
            }
        })
        .collect();

    if valid.is_empty() {
        return write_single_line_slice(out, raw);
    }

    valid.sort_unstable_by_key(|&(start, end)| (start, end));

    let mut cursor = 0usize;
    let mut i = 0usize;
    while i < valid.len() {
        let (start, mut end) = valid[i];
        i += 1;
        while i < valid.len() && valid[i].0 <= end {
            end = end.max(valid[i].1);
            i += 1;
        }
        if start > cursor {
            write_single_line_slice(out, &raw[cursor..start])?;
        }
        out.write_all(ANSI_MATCH.as_bytes())?;
        write_single_line_slice(out, &raw[start..end])?;
        out.write_all(ANSI_RESET.as_bytes())?;
        cursor = end;
    }
    if cursor < raw.len() {
        write_single_line_slice(out, &raw[cursor..])?;
    }
    Ok(())
}

#[derive(Serialize)]
struct SummarySkipped<'a> {
    opt_in_json: u64,
    compressed_archives: u64,
    compressed_members: u64,
    filtered: u64,
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    unsupported: &'a BTreeMap<String, u64>,
}

#[derive(Serialize)]
struct SummaryFrame<'a> {
    #[serde(rename = "type")]
    event_type: &'static str,
    files_scanned: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    matches: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rows_scanned: Option<u64>,
    warnings: u64,
    scanned_by_format: &'a BTreeMap<String, u64>,
    skipped: SummarySkipped<'a>,
}

/// Summary metrics emitted when `--stats` is passed on the CLI.
pub(crate) struct StatsReport<'a> {
    pub(crate) files_scanned: u64,
    pub(crate) matches: Option<u64>,
    pub(crate) rows_scanned: Option<u64>,
    pub(crate) warnings: u64,
    pub(crate) discovery: &'a DiscoveryStats,
}

/// Write human-readable `--stats` scan and skip coverage to `err` (stderr).
pub(crate) fn write_stats_human<E: Write>(
    err: &mut E,
    report: &StatsReport<'_>,
    color_err: bool,
) -> io::Result<()> {
    write_styled(err, "Stats:", ANSI_TAG, color_err)?;
    writeln!(err)?;

    let mut fmt_counts: Vec<(&str, u64)> = report
        .discovery
        .scanned_by_format
        .iter()
        .filter(|&(_, c)| *c > 0)
        .map(|(k, v)| (k.as_str(), *v))
        .collect();
    fmt_counts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));

    if fmt_counts.is_empty() {
        writeln!(
            err,
            "  files scanned: {}",
            format_with_commas(report.files_scanned)
        )?;
    } else {
        let breakdown: Vec<String> = fmt_counts
            .iter()
            .map(|(f, c)| format!("{f}: {}", format_with_commas(*c)))
            .collect();
        writeln!(
            err,
            "  files scanned: {} ({})",
            format_with_commas(report.files_scanned),
            breakdown.join(", ")
        )?;
    }

    if let Some(rows) = report.rows_scanned {
        writeln!(err, "  rows scanned: {}", format_with_commas(rows))?;
    }
    if let Some(matches) = report.matches {
        writeln!(err, "  matches: {}", format_with_commas(matches))?;
    }
    if report.warnings > 0 {
        writeln!(err, "  warnings: {}", format_with_commas(report.warnings))?;
    }

    if report.discovery.has_skips() {
        let mut parts = Vec::new();
        if report.discovery.skipped_opt_in_json > 0 {
            parts.push(format!(
                "{} json (-t json)",
                format_with_commas(report.discovery.skipped_opt_in_json)
            ));
        }
        let compressed = report.discovery.skipped_compressed_archives
            + report.discovery.skipped_compressed_members;
        if compressed > 0 {
            let word = if compressed == 1 {
                "compressed archive"
            } else {
                "compressed archives"
            };
            parts.push(format!("{} {word} (-z)", format_with_commas(compressed)));
        }
        if report.discovery.skipped_by_filter > 0 {
            parts.push(format!(
                "{} filtered",
                format_with_commas(report.discovery.skipped_by_filter)
            ));
        }
        if !report.discovery.skipped_unsupported.is_empty() {
            let unsup_total: u64 = report.discovery.skipped_unsupported.values().sum();
            let mut exts: Vec<(&str, u64)> = report
                .discovery
                .skipped_unsupported
                .iter()
                .map(|(k, v)| (k.as_str(), *v))
                .collect();
            exts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
            let ext_list: Vec<String> = exts
                .iter()
                .map(|(e, c)| format!("{e}: {}", format_with_commas(*c)))
                .collect();
            parts.push(format!(
                "{} unsupported ({})",
                format_with_commas(unsup_total),
                ext_list.join(", ")
            ));
        }
        writeln!(err, "  skipped: {}", parts.join(", "))?;
    }
    err.flush()
}

/// Write a trailing NDJSON `{"type":"summary",...}` frame for `--json --stats`.
pub(crate) fn write_stats_json<W: Write>(out: &mut W, report: &StatsReport<'_>) -> io::Result<()> {
    let frame = SummaryFrame {
        event_type: "summary",
        files_scanned: report.files_scanned,
        matches: report.matches,
        rows_scanned: report.rows_scanned,
        warnings: report.warnings,
        scanned_by_format: &report.discovery.scanned_by_format,
        skipped: SummarySkipped {
            opt_in_json: report.discovery.skipped_opt_in_json,
            compressed_archives: report.discovery.skipped_compressed_archives,
            compressed_members: report.discovery.skipped_compressed_members,
            filtered: report.discovery.skipped_by_filter,
            unsupported: &report.discovery.skipped_unsupported,
        },
    };
    serde_json::to_writer(&mut *out, &frame).map_err(io::Error::other)?;
    out.write_all(b"\n")?;
    out.flush()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{FileStats, Format, MatchSpan, WarningCode};

    #[test]
    fn json_omits_empty_archive_path_and_none_warning_code() {
        let mut out = Vec::new();
        let mut err = Vec::new();
        {
            let mut printer = Printer::new(OutputFormat::Json, &mut out, &mut err);
            printer
                .write_event(&SearchEvent::Begin {
                    path: PathBuf::from("users.parquet"),
                    archive_path: Vec::new(),
                    format: Format::Parquet,
                })
                .unwrap();
            printer
                .write_event(&SearchEvent::Match {
                    path: PathBuf::from("users.parquet"),
                    archive_path: Vec::new(),
                    table: None,
                    kind: MatchKind::Value {
                        row: 1,
                        column: "email".to_owned(),
                        field_path: None,
                        value: "alice@example.com".to_owned(),
                        spans: vec![MatchSpan { start: 0, end: 5 }],
                    },
                })
                .unwrap();
            printer
                .write_event(&SearchEvent::Warning {
                    path: PathBuf::from("users.parquet"),
                    archive_path: Vec::new(),
                    code: None,
                    message: "plain warning".to_owned(),
                })
                .unwrap();
            printer
                .write_event(&SearchEvent::End {
                    path: PathBuf::from("users.parquet"),
                    archive_path: Vec::new(),
                    stats: FileStats::default(),
                })
                .unwrap();
        }
        let s = String::from_utf8(out).unwrap();
        assert!(!s.contains("archive_path"), "unexpected archive_path: {s}");
        assert!(!s.contains("\"code\""), "unexpected code: {s}");
    }

    #[test]
    fn json_serializes_archive_path_and_warning_codes() {
        let mut out = Vec::new();
        let mut err = Vec::new();
        {
            let mut printer = Printer::new(OutputFormat::Json, &mut out, &mut err);
            printer
                .write_event(&SearchEvent::Begin {
                    path: PathBuf::from("backups/q4.zip"),
                    archive_path: vec!["analytics/app.sqlite".to_owned()],
                    format: Format::Sqlite,
                })
                .unwrap();
            printer
                .write_event(&SearchEvent::Match {
                    path: PathBuf::from("backups/q4.zip"),
                    archive_path: vec!["analytics/app.sqlite".to_owned()],
                    table: Some("users".to_owned()),
                    kind: MatchKind::Value {
                        row: 42,
                        column: "email".to_owned(),
                        field_path: None,
                        value: "alice@example.com".to_owned(),
                        spans: vec![MatchSpan { start: 0, end: 5 }],
                    },
                })
                .unwrap();
            printer
                .write_event(&SearchEvent::Warning {
                    path: PathBuf::from("backups/q4.zip"),
                    archive_path: vec!["analytics/app.sqlite".to_owned()],
                    code: Some(WarningCode::DepthTruncated),
                    message: "truncated".to_owned(),
                })
                .unwrap();
            printer
                .write_event(&SearchEvent::Warning {
                    path: PathBuf::from("secret.xlsx"),
                    archive_path: Vec::new(),
                    code: Some(WarningCode::Encrypted),
                    message: "password required".to_owned(),
                })
                .unwrap();
        }
        let s = String::from_utf8(out).unwrap();
        let lines: Vec<serde_json::Value> = s
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(
            lines[0]["archive_path"],
            serde_json::json!(["analytics/app.sqlite"])
        );
        assert_eq!(
            lines[1]["archive_path"],
            serde_json::json!(["analytics/app.sqlite"])
        );
        assert_eq!(lines[2]["code"], "depth_truncated");
        assert_eq!(lines[3]["code"], "encrypted");
    }

    #[test]
    fn human_heading_and_no_heading_render_archive_paths_and_warnings() {
        let events = vec![
            SearchEvent::Begin {
                path: PathBuf::from("backups/q4.zip"),
                archive_path: vec!["analytics/app.sqlite".to_owned()],
                format: Format::Sqlite,
            },
            SearchEvent::Match {
                path: PathBuf::from("backups/q4.zip"),
                archive_path: vec!["analytics/app.sqlite".to_owned()],
                table: Some("users".to_owned()),
                kind: MatchKind::Value {
                    row: 42,
                    column: "email".to_owned(),
                    field_path: None,
                    value: "alice@example.com".to_owned(),
                    spans: vec![MatchSpan { start: 0, end: 5 }],
                },
            },
            SearchEvent::Begin {
                path: PathBuf::from("backups/q4.zip"),
                archive_path: vec!["other.parquet".to_owned()],
                format: Format::Parquet,
            },
            SearchEvent::Match {
                path: PathBuf::from("backups/q4.zip"),
                archive_path: vec!["other.parquet".to_owned()],
                table: None,
                kind: MatchKind::Schema {
                    column: "email".to_owned(),
                    field_path: None,
                    data_type: "Utf8".to_owned(),
                    spans: vec![MatchSpan { start: 0, end: 5 }],
                },
            },
            SearchEvent::Begin {
                path: PathBuf::from("outer.tar"),
                archive_path: vec!["inner.zip".to_owned(), "data.parquet".to_owned()],
                format: Format::Parquet,
            },
            SearchEvent::Match {
                path: PathBuf::from("outer.tar"),
                archive_path: vec!["inner.zip".to_owned(), "data.parquet".to_owned()],
                table: None,
                kind: MatchKind::Value {
                    row: 0,
                    column: "city".to_owned(),
                    field_path: None,
                    value: "Berlin".to_owned(),
                    spans: vec![MatchSpan { start: 0, end: 6 }],
                },
            },
            SearchEvent::Warning {
                path: PathBuf::from("backups/q4.zip"),
                archive_path: vec!["analytics/app.sqlite".to_owned()],
                code: Some(WarningCode::Encrypted),
                message: "encrypted file".to_owned(),
            },
        ];

        // Heading mode emits distinct headers for each archive member
        let mut out_head = Vec::new();
        let mut err_head = Vec::new();
        {
            let mut printer =
                Printer::new(OutputFormat::Human, &mut out_head, &mut err_head).with_heading(true);
            for ev in &events {
                printer.write_event(ev).unwrap();
            }
        }
        let head_str = String::from_utf8(out_head).unwrap();
        assert_eq!(
            head_str,
            "backups/q4.zip!/analytics/app.sqlite\n  users:42:email: alice@example.com\n\nbackups/q4.zip!/other.parquet\n  [schema] email (Utf8)\n\nouter.tar!/inner.zip!/data.parquet\n  0:city: Berlin\n"
        );
        let err_str = String::from_utf8(err_head).unwrap();
        assert_eq!(
            err_str,
            "warning: backups/q4.zip!/analytics/app.sqlite: encrypted file\n"
        );

        // No-heading mode prefixes every line cleanly with `!/`
        let mut out_flat = Vec::new();
        let mut err_flat = Vec::new();
        {
            let mut printer =
                Printer::new(OutputFormat::Human, &mut out_flat, &mut err_flat).with_heading(false);
            for ev in &events {
                printer.write_event(ev).unwrap();
            }
        }
        let flat_str = String::from_utf8(out_flat).unwrap();
        assert_eq!(
            flat_str,
            "backups/q4.zip!/analytics/app.sqlite:users:42:email: alice@example.com\nbackups/q4.zip!/other.parquet:[schema]:email (Utf8)\nouter.tar!/inner.zip!/data.parquet:0:city: Berlin\n"
        );
    }

    #[test]
    fn human_color_highlights_paths_coords_spans_and_multiline() {
        let events = vec![
            SearchEvent::Begin {
                path: PathBuf::from("catalog.duckdb"),
                archive_path: Vec::new(),
                format: Format::Sqlite,
            },
            SearchEvent::Match {
                path: PathBuf::from("catalog.duckdb"),
                archive_path: Vec::new(),
                table: Some("Artist".to_owned()),
                kind: MatchKind::Table {
                    object_type: "table".to_owned(),
                    spans: vec![MatchSpan { start: 0, end: 6 }],
                    rows: None,
                },
            },
            SearchEvent::Match {
                path: PathBuf::from("catalog.duckdb"),
                archive_path: Vec::new(),
                table: Some("Artist".to_owned()),
                kind: MatchKind::Schema {
                    column: "Name".to_owned(),
                    field_path: None,
                    data_type: "VARCHAR".to_owned(),
                    spans: vec![MatchSpan { start: 0, end: 4 }],
                },
            },
            SearchEvent::Match {
                path: PathBuf::from("catalog.duckdb"),
                archive_path: Vec::new(),
                table: Some("Artist".to_owned()),
                kind: MatchKind::Value {
                    row: 50,
                    column: "Notes".to_owned(),
                    field_path: None,
                    value: "line1\nQueen\r\nQueen!".to_owned(),
                    spans: vec![
                        MatchSpan { start: 6, end: 11 },
                        MatchSpan { start: 13, end: 18 },
                        // Overlapping + empty spans should normalize cleanly
                        MatchSpan { start: 15, end: 19 },
                        MatchSpan { start: 0, end: 0 },
                    ],
                },
            },
            SearchEvent::Match {
                path: PathBuf::from("catalog.duckdb"),
                archive_path: Vec::new(),
                table: None,
                kind: MatchKind::Metadata {
                    key: "author".to_owned(),
                    value: "Queen Studios".to_owned(),
                    key_spans: vec![MatchSpan { start: 0, end: 6 }],
                    spans: vec![MatchSpan { start: 0, end: 5 }],
                },
            },
            SearchEvent::Warning {
                path: PathBuf::from("backup.zip"),
                archive_path: Vec::new(),
                code: Some(WarningCode::CompressedArchiveSkipped),
                message: "skipped".to_owned(),
            },
        ];

        let mut out = Vec::new();
        let mut err = Vec::new();
        {
            let mut printer = Printer::new(OutputFormat::Human, &mut out, &mut err)
                .with_heading(true)
                .with_color(true);
            for ev in &events {
                printer.write_event(ev).unwrap();
            }
        }
        let s = String::from_utf8(out).unwrap();
        let expected = format!(
            "{ANSI_PATH}catalog.duckdb{ANSI_RESET}\n  {ANSI_TAG}[table]{ANSI_RESET} {ANSI_MATCH}Artist{ANSI_RESET}\n  {ANSI_TABLE}Artist{ANSI_RESET}:{ANSI_TAG}[schema]{ANSI_RESET} {ANSI_MATCH}Name{ANSI_RESET} {ANSI_TYPE}(VARCHAR){ANSI_RESET}\n  {ANSI_TABLE}Artist{ANSI_RESET}:{ANSI_ROW}50{ANSI_RESET}:{ANSI_COL}Notes{ANSI_RESET}: line1\\n{ANSI_MATCH}Queen{ANSI_RESET}\\r\\n{ANSI_MATCH}Queen!{ANSI_RESET}\n  {ANSI_TAG}[metadata]{ANSI_RESET} {ANSI_MATCH}author{ANSI_RESET}: {ANSI_MATCH}Queen{ANSI_RESET} Studios\n"
        );
        assert_eq!(s, expected);
        let e = String::from_utf8(err).unwrap();
        assert_eq!(
            e,
            format!("{ANSI_WARN}warning:{ANSI_RESET} backup.zip: skipped\n")
        );

        // JSON mode must never emit ANSI escapes even when color is enabled
        let mut json_out = Vec::new();
        let mut json_err = Vec::new();
        {
            let mut printer =
                Printer::new(OutputFormat::Json, &mut json_out, &mut json_err).with_color(true);
            for ev in &events {
                printer.write_event(ev).unwrap();
            }
        }
        let json_s = String::from_utf8(json_out).unwrap();
        assert!(!json_s.contains('\x1b'), "ANSI leaked into JSON: {json_s}");
        for line in json_s.lines() {
            let _: serde_json::Value = serde_json::from_str(line).unwrap();
        }
    }

    #[test]
    fn files_with_matches_and_count_modes_human_and_json() {
        let events = vec![
            SearchEvent::Begin {
                path: PathBuf::from("empty.csv"),
                archive_path: Vec::new(),
                format: Format::Csv,
            },
            SearchEvent::End {
                path: PathBuf::from("empty.csv"),
                archive_path: Vec::new(),
                stats: FileStats::default(),
            },
            SearchEvent::Begin {
                path: PathBuf::from("a.zip"),
                archive_path: vec!["users.parquet".to_owned()],
                format: Format::Parquet,
            },
            SearchEvent::Match {
                path: PathBuf::from("a.zip"),
                archive_path: vec!["users.parquet".to_owned()],
                table: None,
                kind: MatchKind::Schema {
                    column: "email".to_owned(),
                    field_path: None,
                    data_type: "Utf8".to_owned(),
                    spans: vec![MatchSpan { start: 0, end: 5 }],
                },
            },
            SearchEvent::Match {
                path: PathBuf::from("a.zip"),
                archive_path: vec!["users.parquet".to_owned()],
                table: None,
                kind: MatchKind::Value {
                    row: 1,
                    column: "email".to_owned(),
                    field_path: None,
                    value: "a@example.com".to_owned(),
                    spans: vec![MatchSpan { start: 0, end: 1 }],
                },
            },
            SearchEvent::End {
                path: PathBuf::from("a.zip"),
                archive_path: vec!["users.parquet".to_owned()],
                stats: FileStats {
                    schema_matches: 1,
                    value_matches: 1,
                    metadata_matches: 0,
                    rows_scanned: 10,
                    columns_scanned: 2,
                    rows_total: None,
                },
            },
            SearchEvent::Begin {
                path: PathBuf::from("broken.parquet"),
                archive_path: Vec::new(),
                format: Format::Parquet,
            },
            SearchEvent::Warning {
                path: PathBuf::from("broken.parquet"),
                archive_path: Vec::new(),
                code: Some(WarningCode::Corrupt),
                message: "bad file".to_owned(),
            },
            SearchEvent::Begin {
                path: PathBuf::from("notes.csv"),
                archive_path: Vec::new(),
                format: Format::Csv,
            },
            SearchEvent::Match {
                path: PathBuf::from("notes.csv"),
                archive_path: Vec::new(),
                table: None,
                kind: MatchKind::Value {
                    row: 0,
                    column: "body".to_owned(),
                    field_path: None,
                    value: "hi".to_owned(),
                    spans: vec![MatchSpan { start: 0, end: 2 }],
                },
            },
            SearchEvent::End {
                path: PathBuf::from("notes.csv"),
                archive_path: Vec::new(),
                stats: FileStats {
                    schema_matches: 0,
                    value_matches: 1,
                    metadata_matches: 0,
                    rows_scanned: 1,
                    columns_scanned: 1,
                    rows_total: None,
                },
            },
        ];

        // -l human (heading=true and heading=false produce identical lines)
        for heading in [true, false] {
            let mut out = Vec::new();
            let mut err = Vec::new();
            let mut printer = Printer::new(OutputFormat::Human, &mut out, &mut err)
                .with_mode(PrintMode::FilesWithMatches)
                .with_heading(heading);
            for ev in &events {
                printer.write_event(ev).unwrap();
            }
            assert_eq!(
                String::from_utf8(out).unwrap(),
                "a.zip!/users.parquet\nnotes.csv\n"
            );
            assert_eq!(
                String::from_utf8(err).unwrap(),
                "warning: broken.parquet: bad file\n"
            );
        }

        // -l human with color
        let mut l_col_out = Vec::new();
        let mut l_col_err = Vec::new();
        let mut l_col = Printer::new(OutputFormat::Human, &mut l_col_out, &mut l_col_err)
            .with_mode(PrintMode::FilesWithMatches)
            .with_color(true);
        for ev in &events {
            l_col.write_event(ev).unwrap();
        }
        assert_eq!(
            String::from_utf8(l_col_out).unwrap(),
            format!(
                "{ANSI_PATH}a.zip!/users.parquet{ANSI_RESET}\n{ANSI_PATH}notes.csv{ANSI_RESET}\n"
            )
        );

        // -l json (omits empty archive_path, ignores color)
        let mut l_json_out = Vec::new();
        let mut l_json_err = Vec::new();
        let mut l_json = Printer::new(OutputFormat::Json, &mut l_json_out, &mut l_json_err)
            .with_mode(PrintMode::FilesWithMatches)
            .with_color(true);
        for ev in &events {
            l_json.write_event(ev).unwrap();
        }
        let l_json_s = String::from_utf8(l_json_out).unwrap();
        assert!(!l_json_s.contains('\x1b'));
        let l_lines: Vec<serde_json::Value> = l_json_s
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(l_lines.len(), 3);
        assert_eq!(l_lines[0]["type"], "file");
        assert_eq!(
            l_lines[0]["archive_path"],
            serde_json::json!(["users.parquet"])
        );
        assert_eq!(l_lines[0]["format"], "parquet");
        assert_eq!(l_lines[1]["type"], "warning");
        assert_eq!(l_lines[2]["type"], "file");
        assert!(l_lines[2].get("archive_path").is_none());
        assert_eq!(l_lines[2]["format"], "csv");

        // --count human (heading=true and heading=false produce identical lines)
        for heading in [true, false] {
            let mut out = Vec::new();
            let mut err = Vec::new();
            let mut printer = Printer::new(OutputFormat::Human, &mut out, &mut err)
                .with_mode(PrintMode::Count)
                .with_heading(heading);
            for ev in &events {
                printer.write_event(ev).unwrap();
            }
            assert_eq!(
                String::from_utf8(out).unwrap(),
                "a.zip!/users.parquet:2\nnotes.csv:1\n"
            );
            assert_eq!(
                String::from_utf8(err).unwrap(),
                "warning: broken.parquet: bad file\n"
            );
        }

        // --count json
        let mut c_json_out = Vec::new();
        let mut c_json_err = Vec::new();
        let mut c_json = Printer::new(OutputFormat::Json, &mut c_json_out, &mut c_json_err)
            .with_mode(PrintMode::Count)
            .with_color(true);
        for ev in &events {
            c_json.write_event(ev).unwrap();
        }
        let c_json_s = String::from_utf8(c_json_out).unwrap();
        assert!(!c_json_s.contains('\x1b'));
        let c_lines: Vec<serde_json::Value> = c_json_s
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(c_lines.len(), 3);
        assert_eq!(c_lines[0]["type"], "count");
        assert_eq!(c_lines[0]["count"], 2);
        assert_eq!(c_lines[0]["stats"]["schema_matches"], 1);
        assert_eq!(c_lines[0]["stats"]["value_matches"], 1);
        assert_eq!(c_lines[0]["format"], "parquet");
        assert_eq!(c_lines[1]["type"], "warning");
        assert_eq!(c_lines[2]["type"], "count");
        assert_eq!(c_lines[2]["count"], 1);
        assert!(c_lines[2].get("archive_path").is_none());
        assert_eq!(c_lines[2]["format"], "csv");
    }
}
