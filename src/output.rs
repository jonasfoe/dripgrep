//! Human-readable and NDJSON output printers for [`SearchEvent`].

use std::borrow::Cow;
use std::io::{self, Write};
use std::path::{Path, PathBuf};

use crate::model::{MatchKind, SearchEvent, format_event_path};

/// Output mode selected by the CLI or caller.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum OutputFormat {
    #[default]
    Human,
    Json,
}

/// Formats [`SearchEvent`]s to an output stream (`out`) and optional warning stream (`err`).
pub struct Printer<W: Write, E: Write> {
    format: OutputFormat,
    out: W,
    err: E,
    heading: bool,
    current_target: Option<(PathBuf, Vec<String>)>,
    printed_header: bool,
    any_file_printed: bool,
}

impl<W: Write, E: Write> Printer<W, E> {
    /// Create a new printer writing matches to `out` and warnings (in human mode) to `err`.
    ///
    /// Human output defaults to grouped file headings (`heading = true`); use
    /// [`Printer::with_heading`] to switch between grouped terminal headings and
    /// self-contained per-line file prefixes.
    pub fn new(format: OutputFormat, out: W, err: E) -> Self {
        Self {
            format,
            out,
            err,
            heading: true,
            current_target: None,
            printed_header: false,
            any_file_printed: false,
        }
    }

    /// Control whether human output groups matches under a file-path heading (`true`)
    /// or prefixes every match line with its file path (`false`).
    pub fn with_heading(mut self, heading: bool) -> Self {
        self.heading = heading;
        self
    }

    /// Emit a single [`SearchEvent`].
    pub fn write_event(&mut self, event: &SearchEvent) -> io::Result<()> {
        match self.format {
            OutputFormat::Json => {
                serde_json::to_writer(&mut self.out, event).map_err(io::Error::other)?;
                self.out.write_all(b"\n")
            }
            OutputFormat::Human => self.write_human(event),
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
                if self.heading {
                    if !self.printed_header || !self.is_current_target(path, archive_path) {
                        if self.any_file_printed {
                            writeln!(self.out)?;
                        }
                        writeln!(self.out, "{display_path}")?;
                        self.current_target = Some((path.clone(), archive_path.clone()));
                        self.printed_header = true;
                        self.any_file_printed = true;
                    }
                    match kind {
                        MatchKind::Schema {
                            column,
                            field_path,
                            data_type,
                            ..
                        } => {
                            let col = format_column_path(column, field_path.as_deref());
                            match table {
                                Some(tbl) => {
                                    writeln!(self.out, "  {tbl}:[schema] {col} ({data_type})")
                                }
                                None => writeln!(self.out, "  [schema] {col} ({data_type})"),
                            }
                        }
                        MatchKind::Value {
                            row,
                            column,
                            field_path,
                            value,
                            ..
                        } => {
                            let col = format_column_path(column, field_path.as_deref());
                            let val = single_line(value);
                            match table {
                                Some(tbl) => writeln!(self.out, "  {tbl}:{row}:{col}: {val}"),
                                None => writeln!(self.out, "  {row}:{col}: {val}"),
                            }
                        }
                        MatchKind::Metadata { key, value, .. } => {
                            let k = single_line(key);
                            let val = single_line(value);
                            match table {
                                Some(tbl) => writeln!(self.out, "  {tbl}:[metadata] {k}: {val}"),
                                None => writeln!(self.out, "  [metadata] {k}: {val}"),
                            }
                        }
                    }
                } else {
                    match kind {
                        MatchKind::Schema {
                            column,
                            field_path,
                            data_type,
                            ..
                        } => {
                            let col = format_column_path(column, field_path.as_deref());
                            match table {
                                Some(tbl) => writeln!(
                                    self.out,
                                    "{display_path}:{tbl}:[schema]:{col} ({data_type})"
                                ),
                                None => {
                                    writeln!(self.out, "{display_path}:[schema]:{col} ({data_type})")
                                }
                            }
                        }
                        MatchKind::Value {
                            row,
                            column,
                            field_path,
                            value,
                            ..
                        } => {
                            let col = format_column_path(column, field_path.as_deref());
                            let val = single_line(value);
                            match table {
                                Some(tbl) => {
                                    writeln!(self.out, "{display_path}:{tbl}:{row}:{col}: {val}")
                                }
                                None => writeln!(self.out, "{display_path}:{row}:{col}: {val}"),
                            }
                        }
                        MatchKind::Metadata { key, value, .. } => {
                            let k = single_line(key);
                            let val = single_line(value);
                            match table {
                                Some(tbl) => {
                                    writeln!(self.out, "{display_path}:{tbl}:[metadata]:{k}: {val}")
                                }
                                None => {
                                    writeln!(self.out, "{display_path}:[metadata]:{k}: {val}")
                                }
                            }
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
                writeln!(self.err, "warning: {display_path}: {message}")
            }
            SearchEvent::End { .. } => Ok(()),
        }
    }
}

fn format_column_path<'a>(column: &'a str, field_path: Option<&str>) -> Cow<'a, str> {
    match field_path {
        None | Some("") => Cow::Borrowed(column),
        Some(fp) if fp.starts_with("[]") => Cow::Owned(format!("{column}{fp}")),
        Some(fp) => Cow::Owned(format!("{column}.{fp}")),
    }
}

fn single_line(s: &str) -> Cow<'_, str> {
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
        assert_eq!(lines[0]["archive_path"], serde_json::json!(["analytics/app.sqlite"]));
        assert_eq!(lines[1]["archive_path"], serde_json::json!(["analytics/app.sqlite"]));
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
            let mut printer = Printer::new(OutputFormat::Human, &mut out_head, &mut err_head)
                .with_heading(true);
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
            let mut printer = Printer::new(OutputFormat::Human, &mut out_flat, &mut err_flat)
                .with_heading(false);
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
}
