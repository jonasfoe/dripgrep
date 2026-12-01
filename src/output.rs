//! Human-readable and NDJSON output printers for [`SearchEvent`].

use std::borrow::Cow;
use std::io::{self, Write};
use std::path::PathBuf;

use crate::model::{MatchKind, SearchEvent};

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
    current_file: Option<PathBuf>,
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
            current_file: None,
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

    fn write_human(&mut self, event: &SearchEvent) -> io::Result<()> {
        match event {
            SearchEvent::Begin { path, .. } => {
                self.current_file = Some(path.clone());
                self.printed_header = false;
                Ok(())
            }
            SearchEvent::Match {
                path, table, kind, ..
            } => {
                if self.heading {
                    if !self.printed_header || self.current_file.as_ref() != Some(path) {
                        if self.any_file_printed {
                            writeln!(self.out)?;
                        }
                        writeln!(self.out, "{}", path.display())?;
                        self.current_file = Some(path.clone());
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
                    let path_display = path.display();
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
                                    "{path_display}:{tbl}:[schema]:{col} ({data_type})"
                                ),
                                None => {
                                    writeln!(self.out, "{path_display}:[schema]:{col} ({data_type})")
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
                                    writeln!(self.out, "{path_display}:{tbl}:{row}:{col}: {val}")
                                }
                                None => writeln!(self.out, "{path_display}:{row}:{col}: {val}"),
                            }
                        }
                        MatchKind::Metadata { key, value, .. } => {
                            let k = single_line(key);
                            let val = single_line(value);
                            match table {
                                Some(tbl) => {
                                    writeln!(self.out, "{path_display}:{tbl}:[metadata]:{k}: {val}")
                                }
                                None => {
                                    writeln!(self.out, "{path_display}:[metadata]:{k}: {val}")
                                }
                            }
                        }
                    }
                }
            }
            SearchEvent::Warning { path, message } => {
                writeln!(self.err, "warning: {}: {message}", path.display())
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
