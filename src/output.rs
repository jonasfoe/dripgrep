//! Human-readable and NDJSON output printers for [`SearchEvent`].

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
    current_file: Option<PathBuf>,
    printed_header: bool,
}

impl<W: Write, E: Write> Printer<W, E> {
    /// Create a new printer writing matches to `out` and warnings (in human mode) to `err`.
    pub fn new(format: OutputFormat, out: W, err: E) -> Self {
        Self {
            format,
            out,
            err,
            current_file: None,
            printed_header: false,
        }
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
            SearchEvent::Match { path, kind, .. } => {
                if !self.printed_header || self.current_file.as_ref() != Some(path) {
                    if self.printed_header {
                        writeln!(self.out)?;
                    }
                    writeln!(self.out, "{}", path.display())?;
                    self.current_file = Some(path.clone());
                    self.printed_header = true;
                }
                match kind {
                    MatchKind::Schema {
                        column, data_type, ..
                    } => {
                        writeln!(self.out, "  [schema] {column} ({data_type})")
                    }
                    MatchKind::Value {
                        row, column, value, ..
                    } => {
                        writeln!(self.out, "  {row}:{column}: {value}")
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
