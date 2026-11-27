//! Data model for supported formats, match coordinates, and streaming search events.

use std::path::{Path, PathBuf};

use serde::Serialize;

/// Supported structured data file formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    Parquet,
    ArrowIpc,
}

impl Format {
    /// Infer a supported format from a file path's extension (case-insensitive).
    pub fn from_path(path: &Path) -> Option<Self> {
        let ext = path.extension()?.to_str()?.to_ascii_lowercase();
        match ext.as_str() {
            "parquet" => Some(Self::Parquet),
            "arrow" | "arrows" | "ipc" | "feather" => Some(Self::ArrowIpc),
            _ => None,
        }
    }
}

/// Byte offset span `[start, end)` within a matched string.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MatchSpan {
    pub start: usize,
    pub end: usize,
}

/// Payload distinguishing schema matches from cell value matches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MatchKind {
    /// A match against a column name in the file's schema.
    Schema {
        column: String,
        data_type: String,
        spans: Vec<MatchSpan>,
    },
    /// A match against a text cell value.
    Value {
        row: u64,
        column: String,
        value: String,
        spans: Vec<MatchSpan>,
    },
}

/// Per-file scan and match statistics emitted in [`SearchEvent::End`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct FileStats {
    pub schema_matches: u64,
    pub value_matches: u64,
    pub rows_scanned: u64,
    pub columns_scanned: usize,
}

/// Streaming NDJSON search event emitted during a search.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SearchEvent {
    Begin {
        path: PathBuf,
        format: Format,
    },
    Match {
        path: PathBuf,
        table: Option<String>,
        #[serde(flatten)]
        kind: MatchKind,
    },
    Warning {
        path: PathBuf,
        message: String,
    },
    End {
        path: PathBuf,
        stats: FileStats,
    },
}

/// Aggregate summary across all searched files.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct SearchSummary {
    pub files_searched: u64,
    pub total_matches: u64,
    pub warnings: u64,
}
