//! Data model for supported formats, match coordinates, and streaming search events.

use std::path::{Path, PathBuf};

use serde::Serialize;

/// Resource weight class used by the scheduler to bound concurrency for heavy engines.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EngineClass {
    /// Pure-Rust / low-memory stateless readers (Parquet, Arrow IPC, CSV, JSONL, SQLite).
    Lightweight,
    /// Embedded analytical or C/C++ engines with significant memory or internal thread pools (e.g. DuckDB, HDF5).
    Heavy,
}

/// Supported structured data file formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Format {
    Parquet,
    ArrowIpc,
    Csv,
    Tsv,
    Jsonl,
}

/// Return `true` if `path` ends with a `.gz` extension (case-insensitive).
pub fn is_gzip_path(path: &Path) -> bool {
    path.extension()
        .and_then(|e| e.to_str())
        .is_some_and(|e| e.eq_ignore_ascii_case("gz"))
}

/// Return `true` if `(path, format)` is an uncompressed plain-text tabular/line format
/// skipped by `--no-text`.
pub fn is_uncompressed_text(path: &Path, format: Format) -> bool {
    matches!(format, Format::Csv | Format::Tsv | Format::Jsonl) && !is_gzip_path(path)
}

impl Format {
    /// Infer a supported format from a file path's extension (case-insensitive),
    /// including gzipped `.csv.gz`, `.tsv.gz`, `.jsonl.gz`, and `.ndjson.gz`.
    pub fn from_path(path: &Path) -> Option<Self> {
        let name = path.file_name()?.to_str()?.to_ascii_lowercase();
        if let Some(stem) = name.strip_suffix(".gz") {
            let ext = stem.rsplit('.').next()?;
            if stem == ext {
                return None;
            }
            return match ext {
                "csv" => Some(Self::Csv),
                "tsv" => Some(Self::Tsv),
                "jsonl" | "ndjson" => Some(Self::Jsonl),
                _ => None,
            };
        }

        let ext = name.rsplit('.').next()?;
        if name == ext {
            return None;
        }
        match ext {
            "parquet" => Some(Self::Parquet),
            "arrow" | "arrows" | "ipc" | "feather" => Some(Self::ArrowIpc),
            "csv" => Some(Self::Csv),
            "tsv" => Some(Self::Tsv),
            "jsonl" | "ndjson" => Some(Self::Jsonl),
            _ => None,
        }
    }

    /// Return the scheduler resource class for this format.
    pub fn engine_class(self) -> EngineClass {
        match self {
            Self::Parquet | Self::ArrowIpc | Self::Csv | Self::Tsv | Self::Jsonl => {
                EngineClass::Lightweight
            }
        }
    }
}

/// Byte offset span `[start, end)` within a matched string.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct MatchSpan {
    pub start: usize,
    pub end: usize,
}

/// Payload distinguishing schema, cell value, and metadata/header matches.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum MatchKind {
    /// A match against a column name (or nested struct field name) in the file's schema.
    Schema {
        column: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        field_path: Option<String>,
        data_type: String,
        spans: Vec<MatchSpan>,
    },
    /// A match against a text cell value (top-level or nested).
    Value {
        row: u64,
        column: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        field_path: Option<String>,
        value: String,
        spans: Vec<MatchSpan>,
    },
    /// A match against file/container metadata or header entries (no row index).
    Metadata {
        key: String,
        value: String,
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        key_spans: Vec<MatchSpan>,
        spans: Vec<MatchSpan>,
    },
}

/// Per-file scan and match statistics emitted in [`SearchEvent::End`].
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct FileStats {
    pub schema_matches: u64,
    pub value_matches: u64,
    #[serde(default)]
    pub metadata_matches: u64,
    pub rows_scanned: u64,
    pub columns_scanned: usize,
}

impl FileStats {
    /// Total matches emitted across schema, values, and metadata.
    pub fn total_matches(self) -> u64 {
        self.schema_matches + self.value_matches + self.metadata_matches
    }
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
