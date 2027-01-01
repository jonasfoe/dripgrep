//! Error types for `dripgrep`.

use std::io::ErrorKind;
use std::path::PathBuf;

use thiserror::Error;

use crate::model::WarningCode;

/// Errors produced by `dripgrep` during pattern compilation, discovery, or file reading.
#[derive(Debug, Error)]
pub enum DripError {
    /// Failed to compile the search pattern.
    #[error("invalid regex pattern: {0}")]
    Regex(#[from] regex::Error),

    /// Invalid `--where` column:value predicate.
    #[error("invalid --where predicate: {0}")]
    InvalidWhere(String),

    /// Failed to compile a glob pattern.
    #[error("glob pattern error: {0}")]
    Glob(#[from] globset::Error),

    /// Underlying filesystem I/O failure.
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// Error reading or decoding a Parquet file.
    #[error("Parquet error: {0}")]
    Parquet(#[from] parquet::errors::ParquetError),

    /// Error reading or decoding an Apache Arrow stream or batch.
    #[error("Arrow error: {0}")]
    Arrow(#[from] arrow_schema::ArrowError),

    /// Error reading or parsing a delimited (CSV/TSV) file.
    #[error("CSV error: {0}")]
    Csv(#[from] csv::Error),

    /// Error parsing a JSONL/NDJSON record.
    #[error("JSON error: {0}")]
    Json(#[from] serde_json::Error),

    /// Error opening or querying a SQLite database.
    #[error("SQLite error: {0}")]
    Sqlite(#[from] rusqlite::Error),

    /// Error reading or decoding an Excel `.xlsx` workbook.
    #[error("Excel error: {0}")]
    Xlsx(String),

    /// Error reading or decoding an HDF5 container.
    #[error("HDF5 error: {0}")]
    Hdf5(String),

    /// Error opening or querying a DuckDB database.
    #[cfg(feature = "duckdb")]
    #[error("DuckDB error: {0}")]
    DuckDb(#[from] duckdb::Error),

    /// Error opening or querying a DuckDB database when DuckDB support is disabled.
    #[cfg(not(feature = "duckdb"))]
    #[error("DuckDB error: {0}")]
    DuckDb(String),

    /// File extension or header is not a supported format.
    #[error("unsupported format for {0}")]
    UnsupportedFormat(PathBuf),

    /// Unknown format specifier passed to `-t` / `-T`.
    #[error("unknown format type '{0}' (run --type-list to see supported formats)")]
    UnknownFormat(String),

    /// File or archive is encrypted and requires a password (or no supplied password matched).
    #[error("{0}")]
    Encrypted(String),

    /// Invalid CLI flag or configuration value.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),

    /// Archive member exceeded `--max-archive-member-size`.
    #[error("{0}")]
    MemberTooLarge(String),

    /// Nested archive exceeded `--max-archive-depth`.
    #[error("{0}")]
    ArchiveDepthExceeded(String),

    /// Error reading or decoding an archive container.
    #[error("Archive error: {0}")]
    Archive(String),
}

impl DripError {
    /// Classify a per-file error into a machine-readable [`WarningCode`] when applicable.
    pub fn warning_code(&self) -> Option<WarningCode> {
        match self {
            Self::Sqlite(err) => {
                let lower = err.to_string().to_ascii_lowercase();
                if lower.contains("database is locked")
                    || lower.contains("database is busy")
                    || lower.contains("sqlite_busy")
                    || lower.contains("sqlite_locked")
                {
                    Some(WarningCode::Locked)
                } else {
                    Some(WarningCode::Corrupt)
                }
            }
            #[cfg(feature = "duckdb")]
            Self::DuckDb(err) => {
                let lower = err.to_string().to_ascii_lowercase();
                if lower.contains("could not set lock on file")
                    || lower.contains("conflicting lock")
                    || lower.contains("database is locked")
                    || lower.contains("database is busy")
                {
                    Some(WarningCode::Locked)
                } else {
                    Some(WarningCode::Corrupt)
                }
            }
            #[cfg(not(feature = "duckdb"))]
            Self::DuckDb(_) => None,
            Self::Parquet(_)
            | Self::Arrow(_)
            | Self::Csv(_)
            | Self::Json(_)
            | Self::Xlsx(_)
            | Self::Hdf5(_)
            | Self::Archive(_) => Some(WarningCode::Corrupt),
            Self::Io(err) if err.kind() == ErrorKind::PermissionDenied => {
                Some(WarningCode::PermissionDenied)
            }
            Self::Io(err)
                if matches!(
                    err.kind(),
                    ErrorKind::InvalidData | ErrorKind::UnexpectedEof
                ) =>
            {
                Some(WarningCode::Corrupt)
            }
            Self::UnsupportedFormat(_) => Some(WarningCode::UnsupportedFormat),
            Self::Encrypted(_) => Some(WarningCode::Encrypted),
            Self::MemberTooLarge(_) => Some(WarningCode::MemberTooLarge),
            Self::ArchiveDepthExceeded(_) => Some(WarningCode::ArchiveDepthExceeded),
            Self::Regex(_)
            | Self::InvalidWhere(_)
            | Self::InvalidArgument(_)
            | Self::Glob(_)
            | Self::Io(_)
            | Self::UnknownFormat(_) => None,
        }
    }
}
