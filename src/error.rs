//! Error types for `dripgrep`.

use std::path::PathBuf;

use thiserror::Error;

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
}
