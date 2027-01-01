//! Format dispatch, stream helpers, and shared column-selection helpers.
//!
//! ## Format Adapter Invariants
//! Every adapter wired into [`search_file_cancellable`] and [`crate::scheduler`] must honor:
//! 1. **Scopes:** `opts.scope.{schema, tables, values, metadata}` (and `--schema-only` / `--scope schema` fast-pathing without full data scans where possible).
//! 2. **Column filters (`-c` / `--column`):** exact top-level column filtering via [`column_allowed`].
//! 3. **Typed `--where` predicates:** `COLUMN_GLOB:VALUE` with same-row `AND` semantics across multiple clauses and zero-row skipping when headers/schemas lack matching columns.
//! 4. **Limits & cancellation:** enforce `opts.max_count` across schema + metadata + value matches, poll `cancel` frequently, and maintain strict `-j 1` vs `-j N` parity without event interleaving.
//! 5. **Non-fatal errors & `--no-text`:** surface per-file corruption via `Err(DripError::...)` so the caller emits `SearchEvent::Warning`, and wire `Format::is_text_format` in `model.rs` if applicable.

pub mod archive;
pub mod arrow_ipc;
pub mod container;
pub mod delimited;
#[cfg(feature = "duckdb")]
pub mod duckdb;
pub mod hdf5;
pub mod jsonl;
pub mod parquet;
pub mod sqlite;
pub mod xlsx;

use std::borrow::Cow;
use std::fs::File;
use std::io::{BufRead, BufReader, Read};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow_schema::Schema;
use flate2::read::MultiGzDecoder;

use crate::credentials::{CredentialTarget, PasswordStore};
use crate::error::DripError;
use crate::matcher::{ColumnFilter, Matcher, SearchQuery, TableFilter};
use crate::model::{
    FileStats, Format, MatchKind, SearchEvent, WarningCode, is_gzip_path, is_zstd_path,
};
use crate::text::{
    ArrowScanOptions, NestedPlan, column_allowed, contains_printable_type, contains_text_type,
};

/// Default safety cap for descending into nested struct/list/map/JSON structures.
pub const DEFAULT_MAX_FIELD_DEPTH: usize = 64;

/// Which parts of each file to search.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchScope {
    pub schema: bool,
    pub tables: bool,
    pub values: bool,
    pub metadata: bool,
}

impl SearchScope {
    /// Empty scope with all targets disabled (useful for building custom combinations).
    pub fn none() -> Self {
        Self {
            schema: false,
            tables: false,
            values: false,
            metadata: false,
        }
    }

    /// Search schema targets (table/sheet names and column/nested field names).
    pub fn schema_only() -> Self {
        Self {
            schema: true,
            tables: true,
            values: false,
            metadata: false,
        }
    }

    /// Search only table/sheet names.
    pub fn tables_only() -> Self {
        Self {
            schema: false,
            tables: true,
            values: false,
            metadata: false,
        }
    }

    /// Search only text cell values.
    pub fn values_only() -> Self {
        Self {
            schema: false,
            tables: false,
            values: true,
            metadata: false,
        }
    }

    /// Search only file/container metadata entries.
    pub fn metadata_only() -> Self {
        Self {
            schema: false,
            tables: false,
            values: false,
            metadata: true,
        }
    }
}

impl Default for SearchScope {
    fn default() -> Self {
        Self {
            schema: true,
            tables: true,
            values: true,
            metadata: true,
        }
    }
}

/// Options applied when searching an individual file.
#[derive(Debug, Clone, Default)]
pub struct FileSearchOptions {
    pub scope: SearchScope,
    pub columns: Vec<String>,
    pub icolumns: Vec<String>,
    pub tables: Vec<String>,
    pub all_types: bool,
    pub binary_as_utf8: bool,
    pub max_count: Option<u64>,
    pub max_field_depth: Option<usize>,
    pub parallel: bool,
    pub(crate) collect_row_counts: bool,
    pub(crate) compiled_column_filter: Option<ColumnFilter>,
    pub(crate) compiled_table_filter: Option<TableFilter>,
    pub(crate) passwords: Option<Arc<PasswordStore>>,
}

impl FileSearchOptions {
    pub(crate) fn effective_column_filter(&self) -> Result<Cow<'_, ColumnFilter>, DripError> {
        match &self.compiled_column_filter {
            Some(filter) => Ok(Cow::Borrowed(filter)),
            None => Ok(Cow::Owned(ColumnFilter::new(
                &self.columns,
                &self.icolumns,
            )?)),
        }
    }

    pub(crate) fn effective_table_filter(&self) -> Result<Cow<'_, TableFilter>, DripError> {
        match &self.compiled_table_filter {
            Some(filter) => Ok(Cow::Borrowed(filter)),
            None => Ok(Cow::Owned(TableFilter::new(&self.tables)?)),
        }
    }

    pub(crate) fn password_candidates(&self, target: CredentialTarget<'_>) -> Vec<String> {
        self.passwords
            .as_ref()
            .map(|store| store.candidates(target))
            .unwrap_or_default()
    }

    /// Return bundled Arrow scan flags and nesting cap for record-batch / schema planners.
    pub(crate) fn arrow_scan_options(&self) -> ArrowScanOptions {
        ArrowScanOptions::new(
            self.all_types,
            self.binary_as_utf8,
            self.effective_max_field_depth(),
        )
    }

    /// Return the active nested-field depth cap (`DEFAULT_MAX_FIELD_DEPTH` when unset).
    pub fn effective_max_field_depth(&self) -> usize {
        self.max_field_depth.unwrap_or(DEFAULT_MAX_FIELD_DEPTH)
    }

    /// Return `true` when exceeding the depth limit should emit a per-file warning.
    pub fn warn_on_depth_truncation(&self) -> bool {
        self.max_field_depth.is_none()
    }

    pub(crate) fn depth_truncation_warning(path: &Path) -> SearchEvent {
        SearchEvent::Warning {
            path: path.to_path_buf(),
            archive_path: Vec::new(),
            code: Some(WarningCode::DepthTruncated),
            message: format!(
                "skipped fields nested deeper than default max field depth ({DEFAULT_MAX_FIELD_DEPTH}); use --max-field-depth to adjust"
            ),
        }
    }
}

/// Pass 1 helper for multi-table adapters: emit [`MatchKind::Table`] hits for matching
/// table/sheet names before scanning per-table columns and values.
#[allow(clippy::too_many_arguments)]
pub(crate) fn emit_table_matches<'a>(
    path: &Path,
    archive_path: &[String],
    table_names: impl IntoIterator<Item = Cow<'a, str>>,
    object_type: &str,
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) {
    emit_table_matches_with_rows(
        path,
        archive_path,
        table_names.into_iter().map(|name| (name, None)),
        object_type,
        query,
        col_filter,
        opts,
        stats,
        cancel,
        sink,
    );
}

/// Pass 1 helper for multi-table adapters that also supply optional metadata-fast row counts.
#[allow(clippy::too_many_arguments)]
pub(crate) fn emit_table_matches_with_rows<'a>(
    path: &Path,
    archive_path: &[String],
    tables: impl IntoIterator<Item = (Cow<'a, str>, Option<u64>)>,
    object_type: &str,
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) {
    use std::sync::atomic::Ordering;

    let SearchQuery::Pattern(matcher) = query else {
        return;
    };
    if !opts.scope.tables || !col_filter.is_empty() {
        return;
    }
    let table_filter = opts.effective_table_filter().ok();
    for (name, rows) in tables {
        if let Some(ref tf) = table_filter
            && !tf.matches_named(name.as_ref())
        {
            continue;
        }
        if cancel.load(Ordering::Relaxed)
            || opts
                .max_count
                .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }
        let spans = matcher.find_spans(name.as_ref());
        if !spans.is_empty() {
            stats.schema_matches += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                archive_path: archive_path.to_vec(),
                table: Some(name.into_owned()),
                kind: MatchKind::Table {
                    object_type: object_type.to_owned(),
                    spans,
                    rows: if opts.collect_row_counts { rows } else { None },
                },
            });
        }
    }
}

/// Search a single file according to `format` and emit [`SearchEvent::Match`] events.
pub fn search_file(
    path: &Path,
    format: Format,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let never_cancel = AtomicBool::new(false);
    let query = SearchQuery::Pattern(matcher.clone());
    search_file_cancellable(path, format, &query, opts, &never_cancel, sink)
}

/// Open `path` as a buffered reader, wrapping in [`MultiGzDecoder`] or `zstd` decoder
/// when the extension is `.gz` or `.zst`.
pub(crate) fn open_maybe_compressed_bufread(path: &Path) -> Result<Box<dyn BufRead>, DripError> {
    let file = File::open(path)?;
    let reader = BufReader::with_capacity(64 * 1024, file);
    if is_gzip_path(path) {
        Ok(Box::new(BufReader::with_capacity(
            64 * 1024,
            MultiGzDecoder::new(reader),
        )))
    } else if is_zstd_path(path) {
        let decoder = zstd::stream::read::Decoder::new(reader)?;
        Ok(Box::new(BufReader::with_capacity(64 * 1024, decoder)))
    } else {
        Ok(Box::new(reader))
    }
}

/// Unwrap a gzip or zstd archive member stream when `member_name` ends with `.gz` or `.zst`.
/// Returns `Ok(Some(decoder))` when compressed, or `Ok(None)` for plain uncompressed members.
pub(crate) fn unwrap_member_stream_read<'a, R: Read + 'a>(
    member_name: &str,
    reader: R,
) -> Result<Option<Box<dyn Read + 'a>>, DripError> {
    let lower = member_name.to_ascii_lowercase();
    if lower.ends_with(".gz") {
        Ok(Some(Box::new(MultiGzDecoder::new(reader))))
    } else if lower.ends_with(".zst") {
        let decoder = zstd::stream::read::Decoder::new(reader)?;
        Ok(Some(Box::new(decoder)))
    } else {
        Ok(None)
    }
}

pub(crate) fn search_file_cancellable(
    path: &Path,
    format: Format,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    if matches!(
        format,
        Format::Parquet
            | Format::ArrowIpc
            | Format::Csv
            | Format::Tsv
            | Format::Jsonl
            | Format::Json
    ) && !opts.effective_table_filter()?.allows_unnamed()
    {
        return Ok(FileStats::default());
    }
    match format {
        Format::Parquet => parquet::search_parquet_cancellable(path, query, opts, cancel, sink),
        Format::ArrowIpc => {
            arrow_ipc::search_arrow_ipc_cancellable(path, query, opts, cancel, sink)
        }
        Format::Csv => {
            delimited::search_delimited_cancellable(path, b',', query, opts, cancel, sink)
        }
        Format::Tsv => {
            delimited::search_delimited_cancellable(path, b'\t', query, opts, cancel, sink)
        }
        Format::Jsonl => jsonl::search_jsonl_cancellable(path, query, opts, cancel, sink),
        Format::Json => jsonl::search_json_cancellable(path, query, opts, cancel, sink),
        Format::Sqlite => sqlite::search_sqlite_cancellable(path, query, opts, cancel, sink),
        Format::Xlsx => xlsx::search_xlsx_cancellable(path, query, opts, cancel, sink),
        Format::Hdf5 => hdf5::search_hdf5_cancellable(path, query, opts, cancel, sink),
        #[cfg(feature = "duckdb")]
        Format::DuckDb => duckdb::search_duckdb_cancellable(path, query, opts, cancel, sink),
        #[cfg(not(feature = "duckdb"))]
        Format::DuckDb => Err(DripError::DuckDb(
            "DuckDB support is disabled in this build (rebuild with `--features duckdb`)"
                .to_owned(),
        )),
    }
}

pub(crate) fn head_file_cancellable(
    path: &Path,
    format: Format,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    match format {
        Format::Parquet => parquet::head_parquet_cancellable(path, opts, cancel),
        Format::ArrowIpc => arrow_ipc::head_arrow_ipc_cancellable(path, opts, cancel),
        Format::Csv => delimited::head_delimited_cancellable(path, b',', opts, cancel),
        Format::Tsv => delimited::head_delimited_cancellable(path, b'\t', opts, cancel),
        Format::Jsonl => jsonl::head_jsonl_cancellable(path, opts, cancel),
        Format::Json => jsonl::head_json_cancellable(path, opts, cancel),
        Format::Sqlite => sqlite::head_sqlite_cancellable(path, opts, cancel),
        Format::Xlsx => xlsx::head_xlsx_cancellable(path, opts, cancel),
        Format::Hdf5 => hdf5::head_hdf5_cancellable(path, opts, cancel),
        #[cfg(feature = "duckdb")]
        Format::DuckDb => duckdb::head_duckdb_cancellable(path, opts, cancel),
        #[cfg(not(feature = "duckdb"))]
        Format::DuckDb => Err(DripError::DuckDb(
            "DuckDB support is disabled in this build (rebuild with `--features duckdb`)"
                .to_owned(),
        )),
    }
}

/// Select top-level Arrow column indices for pattern search (`all_types` includes non-text printable scalars)
/// filtered by `column_filter`.
pub fn select_pattern_column_indices(
    schema: &Schema,
    column_filter: &[String],
    all_types: bool,
) -> Vec<usize> {
    schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            let type_ok = if all_types {
                contains_printable_type(field.data_type())
            } else {
                contains_text_type(field.data_type())
            };
            type_ok && column_allowed(field.name(), column_filter)
        })
        .map(|(idx, _)| idx)
        .collect()
}

/// Select top-level Arrow column indices containing UTF-8 text (directly or nested)
/// and allowed by `column_filter`.
pub fn select_text_column_indices(schema: &Schema, column_filter: &[String]) -> Vec<usize> {
    select_pattern_column_indices(schema, column_filter, false)
}

pub(crate) fn select_pattern_column_indices_filtered(
    schema: &Schema,
    col_filter: &ColumnFilter,
    scan: ArrowScanOptions,
    depth_truncated: &mut bool,
) -> Vec<usize> {
    schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            NestedPlan::build_root(
                field.data_type(),
                field.name(),
                col_filter,
                scan,
                depth_truncated,
            )
            .is_some()
        })
        .map(|(idx, _)| idx)
        .collect()
}
