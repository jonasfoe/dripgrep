//! Systematic archive & container traversal (`.tar`, `.zip`, `.mzpeak`, `.tacozip`, `.tar.gz`/`.tgz`, `.tar.zst`/`.tzst`).
//!
//! Uncompressed `.tar`, `Stored` `.zip`, `.mzpeak`, and `.tacozip` members use zero-extraction
//! [`FileSlice`] / [`FileSliceCursor`] reads where supported (Parquet, Arrow IPC,
//! Excel `.xlsx`, and streaming text), while compressed members (`-z` or explicit
//! single-file archive arguments) stream in bounded memory or spill to a concurrency-capped
//! temporary file.

use std::fs::File;
use std::io::{self, BufReader, Cursor, Read, Seek, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use bytes::Bytes;
use flate2::read::MultiGzDecoder;
use serde_json::Value;
use tar::{Archive as TarArchive, EntryType};
use tempfile::{NamedTempFile, TempPath};
use zip::ZipArchive;
use zip::result::ZipError;

use crate::credentials::CredentialTarget;
use crate::error::DripError;
use crate::format::arrow_ipc::search_arrow_ipc_reader;
use crate::format::container::{ByteRange, FileSlice, FileSliceCursor, normalize_archive_member};
use crate::format::delimited::search_delimited_reader;
#[cfg(feature = "duckdb")]
use crate::format::duckdb::search_duckdb_file;
use crate::format::hdf5::{search_hdf5_bytes, search_hdf5_path};
use crate::format::jsonl::{search_json_reader, search_jsonl_reader};
use crate::format::parquet::{ParquetPlan, prepare_parquet_source, search_parquet_reader};
use crate::format::sqlite::search_sqlite_file;
use crate::format::xlsx::search_xlsx_reader;
use crate::format::{FileSearchOptions, wrap_member_stream_bufread};
use crate::matcher::SearchQuery;
use crate::model::{
    ArchiveKind, EngineClass, FileStats, Format, SearchEvent, WarningCode, format_from_db_magic,
};
use crate::scheduler::EngineBudget;
use crate::text::search_metadata_for_table;
use crate::walk::WalkOptions;

/// Default per-member decompression/extraction ceiling (`512 MiB`).
pub const DEFAULT_MAX_ARCHIVE_MEMBER_SIZE: u64 = 512 * 1024 * 1024;
/// Default nested archive-in-archive recursion depth (`1`).
pub const DEFAULT_MAX_ARCHIVE_DEPTH: usize = 1;
/// Default global concurrent temporary-file spill budget (`2 GiB`).
pub const DEFAULT_MAX_CONCURRENT_TEMP_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Members up to `64 MiB` are buffered in memory before spilling to a temp file.
const IN_MEMORY_EXTRACT_THRESHOLD: u64 = 64 * 1024 * 1024;
/// Max bytes read for JSON container manifests (`16 MiB`).
const MAX_MANIFEST_BYTES: u64 = 16 * 1024 * 1024;
/// Sentinel message used inside `io::Error::Other` to signal `MemberTooLarge`.
const MEMBER_TOO_LARGE_SENTINEL: &str = "__DRIPGREP_MEMBER_TOO_LARGE__";

/// Archive traversal options derived from CLI flags or [`crate::SearchConfig`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ArchiveOptions {
    /// Maximum decompressed/extracted bytes allowed per archive member (`0` = unlimited).
    pub max_member_size: u64,
    /// Maximum archive-in-archive nesting depth (`0` = top-level archive members only).
    pub max_depth: usize,
}

impl Default for ArchiveOptions {
    fn default() -> Self {
        Self {
            max_member_size: DEFAULT_MAX_ARCHIVE_MEMBER_SIZE,
            max_depth: DEFAULT_MAX_ARCHIVE_DEPTH,
        }
    }
}

/// Parse a human byte-size string (`0`, `512M`, `1G`, `64KiB`, etc.) using 1024-based units.
pub fn parse_byte_size(raw: &str) -> Result<u64, DripError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DripError::InvalidArgument(
            "byte size cannot be empty".to_owned(),
        ));
    }
    let split_idx = trimmed
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(trimmed.len());
    let (num_part, suffix) = trimmed.split_at(split_idx);
    if num_part.is_empty() {
        return Err(DripError::InvalidArgument(format!(
            "invalid byte size '{raw}'"
        )));
    }
    let base: u64 = num_part
        .parse()
        .map_err(|_| DripError::InvalidArgument(format!("invalid byte size '{raw}'")))?;
    let mult: u64 = match suffix.trim().to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        _ => {
            return Err(DripError::InvalidArgument(format!(
                "invalid byte size suffix in '{raw}' (expected B, K, M, or G)"
            )));
        }
    };
    base.checked_mul(mult)
        .ok_or_else(|| DripError::InvalidArgument(format!("byte size '{raw}' overflows u64")))
}

/// Shared concurrency guard bounding total temporary disk spill across worker threads.
pub(crate) struct TempSpillBudget {
    max_bytes: u64,
    used: Mutex<u64>,
    cv: Condvar,
}

pub(crate) struct TempSpillPermit<'a> {
    budget: &'a TempSpillBudget,
    bytes: u64,
}

impl Drop for TempSpillPermit<'_> {
    fn drop(&mut self) {
        if let Ok(mut used) = self.budget.used.lock() {
            *used = used.saturating_sub(self.bytes);
            self.budget.cv.notify_all();
        }
    }
}

impl TempSpillBudget {
    pub(crate) fn new(max_bytes: u64) -> Self {
        Self {
            max_bytes: max_bytes.max(1),
            used: Mutex::new(0),
            cv: Condvar::new(),
        }
    }

    pub(crate) fn acquire(&self, bytes: u64, cancel: &AtomicBool) -> Option<TempSpillPermit<'_>> {
        let charge = bytes.max(1);
        let mut used = self.used.lock().unwrap();
        // Allow at least one active spill even if a single member exceeds `max_bytes`
        // (e.g., when the user explicitly raised `--max-archive-member-size`).
        while *used > 0 && used.saturating_add(charge) > self.max_bytes {
            if cancel.load(Ordering::Acquire) {
                return None;
            }
            used = self.cv.wait(used).unwrap();
        }
        if cancel.load(Ordering::Acquire) {
            return None;
        }
        *used = used.saturating_add(charge);
        Some(TempSpillPermit {
            budget: self,
            bytes: charge,
        })
    }

    pub(crate) fn notify_cancel(&self) {
        let _used = self.used.lock().unwrap();
        self.cv.notify_all();
    }
}

struct BoundedReader<R> {
    inner: R,
    max_bytes: u64,
    bytes_read: u64,
    cancel: *const AtomicBool,
}

// SAFETY: `cancel` points to a `'static`/scoped `AtomicBool` alive for the duration of the read.
unsafe impl<R: Send> Send for BoundedReader<R> {}

impl<R: Read> BoundedReader<R> {
    fn new(inner: R, max_bytes: u64, cancel: &AtomicBool) -> Self {
        Self {
            inner,
            max_bytes,
            bytes_read: 0,
            cancel: cancel as *const AtomicBool,
        }
    }
}

impl<R: Read> Read for BoundedReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        // SAFETY: `cancel` outlives `BoundedReader`.
        if unsafe { &*self.cancel }.load(Ordering::Relaxed) {
            return Err(io::Error::new(io::ErrorKind::Interrupted, "cancelled"));
        }
        let n = self.inner.read(buf)?;
        self.bytes_read = self.bytes_read.saturating_add(n as u64);
        if self.max_bytes > 0 && self.bytes_read > self.max_bytes {
            return Err(io::Error::other(MEMBER_TOO_LARGE_SENTINEL));
        }
        Ok(n)
    }
}

fn is_member_too_large_io(err: &io::Error) -> bool {
    err.to_string().contains(MEMBER_TOO_LARGE_SENTINEL)
}

fn map_member_error(err: DripError, max_member_size: u64) -> DripError {
    match &err {
        DripError::Io(io_err) if is_member_too_large_io(io_err) => DripError::MemberTooLarge(
            format!("archive member exceeded max size limit ({max_member_size} bytes)"),
        ),
        DripError::Csv(csv_err) if csv_err.to_string().contains(MEMBER_TOO_LARGE_SENTINEL) => {
            DripError::MemberTooLarge(format!(
                "archive member exceeded max size limit ({max_member_size} bytes)"
            ))
        }
        DripError::Json(json_err) if json_err.to_string().contains(MEMBER_TOO_LARGE_SENTINEL) => {
            DripError::MemberTooLarge(format!(
                "archive member exceeded max size limit ({max_member_size} bytes)"
            ))
        }
        _ => err,
    }
}

enum ExtractedData<'a> {
    Memory(Vec<u8>),
    TempFile(TempPath, #[allow(dead_code)] TempSpillPermit<'a>),
}

fn extract_bounded<'a, R: Read>(
    mut reader: R,
    max_size: u64,
    spill_budget: &'a TempSpillBudget,
    cancel: &AtomicBool,
) -> Result<Option<ExtractedData<'a>>, DripError> {
    let mut mem = Vec::new();
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;
    let mut temp_out: Option<(NamedTempFile, TempSpillPermit<'a>)> = None;

    loop {
        if cancel.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let n = reader.read(&mut buf).map_err(|err| {
            if is_member_too_large_io(&err) {
                DripError::MemberTooLarge(format!(
                    "archive member exceeded max size limit ({max_size} bytes)"
                ))
            } else {
                DripError::Io(err)
            }
        })?;
        if n == 0 {
            break;
        }
        total = total.saturating_add(n as u64);
        if max_size > 0 && total > max_size {
            return Err(DripError::MemberTooLarge(format!(
                "archive member exceeded max size limit ({max_size} bytes)"
            )));
        }

        if let Some((ref mut tf, _)) = temp_out {
            use std::io::Write;
            tf.write_all(&buf[..n])?;
        } else if total <= IN_MEMORY_EXTRACT_THRESHOLD {
            mem.extend_from_slice(&buf[..n]);
        } else {
            let spill_estimate = if max_size > 0 {
                max_size
            } else {
                IN_MEMORY_EXTRACT_THRESHOLD * 4
            };
            let Some(permit) = spill_budget.acquire(spill_estimate, cancel) else {
                return Ok(None);
            };
            let mut tf = NamedTempFile::new()?;
            use std::io::Write;
            tf.write_all(&mem)?;
            tf.write_all(&buf[..n])?;
            mem = Vec::new();
            temp_out = Some((tf, permit));
        }
    }

    if let Some((mut tf, permit)) = temp_out {
        use std::io::Write;
        tf.flush()?;
        Ok(Some(ExtractedData::TempFile(tf.into_temp_path(), permit)))
    } else {
        Ok(Some(ExtractedData::Memory(mem)))
    }
}

#[allow(clippy::too_many_arguments)]
fn search_hdf5_bounded_member<R: Read>(
    reader: R,
    outer_path: &Path,
    child_path: &[String],
    query: &SearchQuery,
    file_opts: &FileSearchOptions,
    max_size: u64,
    spill_budget: &TempSpillBudget,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    match extract_bounded(reader, max_size, spill_budget, cancel)? {
        None => Ok(FileStats::default()),
        Some(ExtractedData::Memory(vec)) => {
            search_hdf5_bytes(outer_path, child_path, vec, query, file_opts, cancel, sink)
        }
        Some(ExtractedData::TempFile(tf, _permit)) => {
            search_hdf5_path(outer_path, child_path, &tf, query, file_opts, cancel, sink)
        }
    }
}

fn extract_to_temp_file<'a, R: Read>(
    mut reader: R,
    max_size: u64,
    spill_budget: &'a TempSpillBudget,
    cancel: &AtomicBool,
) -> Result<Option<(TempPath, TempSpillPermit<'a>)>, DripError> {
    let spill_estimate = if max_size > 0 {
        max_size.min(DEFAULT_MAX_ARCHIVE_MEMBER_SIZE)
    } else {
        DEFAULT_MAX_ARCHIVE_MEMBER_SIZE
    };
    let Some(permit) = spill_budget.acquire(spill_estimate, cancel) else {
        return Ok(None);
    };
    let mut tf = NamedTempFile::new()?;
    let mut buf = [0u8; 64 * 1024];
    let mut total = 0u64;

    loop {
        if cancel.load(Ordering::Relaxed) {
            return Ok(None);
        }
        let n = reader.read(&mut buf).map_err(|err| {
            if is_member_too_large_io(&err) {
                DripError::MemberTooLarge(format!(
                    "archive member exceeded max size limit ({max_size} bytes)"
                ))
            } else {
                DripError::Io(err)
            }
        })?;
        if n == 0 {
            break;
        }
        total = total.saturating_add(n as u64);
        if max_size > 0 && total > max_size {
            return Err(DripError::MemberTooLarge(format!(
                "archive member exceeded max size limit ({max_size} bytes)"
            )));
        }
        tf.write_all(&buf[..n])?;
    }

    tf.flush()?;
    Ok(Some((tf.into_temp_path(), permit)))
}

fn accept_member_format(fmt: Format, walk: &WalkOptions) -> bool {
    if !walk.include_types.is_empty() {
        if !walk.include_types.contains(&fmt) {
            return false;
        }
    } else if !fmt.default_enabled() {
        return false;
    }
    if walk.exclude_types.contains(&fmt) {
        return false;
    }
    if walk.no_text && fmt.is_text_format() {
        return false;
    }
    true
}

fn might_accept_db_member(walk: &WalkOptions) -> bool {
    if walk.include_types.is_empty() {
        !walk.exclude_types.contains(&Format::Sqlite)
            || !walk.exclude_types.contains(&Format::DuckDb)
    } else {
        walk.include_types.contains(&Format::Sqlite)
            || walk.include_types.contains(&Format::DuckDb)
    }
}

fn is_container_json_manifest(outer_kind: ArchiveKind, normalized_member: &str) -> bool {
    let lower = normalized_member.to_ascii_lowercase();
    match outer_kind {
        ArchiveKind::MzPeak => {
            lower == "mzpeak_index.json" || lower.ends_with("/mzpeak_index.json")
        }
        ArchiveKind::TacoZip => {
            lower == "collection.json" || lower.ends_with("/collection.json")
        }
        _ => false,
    }
}

fn flatten_json_manifest(prefix: &str, val: &Value, out: &mut Vec<(String, String)>) {
    match val {
        Value::Object(map) => {
            for (k, v) in map {
                let next = if prefix.is_empty() {
                    k.clone()
                } else {
                    format!("{prefix}.{k}")
                };
                flatten_json_manifest(&next, v, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                let next = if prefix.is_empty() {
                    "[]".to_owned()
                } else {
                    format!("{prefix}[]")
                };
                flatten_json_manifest(&next, item, out);
            }
        }
        Value::String(s) => out.push((prefix.to_owned(), s.clone())),
        Value::Number(n) => out.push((prefix.to_owned(), n.to_string())),
        Value::Bool(b) => out.push((prefix.to_owned(), b.to_string())),
        Value::Null => {}
    }
}

fn is_zip_encrypted_error(err: &ZipError) -> bool {
    matches!(
        err,
        ZipError::InvalidPassword | ZipError::UnsupportedArchive(ZipError::PASSWORD_REQUIRED)
    )
}

fn make_archive_warning(
    outer_path: &Path,
    archive_path: Vec<String>,
    code: Option<WarningCode>,
    message: String,
) -> Vec<SearchEvent> {
    vec![SearchEvent::Warning {
        path: outer_path.to_path_buf(),
        archive_path,
        code,
        message,
    }]
}

fn make_member_fatal(
    outer_path: &Path,
    archive_path: Vec<String>,
    format: Format,
    err: DripError,
) -> Vec<SearchEvent> {
    vec![
        SearchEvent::Begin {
            path: outer_path.to_path_buf(),
            archive_path: archive_path.clone(),
            format,
        },
        SearchEvent::Warning {
            path: outer_path.to_path_buf(),
            archive_path,
            code: err.warning_code(),
            message: err.to_string(),
        },
    ]
}

fn emit_member_result(
    outer_path: &Path,
    archive_path: Vec<String>,
    format: Format,
    result: Result<FileStats, DripError>,
    inner_events: Vec<SearchEvent>,
    max_member_size: u64,
    emit: &mut dyn FnMut(Vec<SearchEvent>),
) {
    match result {
        Ok(stats) => {
            let mut events = Vec::with_capacity(inner_events.len() + 2);
            events.push(SearchEvent::Begin {
                path: outer_path.to_path_buf(),
                archive_path: archive_path.clone(),
                format,
            });
            for mut ev in inner_events {
                ev.set_archive_path(archive_path.clone());
                events.push(ev);
            }
            events.push(SearchEvent::End {
                path: outer_path.to_path_buf(),
                archive_path,
                stats,
            });
            emit(events);
        }
        Err(err) => {
            let mapped = map_member_error(err, max_member_size);
            emit(make_member_fatal(outer_path, archive_path, format, mapped));
        }
    }
}

/// Search an archive container (`tar`, `zip`, `mzpeak`, `tacozip`, `tar.gz`, `tar.zst`) at `path`.
///
/// Each scanned inner data member is emitted atomically as a complete `Vec<SearchEvent>`
/// (`Begin -> Match* -> (Warning) -> End` or `Begin -> Warning`), while archive-level
/// notices (such as `CompressedArchiveSkipped` or corrupt outer archive headers) emit
/// a standalone `SearchEvent::Warning`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn search_archive_cancellable(
    path: &Path,
    kind: ArchiveKind,
    explicit_file: bool,
    query: &SearchQuery,
    walk_opts: &WalkOptions,
    file_opts: &FileSearchOptions,
    archive_opts: ArchiveOptions,
    engine_budget: &EngineBudget,
    spill_budget: &TempSpillBudget,
    cancel: &AtomicBool,
    emit: &mut dyn FnMut(Vec<SearchEvent>),
) {
    if cancel.load(Ordering::Relaxed) || walk_opts.no_archives {
        return;
    }

    let allow_compressed = walk_opts.search_zip || explicit_file;
    if kind.is_compressed_container() && !allow_compressed {
        return;
    }

    let mut ctx = ArchiveContext {
        outer_path: path,
        outer_kind: kind,
        allow_compressed,
        query,
        walk_opts,
        file_opts,
        archive_opts,
        engine_budget,
        spill_budget,
        cancel,
        emit,
    };

    let res = match kind {
        ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip => match File::open(path) {
            Ok(file) => ctx.scan_zip_archive(file, true, Vec::new(), 0),
            Err(err) => Err(DripError::Io(err)),
        },
        ArchiveKind::Tar => match File::open(path) {
            Ok(file) => ctx.scan_tar_archive(file, true, Vec::new(), 0),
            Err(err) => Err(DripError::Io(err)),
        },
        ArchiveKind::TarGz => match File::open(path) {
            Ok(file) => {
                let decoder = MultiGzDecoder::new(BufReader::with_capacity(64 * 1024, file));
                ctx.scan_tar_archive(decoder, false, Vec::new(), 0)
            }
            Err(err) => Err(DripError::Io(err)),
        },
        ArchiveKind::TarZst => match File::open(path) {
            Ok(file) => match zstd::stream::read::Decoder::new(BufReader::with_capacity(64 * 1024, file)) {
                Ok(decoder) => ctx.scan_tar_archive(decoder, false, Vec::new(), 0),
                Err(err) => Err(DripError::Io(err)),
            },
            Err(err) => Err(DripError::Io(err)),
        },
    };

    if let Err(err) = res
        && !cancel.load(Ordering::Relaxed)
    {
        let code = err.warning_code().or(Some(WarningCode::Corrupt));
        (ctx.emit)(make_archive_warning(
            path,
            Vec::new(),
            code,
            err.to_string(),
        ));
    }
}

/// A single pull-based work item inside a random-access archive (`.zip`, `.mzpeak`, `.tar`).
pub(crate) enum ArchiveTask {
    ZeroCopyData {
        child_path: Vec<String>,
        member_name: String,
        range: ByteRange,
    },
    ZeroCopyNestedArchive {
        child_path: Vec<String>,
        kind: ArchiveKind,
        range: ByteRange,
    },
    ZipEntry {
        index: usize,
        child_path: Vec<String>,
        member_name: String,
        nested_kind: Option<ArchiveKind>,
        encrypted: bool,
        known_fmt: Option<Format>,
        size_hint: u64,
    },
}

impl ArchiveTask {
    fn size_hint(&self) -> u64 {
        match self {
            Self::ZeroCopyData { range, .. } | Self::ZeroCopyNestedArchive { range, .. } => {
                range.len
            }
            Self::ZipEntry { size_hint, .. } => *size_hint,
        }
    }
}

/// Indexed task pool and pooled `ZipArchive<File>` handles for an open random-access archive.
pub(crate) struct ArchiveWorkPool {
    pub(crate) outer_path: PathBuf,
    pub(crate) outer_kind: ArchiveKind,
    pub(crate) allow_compressed: bool,
    tasks: Vec<ArchiveTask>,
    next_index: AtomicUsize,
    zip_handles: Mutex<Vec<ZipArchive<File>>>,
}

impl ArchiveWorkPool {
    pub(crate) fn len(&self) -> usize {
        self.tasks.len()
    }

    pub(crate) fn has_remaining(&self) -> bool {
        self.next_index.load(Ordering::Acquire) < self.tasks.len()
    }

    pub(crate) fn pop_next(&self) -> Option<usize> {
        let idx = self.next_index.fetch_add(1, Ordering::AcqRel);
        if idx < self.tasks.len() {
            Some(idx)
        } else {
            None
        }
    }

    pub(crate) fn checkout_zip(&self) -> Result<ZipArchive<File>, DripError> {
        if let Ok(mut handles) = self.zip_handles.lock()
            && let Some(archive) = handles.pop()
        {
            return Ok(archive);
        }
        let file = File::open(&self.outer_path)?;
        ZipArchive::new(file)
            .map_err(|e| DripError::Archive(format!("failed to read ZIP archive: {e}")))
    }

    pub(crate) fn checkin_zip(&self, archive: ZipArchive<File>) {
        if let Ok(mut handles) = self.zip_handles.lock() {
            handles.push(archive);
        }
    }

    #[cfg(test)]
    pub(crate) fn empty_for_test(outer_path: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            outer_path,
            outer_kind: ArchiveKind::Zip,
            allow_compressed: false,
            tasks: Vec::new(),
            next_index: AtomicUsize::new(0),
            zip_handles: Mutex::new(Vec::new()),
        })
    }
}

pub(crate) struct IndexArchiveResult {
    pub(crate) immediate_events: Vec<Vec<SearchEvent>>,
    pub(crate) pool: Option<Arc<ArchiveWorkPool>>,
}

pub(crate) enum ArchiveTaskResult {
    Completed(Vec<Vec<SearchEvent>>),
    ParquetFanOut {
        outer_path: PathBuf,
        archive_path: Vec<String>,
        range: ByteRange,
        plan: Box<ParquetPlan>,
    },
}

/// Index a random-access archive (`.zip`, `.mzpeak`, uncompressed `.tar`) once and
/// return immediate warnings/manifests plus a pull-based [`ArchiveWorkPool`] sorted LPT.
#[allow(clippy::too_many_arguments)]
pub(crate) fn index_random_access_archive(
    path: &Path,
    kind: ArchiveKind,
    explicit_file: bool,
    query: &SearchQuery,
    walk_opts: &WalkOptions,
    file_opts: &FileSearchOptions,
    archive_opts: ArchiveOptions,
    engine_budget: &EngineBudget,
    spill_budget: &TempSpillBudget,
    cancel: &AtomicBool,
) -> IndexArchiveResult {
    let mut immediate_events = Vec::new();
    if cancel.load(Ordering::Relaxed) || walk_opts.no_archives {
        return IndexArchiveResult {
            immediate_events,
            pool: None,
        };
    }

    let allow_compressed = walk_opts.search_zip || explicit_file;
    let mut tasks = Vec::new();
    let mut initial_zip_handle = None;

    match kind {
        ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip => {
            let file = match File::open(path) {
                Ok(f) => f,
                Err(err) => {
                    let msg = format!("failed to open archive '{}': {err}", path.display());
                    immediate_events.push(make_archive_warning(
                        path,
                        Vec::new(),
                        DripError::Io(err).warning_code().or(Some(WarningCode::Corrupt)),
                        msg,
                    ));
                    return IndexArchiveResult {
                        immediate_events,
                        pool: None,
                    };
                }
            };
            let mut archive = match ZipArchive::new(file) {
                Ok(a) => a,
                Err(err) => {
                    immediate_events.push(make_archive_warning(
                        path,
                        Vec::new(),
                        Some(WarningCode::Corrupt),
                        format!("failed to read ZIP archive: {err}"),
                    ));
                    return IndexArchiveResult {
                        immediate_events,
                        pool: None,
                    };
                }
            };

            let mut skipped_compressed = 0u64;
            let len = archive.len();
            for i in 0..len {
                if cancel.load(Ordering::Relaxed) {
                    break;
                }

                let (normalized_member, compression, encrypted, uncompressed_size) = {
                    let entry = match archive.by_index_data(i) {
                        Ok(e) => e,
                        Err(_) => continue,
                    };
                    if entry.is_dir() || entry.is_symlink() {
                        continue;
                    }
                    let Ok(raw_name) = entry.name() else {
                        continue;
                    };
                    let Some(norm) = normalize_archive_member(&raw_name) else {
                        continue;
                    };
                    (norm, entry.compression(), entry.encrypted(), entry.size())
                };

                let child_path = vec![normalized_member.clone()];
                let is_stored = compression == zip::CompressionMethod::Stored;

                // 1. Nested archive member
                if let Some(nested_kind) = ArchiveKind::from_name(&normalized_member) {
                    if (nested_kind.is_compressed_container() || !is_stored) && !allow_compressed {
                        skipped_compressed += 1;
                        continue;
                    }
                    if archive_opts.max_depth == 0 {
                        immediate_events.push(make_archive_warning(
                            path,
                            child_path,
                            Some(WarningCode::ArchiveDepthExceeded),
                            format!(
                                "skipped nested archive exceeding max archive depth ({})",
                                archive_opts.max_depth
                            ),
                        ));
                        continue;
                    }
                    if !encrypted && is_stored
                        && let Some(offset) =
                            archive.by_index_raw(i).ok().and_then(|raw| raw.data_start())
                    {
                        tasks.push(ArchiveTask::ZeroCopyNestedArchive {
                            child_path,
                            kind: nested_kind,
                            range: ByteRange {
                                offset,
                                len: uncompressed_size,
                            },
                        });
                        continue;
                    }
                    tasks.push(ArchiveTask::ZipEntry {
                        index: i,
                        child_path,
                        member_name: normalized_member,
                        nested_kind: Some(nested_kind),
                        encrypted,
                        known_fmt: None,
                        size_hint: uncompressed_size,
                    });
                    continue;
                }

                // 2. Special container JSON manifest metadata (mzpeak_index.json / COLLECTION.json)
                if is_container_json_manifest(kind, &normalized_member) {
                    if !is_stored && !allow_compressed {
                        skipped_compressed += 1;
                        continue;
                    }
                    if !encrypted && let Ok(mut zf) = archive.by_index(i) {
                        let mut ctx = ArchiveContext {
                            outer_path: path,
                            outer_kind: kind,
                            allow_compressed,
                            query,
                            walk_opts,
                            file_opts,
                            archive_opts,
                            engine_budget,
                            spill_budget,
                            cancel,
                            emit: &mut |ev| immediate_events.push(ev),
                        };
                        let _ =
                            ctx.search_mzpeak_manifest_stream(&child_path, &mut zf, !is_stored);
                        continue;
                    }
                }

                // 3. Regular data member (or .db needing magic sniffing)
                let is_db = normalized_member.to_ascii_lowercase().ends_with(".db");
                let known_fmt = Format::from_member_name(&normalized_member);
                if !is_db {
                    let Some(fmt) = known_fmt else {
                        continue;
                    };
                    if !accept_member_format(fmt, walk_opts) {
                        continue;
                    }
                } else if !might_accept_db_member(walk_opts) {
                    continue;
                }

                if !is_stored && !allow_compressed {
                    skipped_compressed += 1;
                    continue;
                }

                if !encrypted && is_stored
                    && let Some(offset) =
                        archive.by_index_raw(i).ok().and_then(|raw| raw.data_start())
                {
                    tasks.push(ArchiveTask::ZeroCopyData {
                        child_path,
                        member_name: normalized_member,
                        range: ByteRange {
                            offset,
                            len: uncompressed_size,
                        },
                    });
                    continue;
                }

                tasks.push(ArchiveTask::ZipEntry {
                    index: i,
                    child_path,
                    member_name: normalized_member,
                    nested_kind: None,
                    encrypted,
                    known_fmt,
                    size_hint: uncompressed_size,
                });
            }

            if skipped_compressed > 0 && !cancel.load(Ordering::Relaxed) {
                immediate_events.push(make_archive_warning(
                    path,
                    Vec::new(),
                    Some(WarningCode::CompressedArchiveSkipped),
                    format!(
                        "skipped {skipped_compressed} compressed archive member(s); pass -z to search compressed archives"
                    ),
                ));
            }

            if tasks.iter().any(|t| matches!(t, ArchiveTask::ZipEntry { .. })) {
                initial_zip_handle = Some(archive);
            }
        }
        ArchiveKind::Tar => {
            let file = match File::open(path) {
                Ok(f) => f,
                Err(err) => {
                    let msg = format!("failed to open archive '{}': {err}", path.display());
                    immediate_events.push(make_archive_warning(
                        path,
                        Vec::new(),
                        DripError::Io(err).warning_code().or(Some(WarningCode::Corrupt)),
                        msg,
                    ));
                    return IndexArchiveResult {
                        immediate_events,
                        pool: None,
                    };
                }
            };
            let mut archive = TarArchive::new(file);
            let entries = match archive.entries_with_seek() {
                Ok(e) => e,
                Err(err) => {
                    immediate_events.push(make_archive_warning(
                        path,
                        Vec::new(),
                        Some(WarningCode::Corrupt),
                        format!("failed to read TAR archive: {err}"),
                    ));
                    return IndexArchiveResult {
                        immediate_events,
                        pool: None,
                    };
                }
            };

            let mut skipped_compressed = 0u64;
            for entry_res in entries {
                if cancel.load(Ordering::Relaxed) {
                    break;
                }
                let entry = match entry_res {
                    Ok(e) => e,
                    Err(err) => {
                        immediate_events.push(make_archive_warning(
                            path,
                            Vec::new(),
                            Some(WarningCode::Corrupt),
                            format!("corrupt TAR entry: {err}"),
                        ));
                        break;
                    }
                };
                if !matches!(
                    entry.header().entry_type(),
                    EntryType::Regular | EntryType::Continuous
                ) {
                    continue;
                }
                let raw_str = match entry.path() {
                    Ok(p) => p.to_string_lossy().into_owned(),
                    Err(err) => {
                        immediate_events.push(make_archive_warning(
                            path,
                            Vec::new(),
                            Some(WarningCode::Corrupt),
                            format!("invalid TAR entry path: {err}"),
                        ));
                        break;
                    }
                };
                let Some(normalized_member) = normalize_archive_member(&raw_str) else {
                    continue;
                };

                let child_path = vec![normalized_member.clone()];
                let raw_offset = entry.raw_file_position();
                let entry_size = entry.size();
                let range = ByteRange {
                    offset: raw_offset,
                    len: entry_size,
                };

                if let Some(nested_kind) = ArchiveKind::from_name(&normalized_member) {
                    if nested_kind.is_compressed_container() && !allow_compressed {
                        skipped_compressed += 1;
                        continue;
                    }
                    if archive_opts.max_depth == 0 {
                        immediate_events.push(make_archive_warning(
                            path,
                            child_path,
                            Some(WarningCode::ArchiveDepthExceeded),
                            format!(
                                "skipped nested archive exceeding max archive depth ({})",
                                archive_opts.max_depth
                            ),
                        ));
                        continue;
                    }
                    tasks.push(ArchiveTask::ZeroCopyNestedArchive {
                        child_path,
                        kind: nested_kind,
                        range,
                    });
                    continue;
                }

                let is_db = normalized_member.to_ascii_lowercase().ends_with(".db");
                if !is_db {
                    let Some(fmt) = Format::from_member_name(&normalized_member) else {
                        continue;
                    };
                    if !accept_member_format(fmt, walk_opts) {
                        continue;
                    }
                } else if !might_accept_db_member(walk_opts) {
                    continue;
                }

                tasks.push(ArchiveTask::ZeroCopyData {
                    child_path,
                    member_name: normalized_member,
                    range,
                });
            }

            if skipped_compressed > 0 && !cancel.load(Ordering::Relaxed) {
                immediate_events.push(make_archive_warning(
                    path,
                    Vec::new(),
                    Some(WarningCode::CompressedArchiveSkipped),
                    format!(
                        "skipped {skipped_compressed} compressed archive member(s); pass -z to search compressed archives"
                    ),
                ));
            }
        }
        ArchiveKind::TarGz | ArchiveKind::TarZst => {
            debug_assert!(
                false,
                "index_random_access_archive called for streaming archive kind"
            );
        }
    }

    if tasks.is_empty() || cancel.load(Ordering::Relaxed) {
        return IndexArchiveResult {
            immediate_events,
            pool: None,
        };
    }

    tasks.sort_by_key(|a| std::cmp::Reverse(a.size_hint()));
    let zip_handles = match initial_zip_handle {
        Some(archive) => Mutex::new(vec![archive]),
        None => Mutex::new(Vec::new()),
    };

    IndexArchiveResult {
        immediate_events,
        pool: Some(Arc::new(ArchiveWorkPool {
            outer_path: path.to_path_buf(),
            outer_kind: kind,
            allow_compressed,
            tasks,
            next_index: AtomicUsize::new(0),
            zip_handles,
        })),
    }
}

/// Execute a single indexed task from `pool` on a worker thread.
#[allow(clippy::too_many_arguments)]
pub(crate) fn execute_archive_task(
    pool: &ArchiveWorkPool,
    task_idx: usize,
    query: &SearchQuery,
    walk_opts: &WalkOptions,
    file_opts: &FileSearchOptions,
    archive_opts: ArchiveOptions,
    engine_budget: &EngineBudget,
    spill_budget: &TempSpillBudget,
    cancel: &AtomicBool,
) -> ArchiveTaskResult {
    let Some(task) = pool.tasks.get(task_idx) else {
        return ArchiveTaskResult::Completed(Vec::new());
    };
    if cancel.load(Ordering::Relaxed) {
        return ArchiveTaskResult::Completed(Vec::new());
    }

    match task {
        ArchiveTask::ZeroCopyData {
            child_path,
            member_name,
            range,
        } => {
            if Format::from_member_name(member_name) == Some(Format::Parquet)
                && accept_member_format(Format::Parquet, walk_opts)
            {
                return match prepare_parquet_source(
                    &pool.outer_path,
                    None,
                    Some(*range),
                    query,
                    file_opts,
                    cancel,
                ) {
                    Ok(plan @ ParquetPlan::FanOut { .. }) => ArchiveTaskResult::ParquetFanOut {
                        outer_path: pool.outer_path.clone(),
                        archive_path: child_path.clone(),
                        range: *range,
                        plan: Box::new(plan),
                    },
                    Ok(ParquetPlan::Completed {
                        events: inner_events,
                        depth_warning,
                        stats,
                    }) => {
                        if cancel.load(Ordering::Relaxed) {
                            return ArchiveTaskResult::Completed(Vec::new());
                        }
                        let mut events = Vec::with_capacity(inner_events.len() + 3);
                        events.push(SearchEvent::Begin {
                            path: pool.outer_path.clone(),
                            archive_path: child_path.clone(),
                            format: Format::Parquet,
                        });
                        for mut ev in inner_events {
                            ev.set_archive_path(child_path.clone());
                            events.push(ev);
                        }
                        if let Some(mut warn_ev) = depth_warning {
                            warn_ev.set_archive_path(child_path.clone());
                            events.push(warn_ev);
                        }
                        events.push(SearchEvent::End {
                            path: pool.outer_path.clone(),
                            archive_path: child_path.clone(),
                            stats,
                        });
                        ArchiveTaskResult::Completed(vec![events])
                    }
                    Err(err) => {
                        if cancel.load(Ordering::Relaxed) {
                            return ArchiveTaskResult::Completed(Vec::new());
                        }
                        ArchiveTaskResult::Completed(vec![make_member_fatal(
                            &pool.outer_path,
                            child_path.clone(),
                            Format::Parquet,
                            err,
                        )])
                    }
                };
            }

            let mut batches = Vec::new();
            let mut ctx = ArchiveContext {
                outer_path: &pool.outer_path,
                outer_kind: pool.outer_kind,
                allow_compressed: pool.allow_compressed,
                query,
                walk_opts,
                file_opts,
                archive_opts,
                engine_budget,
                spill_budget,
                cancel,
                emit: &mut |ev| batches.push(ev),
            };
            if let Err(err) = ctx.search_zero_copy_member(child_path.clone(), member_name, *range)
                && !cancel.load(Ordering::Relaxed)
            {
                let code = err.warning_code().or(Some(WarningCode::Corrupt));
                batches.push(make_archive_warning(
                    &pool.outer_path,
                    child_path.clone(),
                    code,
                    err.to_string(),
                ));
            }
            ArchiveTaskResult::Completed(batches)
        }
        ArchiveTask::ZeroCopyNestedArchive {
            child_path,
            kind,
            range,
        } => {
            let mut batches = Vec::new();
            let mut ctx = ArchiveContext {
                outer_path: &pool.outer_path,
                outer_kind: pool.outer_kind,
                allow_compressed: pool.allow_compressed,
                query,
                walk_opts,
                file_opts,
                archive_opts,
                engine_budget,
                spill_budget,
                cancel,
                emit: &mut |ev| batches.push(ev),
            };
            if let Err(err) = ctx.open_nested_archive(
                *kind,
                child_path.clone(),
                1,
                Some(*range),
                &mut io::empty(),
            ) && !cancel.load(Ordering::Relaxed)
            {
                batches.push(make_archive_warning(
                    &pool.outer_path,
                    child_path.clone(),
                    err.warning_code().or(Some(WarningCode::Corrupt)),
                    err.to_string(),
                ));
            }
            ArchiveTaskResult::Completed(batches)
        }
        ArchiveTask::ZipEntry {
            index,
            child_path,
            member_name,
            nested_kind,
            encrypted,
            known_fmt,
            ..
        } => {
            let mut archive = match pool.checkout_zip() {
                Ok(a) => a,
                Err(err) => {
                    return ArchiveTaskResult::Completed(vec![make_archive_warning(
                        &pool.outer_path,
                        child_path.clone(),
                        err.warning_code().or(Some(WarningCode::Corrupt)),
                        err.to_string(),
                    )]);
                }
            };

            let mut batches = Vec::new();
            {
                let mut ctx = ArchiveContext {
                    outer_path: &pool.outer_path,
                    outer_kind: pool.outer_kind,
                    allow_compressed: pool.allow_compressed,
                    query,
                    walk_opts,
                    file_opts,
                    archive_opts,
                    engine_budget,
                    spill_budget,
                    cancel,
                    emit: &mut |ev| batches.push(ev),
                };

                match (nested_kind, *encrypted) {
                    (Some(nested), true) => {
                        ctx.search_encrypted_nested_zip_entry(
                            &mut archive,
                            *index,
                            *nested,
                            &[],
                            child_path.clone(),
                            1,
                        );
                    }
                    (Some(nested), false) => match archive.by_index(*index) {
                        Ok(mut zf) => {
                            if let Err(err) = ctx.open_nested_archive(
                                *nested,
                                child_path.clone(),
                                1,
                                None,
                                &mut zf,
                            ) && !cancel.load(Ordering::Relaxed)
                            {
                                (ctx.emit)(make_archive_warning(
                                    &pool.outer_path,
                                    child_path.clone(),
                                    err.warning_code().or(Some(WarningCode::Corrupt)),
                                    err.to_string(),
                                ));
                            }
                        }
                        Err(err) => {
                            if !cancel.load(Ordering::Relaxed) {
                                (ctx.emit)(make_archive_warning(
                                    &pool.outer_path,
                                    child_path.clone(),
                                    Some(WarningCode::Corrupt),
                                    format!("failed to read nested archive: {err}"),
                                ));
                            }
                        }
                    },
                    (None, true) => {
                        ctx.search_encrypted_zip_data_member(
                            &mut archive,
                            *index,
                            &[],
                            child_path.clone(),
                            member_name,
                            *known_fmt,
                        );
                    }
                    (None, false) => match archive.by_index(*index) {
                        Ok(mut zf) => {
                            if let Err(err) =
                                ctx.search_stream_member(child_path.clone(), member_name, &mut zf)
                                && !cancel.load(Ordering::Relaxed)
                            {
                                let code = err.warning_code().or(Some(WarningCode::Corrupt));
                                (ctx.emit)(make_archive_warning(
                                    &pool.outer_path,
                                    child_path.clone(),
                                    code,
                                    err.to_string(),
                                ));
                            }
                        }
                        Err(err) => {
                            if !cancel.load(Ordering::Relaxed) {
                                if let Some(fmt) = *known_fmt {
                                    emit_member_result(
                                        &pool.outer_path,
                                        child_path.clone(),
                                        fmt,
                                        Err(DripError::Archive(format!(
                                            "failed to read ZIP entry: {err}"
                                        ))),
                                        Vec::new(),
                                        archive_opts.max_member_size,
                                        ctx.emit,
                                    );
                                } else {
                                    (ctx.emit)(make_archive_warning(
                                        &pool.outer_path,
                                        child_path.clone(),
                                        Some(WarningCode::Corrupt),
                                        format!("failed to read ZIP entry: {err}"),
                                    ));
                                }
                            }
                        }
                    },
                }
            }

            pool.checkin_zip(archive);
            ArchiveTaskResult::Completed(batches)
        }
    }
}

struct ArchiveContext<'a> {
    outer_path: &'a Path,
    outer_kind: ArchiveKind,
    allow_compressed: bool,
    query: &'a SearchQuery,
    walk_opts: &'a WalkOptions,
    file_opts: &'a FileSearchOptions,
    archive_opts: ArchiveOptions,
    engine_budget: &'a EngineBudget,
    spill_budget: &'a TempSpillBudget,
    cancel: &'a AtomicBool,
    emit: &'a mut dyn FnMut(Vec<SearchEvent>),
}

impl<'a> ArchiveContext<'a> {
    fn open_nested_archive(
        &mut self,
        nested_kind: ArchiveKind,
        child_path: Vec<String>,
        depth: usize,
        raw_range: Option<ByteRange>,
        reader: &mut dyn Read,
    ) -> Result<(), DripError> {
        if let Some(range) = raw_range {
            match nested_kind {
                ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    return self.scan_zip_archive(cursor, false, child_path, depth);
                }
                ArchiveKind::Tar => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    return self.scan_tar_archive(cursor, false, child_path, depth);
                }
                ArchiveKind::TarGz => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    let decoder = MultiGzDecoder::new(BufReader::with_capacity(64 * 1024, cursor));
                    return self.scan_tar_archive(decoder, false, child_path, depth);
                }
                ArchiveKind::TarZst => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    let decoder =
                        zstd::stream::read::Decoder::new(BufReader::with_capacity(64 * 1024, cursor))?;
                    return self.scan_tar_archive(decoder, false, child_path, depth);
                }
            }
        }

        let bounded = BoundedReader::new(reader, self.archive_opts.max_member_size, self.cancel);
        let Some(extracted) = extract_bounded(
            bounded,
            self.archive_opts.max_member_size,
            self.spill_budget,
            self.cancel,
        )?
        else {
            return Ok(());
        };

        match (nested_kind, extracted) {
            (
                ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip,
                ExtractedData::Memory(bytes),
            ) => {
                self.scan_zip_archive(Cursor::new(bytes), false, child_path, depth)
            }
            (
                ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip,
                ExtractedData::TempFile(tf, _permit),
            ) => {
                let file = File::open(&tf)?;
                self.scan_zip_archive(file, false, child_path, depth)
            }
            (ArchiveKind::Tar, ExtractedData::Memory(bytes)) => {
                self.scan_tar_archive(Cursor::new(bytes), false, child_path, depth)
            }
            (ArchiveKind::Tar, ExtractedData::TempFile(tf, _permit)) => {
                let file = File::open(&tf)?;
                self.scan_tar_archive(file, false, child_path, depth)
            }
            (ArchiveKind::TarGz, ExtractedData::Memory(bytes)) => {
                let decoder = MultiGzDecoder::new(Cursor::new(bytes));
                self.scan_tar_archive(decoder, false, child_path, depth)
            }
            (ArchiveKind::TarGz, ExtractedData::TempFile(tf, _permit)) => {
                let decoder =
                    MultiGzDecoder::new(BufReader::with_capacity(64 * 1024, File::open(&tf)?));
                self.scan_tar_archive(decoder, false, child_path, depth)
            }
            (ArchiveKind::TarZst, ExtractedData::Memory(bytes)) => {
                let decoder = zstd::stream::read::Decoder::new(Cursor::new(bytes))?;
                self.scan_tar_archive(decoder, false, child_path, depth)
            }
            (ArchiveKind::TarZst, ExtractedData::TempFile(tf, _permit)) => {
                let decoder = zstd::stream::read::Decoder::new(BufReader::with_capacity(
                    64 * 1024,
                    File::open(&tf)?,
                ))?;
                self.scan_tar_archive(decoder, false, child_path, depth)
            }
        }
    }

    fn search_mzpeak_manifest_stream(
        &mut self,
        child_path: &[String],
        reader: &mut dyn Read,
        is_compressed: bool,
    ) -> Result<(), DripError> {
        let include_json_explicit = self.walk_opts.include_types.contains(&Format::Json);
        let allow_meta = self.file_opts.scope.metadata
            && self
                .file_opts
                .effective_column_filter()
                .is_ok_and(|f| f.is_empty())
            && (self.walk_opts.include_types.is_empty() || include_json_explicit)
            && !self.walk_opts.exclude_types.contains(&Format::Json);
        let allow_full_json = accept_member_format(Format::Json, self.walk_opts);

        if !allow_meta && !allow_full_json {
            return Ok(());
        }
        if is_compressed && !self.allow_compressed {
            return Ok(());
        }

        let cap = if self.archive_opts.max_member_size > 0 {
            self.archive_opts.max_member_size.min(MAX_MANIFEST_BYTES)
        } else {
            MAX_MANIFEST_BYTES
        };
        let mut buf = Vec::new();
        let mut bounded = BoundedReader::new(reader, cap, self.cancel);
        bounded.read_to_end(&mut buf)?;

        let mut events = Vec::new();
        let mut stats = FileStats::default();
        let mut ran_ok = true;
        let mut fatal_err: Option<DripError> = None;

        if allow_meta && let SearchQuery::Pattern(matcher) = self.query {
            match serde_json::from_slice::<Value>(&buf) {
                Ok(val) => {
                    let mut pairs = Vec::new();
                    flatten_json_manifest("", &val, &mut pairs);
                    let iter = pairs.iter().map(|(k, v)| (k.as_str(), v.as_str()));
                    stats.metadata_matches = search_metadata_for_table(
                        self.outer_path,
                        None,
                        iter,
                        matcher,
                        self.file_opts.max_count,
                        &mut |ev| events.push(ev),
                    );
                }
                Err(err) => {
                    ran_ok = false;
                    fatal_err = Some(DripError::Json(err));
                }
            }
        }

        if ran_ok && allow_full_json && (self.file_opts.scope.schema || self.file_opts.scope.values)
        {
            let remaining_opts = match self.file_opts.max_count {
                Some(limit) => {
                    let mut cloned = self.file_opts.clone();
                    cloned.max_count = Some(limit.saturating_sub(stats.metadata_matches));
                    Some(cloned)
                }
                None => None,
            };
            let opts_ref = remaining_opts.as_ref().unwrap_or(self.file_opts);
            match search_json_reader(
                self.outer_path,
                Cursor::new(&buf),
                self.query,
                opts_ref,
                self.cancel,
                &mut |ev| events.push(ev),
            ) {
                Ok(json_stats) => {
                    stats.schema_matches += json_stats.schema_matches;
                    stats.value_matches += json_stats.value_matches;
                    stats.rows_scanned += json_stats.rows_scanned;
                    stats.columns_scanned = stats.columns_scanned.max(json_stats.columns_scanned);
                }
                Err(err) => {
                    fatal_err = Some(err);
                }
            }
        }

        if let Some(err) = fatal_err {
            emit_member_result(
                self.outer_path,
                child_path.to_vec(),
                Format::Json,
                Err(err),
                Vec::new(),
                cap,
                self.emit,
            );
        } else if allow_meta || allow_full_json {
            emit_member_result(
                self.outer_path,
                child_path.to_vec(),
                Format::Json,
                Ok(stats),
                events,
                self.archive_opts.max_member_size,
                self.emit,
            );
        }

        Ok(())
    }

    fn search_zero_copy_member(
        &mut self,
        child_path: Vec<String>,
        member_name: &str,
        range: ByteRange,
    ) -> Result<(), DripError> {
        let fmt = if member_name.to_ascii_lowercase().ends_with(".db") {
            if !might_accept_db_member(self.walk_opts) {
                return Ok(());
            }
            let mut cursor = FileSliceCursor::open(self.outer_path, range)?;
            let mut header = [0u8; 16];
            let n = cursor.read(&mut header)?;
            let Some(detected) = format_from_db_magic(&header[..n]) else {
                return Ok(());
            };
            detected
        } else {
            let Some(f) = Format::from_member_name(member_name) else {
                return Ok(());
            };
            f
        };

        if !accept_member_format(fmt, self.walk_opts) {
            return Ok(());
        }

        let mut inner_events = Vec::new();
        let result = match fmt {
            Format::Parquet => {
                // Zero-copy `FileSlice` reads are exempt from `--max-archive-member-size`.
                match FileSlice::open(self.outer_path, range) {
                    Ok(slice) => search_parquet_reader(
                        self.outer_path,
                        None,
                        slice,
                        self.query,
                        self.file_opts,
                        self.cancel,
                        &mut |ev| inner_events.push(ev),
                    ),
                    Err(err) => Err(err),
                }
            }
            Format::ArrowIpc => match FileSliceCursor::open(self.outer_path, range) {
                Ok(cursor) => search_arrow_ipc_reader(
                    self.outer_path,
                    cursor,
                    self.query,
                    self.file_opts,
                    self.cancel,
                    &mut |ev| inner_events.push(ev),
                ),
                Err(err) => Err(err),
            },
            Format::Xlsx => match FileSliceCursor::open(self.outer_path, range) {
                Ok(cursor) => search_xlsx_reader(
                    self.outer_path,
                    &child_path,
                    cursor,
                    self.query,
                    self.file_opts,
                    self.cancel,
                    &mut |ev| inner_events.push(ev),
                ),
                Err(err) => Err(err),
            },
            Format::Hdf5 => match FileSliceCursor::open(self.outer_path, range) {
                Ok(cursor) => {
                    let bounded =
                        BoundedReader::new(cursor, self.archive_opts.max_member_size, self.cancel);
                    search_hdf5_bounded_member(
                        bounded,
                        self.outer_path,
                        &child_path,
                        self.query,
                        self.file_opts,
                        self.archive_opts.max_member_size,
                        self.spill_budget,
                        self.cancel,
                        &mut |ev| inner_events.push(ev),
                    )
                }
                Err(err) => Err(err),
            },
            Format::Csv | Format::Tsv | Format::Jsonl | Format::Json => {
                match FileSliceCursor::open(self.outer_path, range) {
                    Ok(cursor) => {
                        let bounded =
                            BoundedReader::new(cursor, self.archive_opts.max_member_size, self.cancel);
                        match wrap_member_stream_bufread(member_name, bounded) {
                            Ok(bufread) => match fmt {
                                Format::Csv => search_delimited_reader(
                                    self.outer_path,
                                    bufread,
                                    b',',
                                    self.query,
                                    self.file_opts,
                                    self.cancel,
                                    &mut |ev| inner_events.push(ev),
                                ),
                                Format::Tsv => search_delimited_reader(
                                    self.outer_path,
                                    bufread,
                                    b'\t',
                                    self.query,
                                    self.file_opts,
                                    self.cancel,
                                    &mut |ev| inner_events.push(ev),
                                ),
                                Format::Jsonl => search_jsonl_reader(
                                    self.outer_path,
                                    bufread,
                                    self.query,
                                    self.file_opts,
                                    self.cancel,
                                    &mut |ev| inner_events.push(ev),
                                ),
                                Format::Json => search_json_reader(
                                    self.outer_path,
                                    bufread,
                                    self.query,
                                    self.file_opts,
                                    self.cancel,
                                    &mut |ev| inner_events.push(ev),
                                ),
                                _ => unreachable!(),
                            },
                            Err(err) => Err(err),
                        }
                    }
                    Err(err) => Err(err),
                }
            }
            Format::Sqlite | Format::DuckDb => {
                return match FileSliceCursor::open(self.outer_path, range) {
                    Ok(cursor) => {
                        self.search_extracted_db_member(child_path, fmt, cursor, &mut inner_events)
                    }
                    Err(err) => {
                        emit_member_result(
                            self.outer_path,
                            child_path,
                            fmt,
                            Err(err),
                            inner_events,
                            self.archive_opts.max_member_size,
                            self.emit,
                        );
                        Ok(())
                    }
                };
            }
        };

        if !self.cancel.load(Ordering::Relaxed) {
            emit_member_result(
                self.outer_path,
                child_path,
                fmt,
                result,
                inner_events,
                self.archive_opts.max_member_size,
                self.emit,
            );
        }
        Ok(())
    }

    fn search_extracted_db_member<R: Read>(
        &mut self,
        child_path: Vec<String>,
        fmt: Format,
        reader: R,
        inner_events: &mut Vec<SearchEvent>,
    ) -> Result<(), DripError> {
        let bounded = BoundedReader::new(reader, self.archive_opts.max_member_size, self.cancel);
        let temp_res = extract_to_temp_file(
            bounded,
            self.archive_opts.max_member_size,
            self.spill_budget,
            self.cancel,
        );
        let result = match temp_res {
            Ok(None) => return Ok(()),
            Ok(Some((tf, _permit))) => match fmt {
                Format::Sqlite => search_sqlite_file(
                    &tf,
                    self.outer_path,
                    self.query,
                    self.file_opts,
                    self.cancel,
                    &mut |ev| inner_events.push(ev),
                ),
                Format::DuckDb => {
                    let Some(_engine_permit) = (if fmt.engine_class() == EngineClass::Heavy {
                        self.engine_budget.acquire(self.cancel)
                    } else {
                        None
                    }) else {
                        return Ok(());
                    };
                    #[cfg(feature = "duckdb")]
                    {
                        search_duckdb_file(
                            &tf,
                            self.outer_path,
                            &child_path,
                            self.query,
                            self.file_opts,
                            self.cancel,
                            &mut |ev| inner_events.push(ev),
                        )
                    }
                    #[cfg(not(feature = "duckdb"))]
                    {
                        Err(DripError::DuckDb(
                            "DuckDB support is disabled in this build (rebuild with `--features duckdb`)"
                                .to_owned(),
                        ))
                    }
                }
                _ => unreachable!(),
            },
            Err(err) => Err(err),
        };

        if !self.cancel.load(Ordering::Relaxed) {
            emit_member_result(
                self.outer_path,
                child_path,
                fmt,
                result,
                std::mem::take(inner_events),
                self.archive_opts.max_member_size,
                self.emit,
            );
        }
        Ok(())
    }

    fn search_stream_member<R: Read>(
        &mut self,
        child_path: Vec<String>,
        member_name: &str,
        mut reader: R,
    ) -> Result<(), DripError> {
        let lower = member_name.to_ascii_lowercase();
        let (fmt, chained_reader): (Format, Box<dyn Read>) = if lower.ends_with(".db") {
            if !might_accept_db_member(self.walk_opts) {
                return Ok(());
            }
            let mut header = [0u8; 16];
            let mut read_len = 0usize;
            while read_len < header.len() {
                let n = reader.read(&mut header[read_len..])?;
                if n == 0 {
                    break;
                }
                read_len += n;
            }
            let Some(detected) = format_from_db_magic(&header[..read_len]) else {
                return Ok(());
            };
            (
                detected,
                Box::new(Cursor::new(header[..read_len].to_vec()).chain(reader)),
            )
        } else {
            let Some(f) = Format::from_member_name(member_name) else {
                return Ok(());
            };
            (f, Box::new(reader))
        };

        if !accept_member_format(fmt, self.walk_opts) {
            return Ok(());
        }

        let mut inner_events = Vec::new();
        if matches!(fmt, Format::Sqlite | Format::DuckDb) {
            return self.search_extracted_db_member(
                child_path,
                fmt,
                chained_reader,
                &mut inner_events,
            );
        }

        let bounded = BoundedReader::new(
            chained_reader,
            self.archive_opts.max_member_size,
            self.cancel,
        );

        let result = match fmt {
            Format::Csv | Format::Tsv | Format::Jsonl | Format::Json => {
                match wrap_member_stream_bufread(member_name, bounded) {
                    Ok(bufread) => match fmt {
                        Format::Csv => search_delimited_reader(
                            self.outer_path,
                            bufread,
                            b',',
                            self.query,
                            self.file_opts,
                            self.cancel,
                            &mut |ev| inner_events.push(ev),
                        ),
                        Format::Tsv => search_delimited_reader(
                            self.outer_path,
                            bufread,
                            b'\t',
                            self.query,
                            self.file_opts,
                            self.cancel,
                            &mut |ev| inner_events.push(ev),
                        ),
                        Format::Jsonl => search_jsonl_reader(
                            self.outer_path,
                            bufread,
                            self.query,
                            self.file_opts,
                            self.cancel,
                            &mut |ev| inner_events.push(ev),
                        ),
                        Format::Json => search_json_reader(
                            self.outer_path,
                            bufread,
                            self.query,
                            self.file_opts,
                            self.cancel,
                            &mut |ev| inner_events.push(ev),
                        ),
                        _ => unreachable!(),
                    },
                    Err(err) => Err(err),
                }
            }
            Format::Parquet => match extract_bounded(
                bounded,
                self.archive_opts.max_member_size,
                self.spill_budget,
                self.cancel,
            ) {
                Ok(None) => return Ok(()),
                Ok(Some(ExtractedData::Memory(vec))) => search_parquet_reader(
                    self.outer_path,
                    None,
                    Bytes::from(vec),
                    self.query,
                    self.file_opts,
                    self.cancel,
                    &mut |ev| inner_events.push(ev),
                ),
                Ok(Some(ExtractedData::TempFile(tf, _permit))) => match File::open(&tf) {
                    Ok(file) => search_parquet_reader(
                        self.outer_path,
                        None,
                        file,
                        self.query,
                        self.file_opts,
                        self.cancel,
                        &mut |ev| inner_events.push(ev),
                    ),
                    Err(err) => Err(DripError::Io(err)),
                },
                Err(err) => Err(err),
            },
            Format::ArrowIpc => match extract_bounded(
                bounded,
                self.archive_opts.max_member_size,
                self.spill_budget,
                self.cancel,
            ) {
                Ok(None) => return Ok(()),
                Ok(Some(ExtractedData::Memory(vec))) => search_arrow_ipc_reader(
                    self.outer_path,
                    Cursor::new(vec),
                    self.query,
                    self.file_opts,
                    self.cancel,
                    &mut |ev| inner_events.push(ev),
                ),
                Ok(Some(ExtractedData::TempFile(tf, _permit))) => match File::open(&tf) {
                    Ok(file) => search_arrow_ipc_reader(
                        self.outer_path,
                        file,
                        self.query,
                        self.file_opts,
                        self.cancel,
                        &mut |ev| inner_events.push(ev),
                    ),
                    Err(err) => Err(DripError::Io(err)),
                },
                Err(err) => Err(err),
            },
            Format::Xlsx => match extract_bounded(
                bounded,
                self.archive_opts.max_member_size,
                self.spill_budget,
                self.cancel,
            ) {
                Ok(None) => return Ok(()),
                Ok(Some(ExtractedData::Memory(vec))) => search_xlsx_reader(
                    self.outer_path,
                    &child_path,
                    Cursor::new(vec),
                    self.query,
                    self.file_opts,
                    self.cancel,
                    &mut |ev| inner_events.push(ev),
                ),
                Ok(Some(ExtractedData::TempFile(tf, _permit))) => match File::open(&tf) {
                    Ok(file) => search_xlsx_reader(
                        self.outer_path,
                        &child_path,
                        file,
                        self.query,
                        self.file_opts,
                        self.cancel,
                        &mut |ev| inner_events.push(ev),
                    ),
                    Err(err) => Err(DripError::Io(err)),
                },
                Err(err) => Err(err),
            },
            Format::Hdf5 => search_hdf5_bounded_member(
                bounded,
                self.outer_path,
                &child_path,
                self.query,
                self.file_opts,
                self.archive_opts.max_member_size,
                self.spill_budget,
                self.cancel,
                &mut |ev| inner_events.push(ev),
            ),
            Format::Sqlite | Format::DuckDb => unreachable!(),
        };

        if !self.cancel.load(Ordering::Relaxed) {
            emit_member_result(
                self.outer_path,
                child_path,
                fmt,
                result,
                inner_events,
                self.archive_opts.max_member_size,
                self.emit,
            );
        }
        Ok(())
    }

    fn scan_zip_archive<R: Read + Seek>(
        &mut self,
        reader: R,
        top_level_file: bool,
        parent_archive_path: Vec<String>,
        depth: usize,
    ) -> Result<(), DripError> {
        let mut archive = ZipArchive::new(reader)
            .map_err(|e| DripError::Archive(format!("failed to read ZIP archive: {e}")))?;

        let mut skipped_compressed = 0u64;
        let len = archive.len();

        for i in 0..len {
            if self.cancel.load(Ordering::Relaxed) {
                break;
            }

            let (normalized_member, compression, encrypted, uncompressed_size) = {
                let entry = match archive.by_index_data(i) {
                    Ok(e) => e,
                    Err(_) => continue,
                };
                if entry.is_dir() || entry.is_symlink() {
                    continue;
                }
                let Ok(raw_name) = entry.name() else {
                    continue;
                };
                let Some(norm) = normalize_archive_member(&raw_name) else {
                    continue;
                };
                (
                    norm,
                    entry.compression(),
                    entry.encrypted(),
                    entry.size(),
                )
            };

            let mut child_path = parent_archive_path.clone();
            child_path.push(normalized_member.clone());

            let is_stored = compression == zip::CompressionMethod::Stored;

            // 1. Nested archive member
            if let Some(nested_kind) = ArchiveKind::from_name(&normalized_member) {
                if (nested_kind.is_compressed_container() || !is_stored) && !self.allow_compressed {
                    skipped_compressed += 1;
                    continue;
                }
                if depth >= self.archive_opts.max_depth {
                    (self.emit)(make_archive_warning(
                        self.outer_path,
                        child_path,
                        Some(WarningCode::ArchiveDepthExceeded),
                        format!(
                            "skipped nested archive exceeding max archive depth ({})",
                            self.archive_opts.max_depth
                        ),
                    ));
                    continue;
                }

                if encrypted {
                    self.search_encrypted_nested_zip_entry(
                        &mut archive,
                        i,
                        nested_kind,
                        &parent_archive_path,
                        child_path,
                        depth + 1,
                    );
                    continue;
                }

                if top_level_file && is_stored {
                    let data_start = archive
                        .by_index_raw(i)
                        .ok()
                        .and_then(|raw| raw.data_start());
                    if let Some(offset) = data_start {
                        let range = ByteRange {
                            offset,
                            len: uncompressed_size,
                        };
                        if let Err(err) =
                            self.open_nested_archive(nested_kind, child_path.clone(), depth + 1, Some(range), &mut io::empty())
                        {
                            (self.emit)(make_archive_warning(
                                self.outer_path,
                                child_path,
                                err.warning_code().or(Some(WarningCode::Corrupt)),
                                err.to_string(),
                            ));
                        }
                        continue;
                    }
                }

                match archive.by_index(i) {
                    Ok(mut zf) => {
                        if let Err(err) = self.open_nested_archive(
                            nested_kind,
                            child_path.clone(),
                            depth + 1,
                            None,
                            &mut zf,
                        ) {
                            (self.emit)(make_archive_warning(
                                self.outer_path,
                                child_path,
                                err.warning_code().or(Some(WarningCode::Corrupt)),
                                err.to_string(),
                            ));
                        }
                    }
                    Err(err) => {
                        (self.emit)(make_archive_warning(
                            self.outer_path,
                            child_path,
                            Some(WarningCode::Corrupt),
                            format!("failed to read nested archive: {err}"),
                        ));
                    }
                }
                continue;
            }

            // 2. Special container JSON manifest metadata (mzpeak_index.json / COLLECTION.json)
            if depth == 0 && is_container_json_manifest(self.outer_kind, &normalized_member) {
                if !is_stored && !self.allow_compressed {
                    skipped_compressed += 1;
                    continue;
                }
                if !encrypted && let Ok(mut zf) = archive.by_index(i) {
                    let _ = self.search_mzpeak_manifest_stream(&child_path, &mut zf, !is_stored);
                    continue;
                }
            }

            // 3. Regular data member (or .db needing magic sniffing)
            let is_db = normalized_member.to_ascii_lowercase().ends_with(".db");
            let known_fmt = Format::from_member_name(&normalized_member);
            if !is_db {
                let Some(fmt) = known_fmt else {
                    continue;
                };
                if !accept_member_format(fmt, self.walk_opts) {
                    continue;
                }
            } else if !might_accept_db_member(self.walk_opts) {
                continue;
            }

            if !is_stored && !self.allow_compressed {
                skipped_compressed += 1;
                continue;
            }

            if encrypted {
                self.search_encrypted_zip_data_member(
                    &mut archive,
                    i,
                    &parent_archive_path,
                    child_path,
                    &normalized_member,
                    known_fmt,
                );
                continue;
            }

            // Zero-copy `FileSlice` fast path for top-level Stored ZIP entries
            if top_level_file && is_stored {
                let data_start = archive
                    .by_index_raw(i)
                    .ok()
                    .and_then(|raw| raw.data_start());
                if let Some(offset) = data_start {
                    let range = ByteRange {
                        offset,
                        len: uncompressed_size,
                    };
                    self.search_zero_copy_member(child_path, &normalized_member, range)?;
                    continue;
                }
            }

            // Compressed or nested ZIP entry
            match archive.by_index(i) {
                Ok(mut zf) => {
                    self.search_stream_member(child_path, &normalized_member, &mut zf)?;
                }
                Err(err) => {
                    if let Some(fmt) = known_fmt {
                        emit_member_result(
                            self.outer_path,
                            child_path,
                            fmt,
                            Err(DripError::Archive(format!("failed to read ZIP entry: {err}"))),
                            Vec::new(),
                            self.archive_opts.max_member_size,
                            self.emit,
                        );
                    } else {
                        (self.emit)(make_archive_warning(
                            self.outer_path,
                            child_path,
                            Some(WarningCode::Corrupt),
                            format!("failed to read ZIP entry: {err}"),
                        ));
                    }
                }
            }
        }

        if skipped_compressed > 0 && !self.cancel.load(Ordering::Relaxed) {
            (self.emit)(make_archive_warning(
                self.outer_path,
                parent_archive_path,
                Some(WarningCode::CompressedArchiveSkipped),
                format!(
                    "skipped {skipped_compressed} compressed archive member(s); pass -z to search compressed archives"
                ),
            ));
        }

        Ok(())
    }

    fn search_encrypted_nested_zip_entry<R: Read + Seek>(
        &mut self,
        archive: &mut ZipArchive<R>,
        index: usize,
        nested_kind: ArchiveKind,
        parent_archive_path: &[String],
        child_path: Vec<String>,
        next_depth: usize,
    ) {
        let candidates = self
            .file_opts
            .passwords
            .as_ref()
            .map(|store| {
                store.candidates(CredentialTarget::archive_member(
                    self.outer_path,
                    parent_archive_path,
                ))
            })
            .unwrap_or_default();

        if candidates.is_empty() {
            (self.emit)(make_archive_warning(
                self.outer_path,
                child_path,
                Some(WarningCode::Encrypted),
                "encrypted ZIP archive member requires a password (use --password, --password-file, or --try-default-passwords)".to_owned(),
            ));
            return;
        }

        for pw in candidates {
            if self.cancel.load(Ordering::Relaxed) {
                return;
            }
            match archive.by_index_decrypt(index, pw.as_bytes()) {
                Ok(mut zf) => {
                    let bounded = BoundedReader::new(
                        &mut zf,
                        self.archive_opts.max_member_size,
                        self.cancel,
                    );
                    match extract_bounded(
                        bounded,
                        self.archive_opts.max_member_size,
                        self.spill_budget,
                        self.cancel,
                    ) {
                        Ok(None) => return,
                        Ok(Some(extracted)) => {
                            if let Some(store) = &self.file_opts.passwords {
                                store.cache_archive_password(self.outer_path, &pw);
                            }
                            let res = match (nested_kind, extracted) {
                                (
                                    ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip,
                                    ExtractedData::Memory(bytes),
                                ) => self.scan_zip_archive(
                                    Cursor::new(bytes),
                                    false,
                                    child_path.clone(),
                                    next_depth,
                                ),
                                (
                                    ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip,
                                    ExtractedData::TempFile(tf, _),
                                ) => File::open(&tf).map_err(DripError::Io).and_then(|f| {
                                    self.scan_zip_archive(
                                        f,
                                        false,
                                        child_path.clone(),
                                        next_depth,
                                    )
                                }),
                                (ArchiveKind::Tar, ExtractedData::Memory(bytes)) => self
                                    .scan_tar_archive(
                                        Cursor::new(bytes),
                                        false,
                                        child_path.clone(),
                                        next_depth,
                                    ),
                                (ArchiveKind::Tar, ExtractedData::TempFile(tf, _)) => {
                                    File::open(&tf).map_err(DripError::Io).and_then(|f| {
                                        self.scan_tar_archive(
                                            f,
                                            false,
                                            child_path.clone(),
                                            next_depth,
                                        )
                                    })
                                }
                                (ArchiveKind::TarGz, ExtractedData::Memory(bytes)) => self
                                    .scan_tar_archive(
                                        MultiGzDecoder::new(Cursor::new(bytes)),
                                        false,
                                        child_path.clone(),
                                        next_depth,
                                    ),
                                (ArchiveKind::TarGz, ExtractedData::TempFile(tf, _)) => {
                                    File::open(&tf).map_err(DripError::Io).and_then(|f| {
                                        let dec = MultiGzDecoder::new(BufReader::with_capacity(
                                            64 * 1024,
                                            f,
                                        ));
                                        self.scan_tar_archive(
                                            dec,
                                            false,
                                            child_path.clone(),
                                            next_depth,
                                        )
                                    })
                                }
                                (ArchiveKind::TarZst, ExtractedData::Memory(bytes)) => {
                                    zstd::stream::read::Decoder::new(Cursor::new(bytes))
                                        .map_err(DripError::Io)
                                        .and_then(|dec| {
                                            self.scan_tar_archive(
                                                dec,
                                                false,
                                                child_path.clone(),
                                                next_depth,
                                            )
                                        })
                                }
                                (ArchiveKind::TarZst, ExtractedData::TempFile(tf, _)) => {
                                    File::open(&tf).map_err(DripError::Io).and_then(|f| {
                                        let dec = zstd::stream::read::Decoder::new(
                                            BufReader::with_capacity(64 * 1024, f),
                                        )?;
                                        self.scan_tar_archive(
                                            dec,
                                            false,
                                            child_path.clone(),
                                            next_depth,
                                        )
                                    })
                                }
                            };
                            if let Err(err) = res {
                                (self.emit)(make_archive_warning(
                                    self.outer_path,
                                    child_path,
                                    err.warning_code().or(Some(WarningCode::Corrupt)),
                                    err.to_string(),
                                ));
                            }
                            return;
                        }
                        Err(DripError::MemberTooLarge(msg)) => {
                            (self.emit)(make_archive_warning(
                                self.outer_path,
                                child_path,
                                Some(WarningCode::MemberTooLarge),
                                msg,
                            ));
                            return;
                        }
                        Err(_) => continue,
                    }
                }
                Err(ref err) if is_zip_encrypted_error(err) => continue,
                Err(err) => {
                    (self.emit)(make_archive_warning(
                        self.outer_path,
                        child_path,
                        Some(WarningCode::Corrupt),
                        format!("failed to decrypt nested archive: {err}"),
                    ));
                    return;
                }
            }
        }

        (self.emit)(make_archive_warning(
            self.outer_path,
            child_path,
            Some(WarningCode::Encrypted),
            "encrypted ZIP archive member could not be decrypted with the supplied password(s)"
                .to_owned(),
        ));
    }

    fn search_encrypted_zip_data_member<R: Read + Seek>(
        &mut self,
        archive: &mut ZipArchive<R>,
        index: usize,
        parent_archive_path: &[String],
        child_path: Vec<String>,
        member_name: &str,
        known_fmt: Option<Format>,
    ) {
        let candidates = self
            .file_opts
            .passwords
            .as_ref()
            .map(|store| {
                store.candidates(CredentialTarget::archive_member(
                    self.outer_path,
                    parent_archive_path,
                ))
            })
            .unwrap_or_default();

        if candidates.is_empty() {
            let err = DripError::Encrypted(
                "encrypted ZIP archive member requires a password (use --password, --password-file, or --try-default-passwords)".to_owned(),
            );
            if let Some(fmt) = known_fmt {
                emit_member_result(
                    self.outer_path,
                    child_path,
                    fmt,
                    Err(err),
                    Vec::new(),
                    self.archive_opts.max_member_size,
                    self.emit,
                );
            } else {
                (self.emit)(make_archive_warning(
                    self.outer_path,
                    child_path,
                    Some(WarningCode::Encrypted),
                    err.to_string(),
                ));
            }
            return;
        }

        for pw in candidates {
            if self.cancel.load(Ordering::Relaxed) {
                return;
            }
            match archive.by_index_decrypt(index, pw.as_bytes()) {
                Ok(mut zf) => {
                    // Buffer decrypted payload up to cap so any ZipCrypto false-positive
                    // read failure can still try remaining password candidates.
                    let bounded = BoundedReader::new(
                        &mut zf,
                        self.archive_opts.max_member_size,
                        self.cancel,
                    );
                    match extract_bounded(
                        bounded,
                        self.archive_opts.max_member_size,
                        self.spill_budget,
                        self.cancel,
                    ) {
                        Ok(None) => return,
                        Ok(Some(ExtractedData::Memory(bytes))) => {
                            if let Some(store) = &self.file_opts.passwords {
                                store.cache_archive_password(self.outer_path, &pw);
                            }
                            let _ = self.search_stream_member(
                                child_path,
                                member_name,
                                Cursor::new(bytes),
                            );
                            return;
                        }
                        Ok(Some(ExtractedData::TempFile(tf, _permit))) => {
                            if let Some(store) = &self.file_opts.passwords {
                                store.cache_archive_password(self.outer_path, &pw);
                            }
                            if let Ok(file) = File::open(&tf) {
                                let _ = self.search_stream_member(child_path, member_name, file);
                            }
                            return;
                        }
                        Err(DripError::MemberTooLarge(msg)) => {
                            let err = DripError::MemberTooLarge(msg);
                            if let Some(fmt) = known_fmt {
                                emit_member_result(
                                    self.outer_path,
                                    child_path,
                                    fmt,
                                    Err(err),
                                    Vec::new(),
                                    self.archive_opts.max_member_size,
                                    self.emit,
                                );
                            } else {
                                (self.emit)(make_archive_warning(
                                    self.outer_path,
                                    child_path,
                                    Some(WarningCode::MemberTooLarge),
                                    err.to_string(),
                                ));
                            }
                            return;
                        }
                        Err(_) => continue,
                    }
                }
                Err(ref err) if is_zip_encrypted_error(err) => continue,
                Err(err) => {
                    let drip_err = DripError::Archive(format!("failed to decrypt ZIP entry: {err}"));
                    if let Some(fmt) = known_fmt {
                        emit_member_result(
                            self.outer_path,
                            child_path,
                            fmt,
                            Err(drip_err),
                            Vec::new(),
                            self.archive_opts.max_member_size,
                            self.emit,
                        );
                    } else {
                        (self.emit)(make_archive_warning(
                            self.outer_path,
                            child_path,
                            Some(WarningCode::Corrupt),
                            drip_err.to_string(),
                        ));
                    }
                    return;
                }
            }
        }

        let err = DripError::Encrypted(
            "encrypted ZIP archive member could not be decrypted with the supplied password(s)"
                .to_owned(),
        );
        if let Some(fmt) = known_fmt {
            emit_member_result(
                self.outer_path,
                child_path,
                fmt,
                Err(err),
                Vec::new(),
                self.archive_opts.max_member_size,
                self.emit,
            );
        } else {
            (self.emit)(make_archive_warning(
                self.outer_path,
                child_path,
                Some(WarningCode::Encrypted),
                err.to_string(),
            ));
        }
    }

    fn scan_tar_archive<R: Read>(
        &mut self,
        reader: R,
        top_level_uncompressed: bool,
        parent_archive_path: Vec<String>,
        depth: usize,
    ) -> Result<(), DripError> {
        let mut archive = TarArchive::new(reader);
        let entries = archive
            .entries()
            .map_err(|e| DripError::Archive(format!("failed to read TAR archive: {e}")))?;

        let mut skipped_compressed = 0u64;

        for entry_res in entries {
            if self.cancel.load(Ordering::Relaxed) {
                break;
            }
            let mut entry = entry_res
                .map_err(|e| DripError::Archive(format!("corrupt TAR entry: {e}")))?;

            let entry_type = entry.header().entry_type();
            if !matches!(entry_type, EntryType::Regular | EntryType::Continuous) {
                continue;
            }

            let raw_path = entry
                .path()
                .map_err(|e| DripError::Archive(format!("invalid TAR entry path: {e}")))?;
            let raw_str = raw_path.to_string_lossy().into_owned();
            let Some(normalized_member) = normalize_archive_member(&raw_str) else {
                continue;
            };

            let mut child_path = parent_archive_path.clone();
            child_path.push(normalized_member.clone());

            let raw_offset = entry.raw_file_position();
            let entry_size = entry.size();

            // 1. Nested archive member
            if let Some(nested_kind) = ArchiveKind::from_name(&normalized_member) {
                if nested_kind.is_compressed_container() && !self.allow_compressed {
                    skipped_compressed += 1;
                    continue;
                }
                if depth >= self.archive_opts.max_depth {
                    (self.emit)(make_archive_warning(
                        self.outer_path,
                        child_path,
                        Some(WarningCode::ArchiveDepthExceeded),
                        format!(
                            "skipped nested archive exceeding max archive depth ({})",
                            self.archive_opts.max_depth
                        ),
                    ));
                    continue;
                }

                let raw_range = top_level_uncompressed.then_some(ByteRange {
                    offset: raw_offset,
                    len: entry_size,
                });
                if let Err(err) = self.open_nested_archive(
                    nested_kind,
                    child_path.clone(),
                    depth + 1,
                    raw_range,
                    &mut entry,
                ) {
                    (self.emit)(make_archive_warning(
                        self.outer_path,
                        child_path,
                        err.warning_code().or(Some(WarningCode::Corrupt)),
                        err.to_string(),
                    ));
                }
                continue;
            }

            // 2. Data member
            let is_db = normalized_member.to_ascii_lowercase().ends_with(".db");
            if !is_db {
                let Some(fmt) = Format::from_member_name(&normalized_member) else {
                    continue;
                };
                if !accept_member_format(fmt, self.walk_opts) {
                    continue;
                }
            } else if !might_accept_db_member(self.walk_opts) {
                continue;
            }

            if top_level_uncompressed {
                let range = ByteRange {
                    offset: raw_offset,
                    len: entry_size,
                };
                self.search_zero_copy_member(child_path, &normalized_member, range)?;
            } else {
                self.search_stream_member(child_path, &normalized_member, &mut entry)?;
            }
        }

        if skipped_compressed > 0 && !self.cancel.load(Ordering::Relaxed) {
            (self.emit)(make_archive_warning(
                self.outer_path,
                parent_archive_path,
                Some(WarningCode::CompressedArchiveSkipped),
                format!(
                    "skipped {skipped_compressed} compressed archive member(s); pass -z to search compressed archives"
                ),
            ));
        }

        Ok(())
    }
}
