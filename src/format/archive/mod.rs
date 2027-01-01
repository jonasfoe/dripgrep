//! Systematic archive & container traversal (`.tar`, `.zip`, `.mzpeak`, `.tacozip`, `.tar.gz`/`.tgz`, `.tar.zst`/`.tzst`, `.tar.bz2`/`.tbz2`/`.tbz`, `.tar.xz`/`.txz`, `.7z`).
//!
//! Uncompressed `.tar`, `Stored` `.zip`, `.mzpeak`, and `.tacozip` members use zero-extraction
//! [`FileSlice`] / [`FileSliceCursor`] reads where supported (Parquet, Arrow IPC,
//! Excel `.xlsx`, and streaming text), while compressed members (`-z` or explicit
//! single-file archive arguments) stream in bounded memory or spill to a concurrency-capped
//! temporary file.

mod member;
mod pool;
mod scan;

use std::cell::Cell;
use std::fs::File;
use std::io::{self, BufReader, Read, Write};
use std::marker::PhantomData;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Condvar, Mutex};

use bzip2::read::MultiBzDecoder;
use flate2::read::MultiGzDecoder;
use lzma_rust2::XzReader;
use serde_json::Value;
use tempfile::{NamedTempFile, TempPath};
use zip::result::ZipError;

use crate::error::DripError;
use crate::format::FileSearchOptions;
use crate::format::hdf5::{head_hdf5_bytes, head_hdf5_path, search_hdf5_bytes, search_hdf5_path};
use crate::head::{HeadEntry, HeadEvent, HeadFileOptions, HeadTable};
use crate::matcher::SearchQuery;
use crate::model::{ArchiveKind, FileStats, Format, SearchEvent, WarningCode};
use crate::scheduler::EngineBudget;
use crate::walk::WalkOptions;

pub(crate) use pool::*;
use scan::{ArchiveContext, ArchiveMode};

/// Default per-member decompression/extraction ceiling (`512 MiB`).
pub const DEFAULT_MAX_ARCHIVE_MEMBER_SIZE: u64 = 512 * 1024 * 1024;
/// Default nested archive-in-archive recursion depth (`1`).
pub const DEFAULT_MAX_ARCHIVE_DEPTH: usize = 1;
/// Default global concurrent temporary-file spill budget (`2 GiB`).
pub const DEFAULT_MAX_CONCURRENT_TEMP_BYTES: u64 = 2 * 1024 * 1024 * 1024;
/// Members up to `64 MiB` are buffered in memory before spilling to a temp file.
pub(super) const IN_MEMORY_EXTRACT_THRESHOLD: u64 = 64 * 1024 * 1024;
/// Max bytes read for JSON container manifests (`16 MiB`).
pub(super) const MAX_MANIFEST_BYTES: u64 = 16 * 1024 * 1024;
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

thread_local! {
    static HELD_SPILL_DEPTH: Cell<usize> = const { Cell::new(0) };
}

pub(crate) struct TempSpillPermit<'a> {
    budget: &'a TempSpillBudget,
    bytes: u64,
    // Keep same-thread drop invariant sound for HELD_SPILL_DEPTH.
    _not_send: PhantomData<*const ()>,
}

impl Drop for TempSpillPermit<'_> {
    fn drop(&mut self) {
        HELD_SPILL_DEPTH.with(|d| d.set(d.get().saturating_sub(1)));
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
        let depth = HELD_SPILL_DEPTH.with(|d| d.get());
        let mut used = self.used.lock().unwrap();
        // Allow at least one active spill even if a single member exceeds `max_bytes`
        // (e.g., when the user explicitly raised `--max-archive-member-size`), and
        // never block on re-entrant nested acquisitions from a thread already holding
        // a spill permit (prevents self- and cross-worker deadlocks on nested archives).
        if depth == 0 {
            while *used > 0 && used.saturating_add(charge) > self.max_bytes {
                if cancel.load(Ordering::Acquire) {
                    return None;
                }
                used = self.cv.wait(used).unwrap();
            }
        }
        if cancel.load(Ordering::Acquire) {
            return None;
        }
        *used = used.saturating_add(charge);
        HELD_SPILL_DEPTH.with(|d| d.set(depth + 1));
        Some(TempSpillPermit {
            budget: self,
            bytes: charge,
            _not_send: PhantomData,
        })
    }

    pub(crate) fn notify_cancel(&self) {
        let _used = self.used.lock().unwrap();
        self.cv.notify_all();
    }
}

pub(super) struct BoundedReader<'a, R> {
    inner: R,
    max_bytes: u64,
    bytes_read: u64,
    cancel: &'a AtomicBool,
}

impl<'a, R: Read> BoundedReader<'a, R> {
    pub(super) fn new(inner: R, max_bytes: u64, cancel: &'a AtomicBool) -> Self {
        Self {
            inner,
            max_bytes,
            bytes_read: 0,
            cancel,
        }
    }
}

impl<R: Read> Read for BoundedReader<'_, R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        if self.cancel.load(Ordering::Relaxed) {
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

pub(super) enum ExtractedData<'a> {
    Memory(Vec<u8>),
    TempFile(TempPath, #[allow(dead_code)] TempSpillPermit<'a>),
}

pub(super) fn extract_bounded<'a, R: Read>(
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
pub(super) fn search_hdf5_bounded_member<R: Read>(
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

pub(super) fn head_hdf5_bounded_member<R: Read>(
    reader: R,
    head_opts: &HeadFileOptions,
    max_size: u64,
    spill_budget: &TempSpillBudget,
    cancel: &AtomicBool,
) -> Result<Vec<HeadTable>, DripError> {
    match extract_bounded(reader, max_size, spill_budget, cancel)? {
        None => Ok(Vec::new()),
        Some(ExtractedData::Memory(vec)) => head_hdf5_bytes(vec, head_opts, cancel),
        Some(ExtractedData::TempFile(tf, _permit)) => head_hdf5_path(&tf, head_opts, cancel),
    }
}

pub(super) fn extract_to_temp_file<'a, R: Read>(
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

pub(super) fn accept_member_format(fmt: Format, walk: &WalkOptions) -> bool {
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

pub(super) fn might_accept_db_member(walk: &WalkOptions) -> bool {
    if walk.include_types.is_empty() {
        !walk.exclude_types.contains(&Format::Sqlite)
            || !walk.exclude_types.contains(&Format::DuckDb)
    } else {
        walk.include_types.contains(&Format::Sqlite) || walk.include_types.contains(&Format::DuckDb)
    }
}

pub(super) fn is_container_json_manifest(outer_kind: ArchiveKind, normalized_member: &str) -> bool {
    let lower = normalized_member.to_ascii_lowercase();
    match outer_kind {
        ArchiveKind::MzPeak => {
            lower == "mzpeak_index.json" || lower.ends_with("/mzpeak_index.json")
        }
        ArchiveKind::TacoZip => lower == "collection.json" || lower.ends_with("/collection.json"),
        _ => false,
    }
}

pub(super) fn flatten_json_manifest(prefix: &str, val: &Value, out: &mut Vec<(String, String)>) {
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

pub(super) fn is_zip_encrypted_error(err: &ZipError) -> bool {
    matches!(
        err,
        ZipError::InvalidPassword | ZipError::UnsupportedArchive(ZipError::PASSWORD_REQUIRED)
    )
}

pub(super) fn make_archive_warning(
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

pub(super) fn make_member_fatal(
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

pub(super) fn emit_member_result(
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

pub(super) fn emit_head_member_result(
    outer_path: &Path,
    archive_path: Vec<String>,
    format: Format,
    result: Result<Vec<HeadTable>, DripError>,
    max_member_size: u64,
    emit: &mut dyn FnMut(HeadEvent),
) {
    match result {
        Ok(tables) => {
            if !tables.is_empty() {
                emit(HeadEvent::Head(HeadEntry {
                    path: outer_path.to_path_buf(),
                    archive_path,
                    format,
                    tables,
                }));
            }
        }
        Err(err) => {
            let mapped = map_member_error(err, max_member_size);
            emit(HeadEvent::Warning {
                path: outer_path.to_path_buf(),
                archive_path,
                code: mapped.warning_code(),
                message: mapped.to_string(),
            });
        }
    }
}

/// Search an archive container (`tar`, `zip`, `mzpeak`, `tacozip`, `tar.gz`, `tar.zst`, `tar.bz2`, `tar.xz`, `7z`) at `path`.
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
    target_member: Option<&[String]>,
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
        walk_opts,
        archive_opts,
        engine_budget,
        spill_budget,
        cancel,
        mode: ArchiveMode::Search {
            query,
            file_opts,
            emit,
        },
    };
    run_archive_dispatch(&mut ctx, path, kind, target_member);
}

/// Preview the first rows of data members inside an archive container at `path`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn head_archive_cancellable(
    path: &Path,
    kind: ArchiveKind,
    explicit_file: bool,
    target_member: Option<&[String]>,
    walk_opts: &WalkOptions,
    head_opts: &HeadFileOptions,
    archive_opts: ArchiveOptions,
    engine_budget: &EngineBudget,
    spill_budget: &TempSpillBudget,
    cancel: &AtomicBool,
    emit: &mut dyn FnMut(HeadEvent),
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
        walk_opts,
        archive_opts,
        engine_budget,
        spill_budget,
        cancel,
        mode: ArchiveMode::Head { head_opts, emit },
    };
    run_archive_dispatch(&mut ctx, path, kind, target_member);
}

fn run_archive_dispatch(
    ctx: &mut ArchiveContext<'_>,
    path: &Path,
    kind: ArchiveKind,
    target_member: Option<&[String]>,
) {
    let res = match kind {
        ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip => match File::open(path) {
            Ok(file) => ctx.scan_zip_archive(file, true, Vec::new(), 0, target_member),
            Err(err) => Err(DripError::Io(err)),
        },
        ArchiveKind::Tar => match File::open(path) {
            Ok(file) => ctx.scan_tar_archive(file, true, Vec::new(), 0, target_member),
            Err(err) => Err(DripError::Io(err)),
        },
        ArchiveKind::TarGz => match File::open(path) {
            Ok(file) => {
                let decoder = MultiGzDecoder::new(BufReader::with_capacity(64 * 1024, file));
                ctx.scan_tar_archive(decoder, false, Vec::new(), 0, target_member)
            }
            Err(err) => Err(DripError::Io(err)),
        },
        ArchiveKind::TarZst => match File::open(path) {
            Ok(file) => {
                match zstd::stream::read::Decoder::new(BufReader::with_capacity(64 * 1024, file)) {
                    Ok(decoder) => {
                        ctx.scan_tar_archive(decoder, false, Vec::new(), 0, target_member)
                    }
                    Err(err) => Err(DripError::Io(err)),
                }
            }
            Err(err) => Err(DripError::Io(err)),
        },
        ArchiveKind::TarBz2 => match File::open(path) {
            Ok(file) => {
                let decoder = MultiBzDecoder::new(BufReader::with_capacity(64 * 1024, file));
                ctx.scan_tar_archive(decoder, false, Vec::new(), 0, target_member)
            }
            Err(err) => Err(DripError::Io(err)),
        },
        ArchiveKind::TarXz => match File::open(path) {
            Ok(file) => {
                let decoder = XzReader::new(BufReader::with_capacity(64 * 1024, file), true);
                ctx.scan_tar_archive(decoder, false, Vec::new(), 0, target_member)
            }
            Err(err) => Err(DripError::Io(err)),
        },
        ArchiveKind::SevenZ => match File::open(path) {
            Ok(file) => ctx.scan_sevenz_archive(file, Vec::new(), 0, target_member),
            Err(err) => Err(DripError::Io(err)),
        },
    };

    if let Err(err) = res
        && !ctx.cancel.load(Ordering::Relaxed)
    {
        let code = err.warning_code().or(Some(WarningCode::Corrupt));
        ctx.emit_warning(Vec::new(), code, err.to_string());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn temp_spill_budget_allows_reentrant_nested_acquire_without_deadlock() {
        let budget = TempSpillBudget::new(100);
        let cancel = AtomicBool::new(false);

        // Single-thread re-entrancy when combined charges exceed max_bytes.
        let p1 = budget.acquire(80, &cancel).expect("outer permit");
        let p2 = budget
            .acquire(80, &cancel)
            .expect("nested permit must not deadlock");
        drop(p2);
        drop(p1);
        assert_eq!(*budget.used.lock().unwrap(), 0);
        assert_eq!(HELD_SPILL_DEPTH.with(|d| d.get()), 0);

        // 4 concurrent workers each holding a 100-byte permit then acquiring a nested permit.
        let budget = TempSpillBudget::new(400);
        std::thread::scope(|s| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    s.spawn(|| {
                        let outer = budget.acquire(100, &cancel).expect("outer");
                        let inner = budget.acquire(100, &cancel).expect("inner");
                        drop(inner);
                        drop(outer);
                    })
                })
                .collect();
            for h in handles {
                h.join().unwrap();
            }
        });
        assert_eq!(*budget.used.lock().unwrap(), 0);
    }

    #[test]
    fn bounded_reader_and_archive_emit_respect_cancel() {
        let cancel = AtomicBool::new(true);
        let data = b"hello world";
        let mut reader = BoundedReader::new(&data[..], 1024, &cancel);
        let mut buf = [0u8; 8];
        let err = reader.read(&mut buf).expect_err("cancelled read must fail");
        assert_eq!(err.kind(), io::ErrorKind::Interrupted);

        // `emit_member_error` and `search_archive_cancellable` must emit zero warnings once cancelled.
        let mut events = Vec::new();
        let file_opts = FileSearchOptions::default();
        let walk_opts = WalkOptions::default();
        let archive_opts = ArchiveOptions::default();
        let query = SearchQuery::Pattern(
            crate::Matcher::new("x", crate::MatcherOptions::default()).unwrap(),
        );
        let budget = TempSpillBudget::new(1024);
        let engine_budget = EngineBudget::new(1);
        search_archive_cancellable(
            Path::new("/nonexistent/cancelled.tar"),
            ArchiveKind::Tar,
            false,
            None,
            &query,
            &walk_opts,
            &file_opts,
            archive_opts,
            &engine_budget,
            &budget,
            &cancel,
            &mut |batch| events.extend(batch),
        );
        assert!(
            events.is_empty(),
            "expected no warnings/events on cancelled archive scan, got: {events:?}"
        );

        let mut ctx = ArchiveContext {
            outer_path: Path::new("/nonexistent/cancelled.tar"),
            outer_kind: ArchiveKind::Tar,
            allow_compressed: false,
            walk_opts: &walk_opts,
            archive_opts,
            engine_budget: &engine_budget,
            spill_budget: &budget,
            cancel: &cancel,
            mode: ArchiveMode::Search {
                query: &query,
                file_opts: &file_opts,
                emit: &mut |batch| events.extend(batch),
            },
        };
        ctx.emit_member_error(
            vec!["a.csv".to_owned()],
            Format::Csv,
            DripError::Io(io::Error::new(io::ErrorKind::Interrupted, "cancelled")),
        );
        assert!(
            events.is_empty(),
            "expected emit_member_error to suppress warning when cancelled, got: {events:?}"
        );
    }
}
