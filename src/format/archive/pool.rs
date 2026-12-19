use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use tar::{Archive as TarArchive, EntryType};
use zip::ZipArchive;

use crate::error::DripError;
use crate::format::container::{ByteRange, normalize_archive_member};
use crate::format::parquet::{ParquetPlan, prepare_parquet_source};
use crate::format::FileSearchOptions;
use crate::matcher::SearchQuery;
use crate::model::{ArchiveKind, Format, SearchEvent, WarningCode};
use crate::scheduler::EngineBudget;
use crate::walk::WalkOptions;

use super::scan::ArchiveContext;
use super::{
    ArchiveOptions, TempSpillBudget, accept_member_format, emit_member_result,
    is_container_json_manifest, make_archive_warning, make_member_fatal, might_accept_db_member,
};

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
        ArchiveKind::TarGz
        | ArchiveKind::TarZst
        | ArchiveKind::TarBz2
        | ArchiveKind::TarXz
        | ArchiveKind::SevenZ => {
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

