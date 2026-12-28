//! Streaming discovery dispatcher, flat priority work queue, and engine
//! concurrency budget for `dripgrep`.

use std::cmp::Ordering as CmpOrdering;
use std::collections::{BinaryHeap, HashMap, HashSet};
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, mpsc};

use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;

use crate::SearchConfig;
use crate::error::DripError;
use crate::format::archive::{
    ArchiveOptions, ArchiveTaskResult, ArchiveWorkPool, DEFAULT_MAX_ARCHIVE_DEPTH,
    DEFAULT_MAX_ARCHIVE_MEMBER_SIZE, DEFAULT_MAX_CONCURRENT_TEMP_BYTES, TempSpillBudget,
    execute_archive_task, index_random_access_archive, search_archive_cancellable,
};
use crate::format::container::ByteRange;
use crate::format::parquet::{
    ParquetPlan, RowGroupResult, prepare_parquet, scan_parquet_row_group,
};
use crate::format::{FileSearchOptions, search_file_cancellable};
use crate::matcher::SearchQuery;
use crate::model::{
    ArchiveKind, DiscoveryStats, EngineClass, FileStats, Format, SearchEvent, SearchSummary,
    WarningCode,
};
use crate::walk::{DiscoveredItem, DiscoveredTarget, TargetKind, discover_items_streaming_with_stats};

/// Resolve the worker thread count (`0` = automatic based on hardware parallelism).
pub(crate) fn effective_threads(requested: usize) -> usize {
    if requested > 0 {
        requested
    } else {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(4)
    }
}

/// Per-format discovery counters tracked by the dispatcher.
#[derive(Debug, Default)]
pub(crate) struct WorkloadStats {
    per_format: HashMap<Format, (u64, u64)>,
}

impl WorkloadStats {
    pub(crate) fn record(&mut self, format: Format, size_bytes: u64) {
        let entry = self.per_format.entry(format).or_insert((0, 0));
        entry.0 += 1;
        entry.1 = entry.1.saturating_add(size_bytes);
    }

    #[cfg(test)]
    pub(crate) fn count_for(&self, format: Format) -> u64 {
        self.per_format.get(&format).map_or(0, |e| e.0)
    }

    #[cfg(test)]
    pub(crate) fn bytes_for(&self, format: Format) -> u64 {
        self.per_format.get(&format).map_or(0, |e| e.1)
    }
}

/// Counting semaphore bounding concurrent access to heavy embedded engines
/// (such as DuckDB or HDF5).
pub(crate) struct EngineBudget {
    permits: Mutex<usize>,
    cv: Condvar,
}

pub(crate) struct PermitGuard<'a> {
    budget: &'a EngineBudget,
}

impl Drop for PermitGuard<'_> {
    fn drop(&mut self) {
        let mut permits = self.budget.permits.lock().unwrap();
        *permits += 1;
        self.budget.cv.notify_all();
    }
}

impl EngineBudget {
    pub(crate) fn new(max_permits: usize) -> Self {
        Self {
            permits: Mutex::new(max_permits.max(1)),
            cv: Condvar::new(),
        }
    }

    /// Acquire a heavy-engine permit, returning `None` if cancelled while waiting.
    pub(crate) fn acquire(&self, cancel: &AtomicBool) -> Option<PermitGuard<'_>> {
        let mut permits = self.permits.lock().unwrap();
        while *permits == 0 {
            if cancel.load(Ordering::Acquire) {
                self.cv.notify_all();
                return None;
            }
            permits = self.cv.wait(permits).unwrap();
        }
        if cancel.load(Ordering::Acquire) {
            self.cv.notify_all();
            return None;
        }
        *permits -= 1;
        Some(PermitGuard { budget: self })
    }

    /// Wake all threads waiting on a permit so they can observe cancellation.
    pub(crate) fn notify_cancel(&self) {
        let _permits = self.permits.lock().unwrap();
        self.cv.notify_all();
    }

    /// Suggest how many internal threads a heavy engine should use given remaining
    /// queued work. When no other files are queued, allow full thread parallelism;
    /// otherwise cap at 1 to avoid oversubscribing the worker pool.
    #[allow(dead_code)]
    pub(crate) fn recommended_internal_threads(
        &self,
        total_threads: usize,
        other_work_queued: usize,
    ) -> usize {
        if other_work_queued == 0 {
            total_threads.max(1)
        } else {
            1
        }
    }
}

pub(crate) struct ParquetFileCoordinator {
    path: PathBuf,
    archive_path: Vec<String>,
    table: Option<String>,
    slice: Option<ByteRange>,
    format: Format,
    metadata: ArrowReaderMetadata,
    rg_projections: Vec<ProjectionMask>,
    header_events: Mutex<Vec<SearchEvent>>,
    depth_warning: Mutex<Option<SearchEvent>>,
    schema_matches: u64,
    metadata_matches: u64,
    columns_scanned: usize,
    max_count: Option<u64>,
    matched: AtomicU64,
    slots: Mutex<Vec<Option<Result<RowGroupResult, DripError>>>>,
    remaining: AtomicUsize,
}

pub(crate) enum WorkItem {
    ParquetRowGroup {
        file_id: u64,
        rg_idx: usize,
        slot_idx: usize,
        row_offset: u64,
        coordinator: Arc<ParquetFileCoordinator>,
    },
    OpenFile {
        file_id: u64,
        file: DiscoveredTarget,
    },
    ArchiveWorker {
        archive_id: u64,
        size_bytes: u64,
        pool: Arc<ArchiveWorkPool>,
    },
}

struct QueuedWork(WorkItem);

impl QueuedWork {
    fn sort_key(&self) -> (u8, u64, u64, usize) {
        match &self.0 {
            // Tier 3 (highest): Row groups of already-opened Parquet files (lower file_id, then lower rg_idx).
            WorkItem::ParquetRowGroup {
                file_id, rg_idx, ..
            } => (3, u64::MAX - *file_id, 0, usize::MAX - *rg_idx),
            // Tier 2: Loose filesystem data files ordered by size descending (LPT), then file_id ascending.
            WorkItem::OpenFile { file_id, file }
                if matches!(file.kind, TargetKind::Data(_)) =>
            {
                (2, file.size_bytes, u64::MAX - *file_id, 0)
            }
            // Tier 1: Members of already-indexed random-access archives (lower archive_id first).
            WorkItem::ArchiveWorker {
                archive_id,
                size_bytes,
                ..
            } => (1, u64::MAX - *archive_id, *size_bytes, 0),
            // Tier 0 (lowest): Open/index next archive ordered by size descending (LPT), then file_id ascending.
            WorkItem::OpenFile { file_id, file } => (0, file.size_bytes, u64::MAX - *file_id, 0),
        }
    }
}

impl PartialEq for QueuedWork {
    fn eq(&self, other: &Self) -> bool {
        self.sort_key() == other.sort_key()
    }
}

impl Eq for QueuedWork {}

impl Ord for QueuedWork {
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.sort_key().cmp(&other.sort_key())
    }
}

impl PartialOrd for QueuedWork {
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

struct WorkQueueState {
    heap: BinaryHeap<QueuedWork>,
    queued_open_files: usize,
    in_flight_work: usize,
    discovery_done: bool,
}

/// Priority work queue coordinating discovery backpressure, row-group fan-out,
/// and clean completion detection across fixed worker threads.
pub(crate) struct WorkQueue {
    state: Mutex<WorkQueueState>,
    work_cv: Condvar,
    space_cv: Condvar,
    max_open_queue: usize,
}

pub(crate) struct WorkGuard<'a> {
    queue: &'a WorkQueue,
}

impl Drop for WorkGuard<'_> {
    fn drop(&mut self) {
        let mut state = self.queue.state.lock().unwrap();
        state.in_flight_work -= 1;
        if state.discovery_done && state.in_flight_work == 0 {
            self.queue.work_cv.notify_all();
        }
    }
}

impl WorkQueue {
    pub(crate) fn new(max_open_queue: usize) -> Self {
        Self {
            state: Mutex::new(WorkQueueState {
                heap: BinaryHeap::new(),
                queued_open_files: 0,
                in_flight_work: 0,
                discovery_done: false,
            }),
            work_cv: Condvar::new(),
            space_cv: Condvar::new(),
            max_open_queue: max_open_queue.max(1),
        }
    }

    /// Push a newly discovered `OpenFile` item, blocking if the open-file queue
    /// is at capacity unless `cancel` is triggered.
    pub(crate) fn push_open_file(&self, item: WorkItem, cancel: &AtomicBool) -> bool {
        let mut state = self.state.lock().unwrap();
        while state.queued_open_files >= self.max_open_queue {
            if cancel.load(Ordering::Acquire) {
                return false;
            }
            state = self.space_cv.wait(state).unwrap();
        }
        if cancel.load(Ordering::Acquire) {
            return false;
        }
        state.heap.push(QueuedWork(item));
        state.queued_open_files += 1;
        state.in_flight_work += 1;
        self.work_cv.notify_one();
        true
    }

    /// Push fan-out work items without blocking (must be called while the parent
    /// `OpenFile`'s `WorkGuard` is still held so `in_flight_work` never drops to zero).
    pub(crate) fn push_fanout(&self, items: Vec<WorkItem>) {
        if items.is_empty() {
            return;
        }
        let mut state = self.state.lock().unwrap();
        let count = items.len();
        for item in items {
            state.heap.push(QueuedWork(item));
        }
        state.in_flight_work += count;
        self.work_cv.notify_all();
    }

    /// Pop the highest-priority work item, or return `None` when cancelled or all work is complete.
    pub(crate) fn pop(&self, cancel: &AtomicBool) -> Option<(WorkItem, WorkGuard<'_>)> {
        let mut state = self.state.lock().unwrap();
        loop {
            if cancel.load(Ordering::Acquire) {
                self.space_cv.notify_all();
                self.work_cv.notify_all();
                return None;
            }
            if let Some(QueuedWork(item)) = state.heap.pop() {
                if matches!(item, WorkItem::OpenFile { .. }) {
                    state.queued_open_files -= 1;
                    self.space_cv.notify_one();
                }
                return Some((item, WorkGuard { queue: self }));
            }
            if state.discovery_done && state.in_flight_work == 0 {
                return None;
            }
            state = self.work_cv.wait(state).unwrap();
        }
    }

    pub(crate) fn mark_discovery_done(&self) {
        let mut state = self.state.lock().unwrap();
        state.discovery_done = true;
        if state.in_flight_work == 0 {
            self.work_cv.notify_all();
        }
    }

    pub(crate) fn notify_cancel(&self) {
        let _state = self.state.lock().unwrap();
        self.work_cv.notify_all();
        self.space_cv.notify_all();
    }
}

struct FileOutcome {
    events: Vec<SearchEvent>,
    matches: u64,
    warnings: u64,
    has_begin: bool,
    compressed_members_skipped: u64,
}

fn outcome_from_events(events: Vec<SearchEvent>) -> FileOutcome {
    let has_begin = matches!(events.first(), Some(SearchEvent::Begin { .. }));
    let mut matches = 0u64;
    let mut warnings = 0u64;
    let mut compressed_members_skipped = 0u64;
    for ev in &events {
        match ev {
            SearchEvent::Match { .. } => matches += 1,
            SearchEvent::Warning { code, .. } => {
                warnings += 1;
                if matches!(code, Some(WarningCode::CompressedArchiveSkipped)) {
                    compressed_members_skipped += 1;
                }
            }
            _ => {}
        }
    }
    FileOutcome {
        events,
        matches,
        warnings,
        has_begin,
        compressed_members_skipped,
    }
}

#[allow(clippy::too_many_arguments)]
fn send_outcome(
    out: &mpsc::SyncSender<FileOutcome>,
    outcome: FileOutcome,
    cancel: &AtomicBool,
    queue: &WorkQueue,
    budget: &EngineBudget,
    spill_budget: &TempSpillBudget,
) -> bool {
    if out.send(outcome).is_err() {
        cancel.store(true, Ordering::Release);
        queue.notify_cancel();
        budget.notify_cancel();
        spill_budget.notify_cancel();
        false
    } else {
        true
    }
}

#[allow(clippy::too_many_arguments)]
fn build_parquet_fanout_items(
    file_id: u64,
    path: PathBuf,
    archive_path: Vec<String>,
    slice: Option<ByteRange>,
    format: Format,
    metadata: ArrowReaderMetadata,
    header_events: Vec<SearchEvent>,
    depth_warning: Option<SearchEvent>,
    schema_matches: u64,
    metadata_matches: u64,
    columns_scanned: usize,
    max_count: Option<u64>,
    row_groups: Vec<(usize, u64, ProjectionMask)>,
) -> Vec<WorkItem> {
    let num_groups = row_groups.len();
    let mut slots = Vec::with_capacity(num_groups);
    slots.resize_with(num_groups, || None);

    let mut rg_projections = Vec::with_capacity(num_groups);
    let mut rg_coords = Vec::with_capacity(num_groups);
    for (rg_idx, row_offset, proj) in row_groups {
        rg_coords.push((rg_idx, row_offset));
        rg_projections.push(proj);
    }

    let coordinator = Arc::new(ParquetFileCoordinator {
        path,
        archive_path,
        table: None,
        slice,
        format,
        metadata,
        rg_projections,
        header_events: Mutex::new(header_events),
        depth_warning: Mutex::new(depth_warning),
        schema_matches,
        metadata_matches,
        columns_scanned,
        max_count,
        matched: AtomicU64::new(schema_matches + metadata_matches),
        slots: Mutex::new(slots),
        remaining: AtomicUsize::new(num_groups),
    });

    rg_coords
        .into_iter()
        .enumerate()
        .map(|(slot_idx, (rg_idx, row_offset))| WorkItem::ParquetRowGroup {
            file_id,
            rg_idx,
            slot_idx,
            row_offset,
            coordinator: Arc::clone(&coordinator),
        })
        .collect()
}

fn assemble_parquet_outcome(coord: &ParquetFileCoordinator) -> FileOutcome {
    let slots = {
        let mut guard = coord.slots.lock().unwrap();
        std::mem::take(&mut *guard)
    };

    let mut parsed_groups = Vec::with_capacity(slots.len());
    for slot in slots {
        match slot {
            Some(Ok(rg_res)) => parsed_groups.push(rg_res),
            Some(Err(err)) => {
                return FileOutcome {
                    events: vec![
                        SearchEvent::Begin {
                            path: coord.path.clone(),
                            archive_path: coord.archive_path.clone(),
                            format: coord.format,
                        },
                        SearchEvent::Warning {
                            path: coord.path.clone(),
                            archive_path: coord.archive_path.clone(),
                            code: err.warning_code(),
                            message: err.to_string(),
                        },
                    ],
                    matches: 0,
                    warnings: 1,
                    has_begin: true,
                    compressed_members_skipped: 0,
                };
            }
            None => {
                return FileOutcome {
                    events: vec![
                        SearchEvent::Begin {
                            path: coord.path.clone(),
                            archive_path: coord.archive_path.clone(),
                            format: coord.format,
                        },
                        SearchEvent::Warning {
                            path: coord.path.clone(),
                            archive_path: coord.archive_path.clone(),
                            code: None,
                            message: "incomplete row-group results".to_owned(),
                        },
                    ],
                    matches: 0,
                    warnings: 1,
                    has_begin: true,
                    compressed_members_skipped: 0,
                };
            }
        }
    }

    let header_events = std::mem::take(&mut *coord.header_events.lock().unwrap());
    let depth_warning = coord.depth_warning.lock().unwrap().take();
    let mut events = Vec::with_capacity(header_events.len() + 3);
    events.push(SearchEvent::Begin {
        path: coord.path.clone(),
        archive_path: coord.archive_path.clone(),
        format: coord.format,
    });
    for mut ev in header_events {
        if !coord.archive_path.is_empty() {
            ev.set_archive_path(coord.archive_path.clone());
        }
        events.push(ev);
    }

    let mut stats = FileStats {
        schema_matches: coord.schema_matches,
        value_matches: 0,
        metadata_matches: coord.metadata_matches,
        rows_scanned: 0,
        columns_scanned: coord.columns_scanned,
        rows_total: None,
    };

    for rg_res in parsed_groups {
        stats.rows_scanned += rg_res.rows_scanned;
        for mut event in rg_res.events {
            if let Some(limit) = coord.max_count
                && stats.total_matches() >= limit
            {
                break;
            }
            if !coord.archive_path.is_empty() {
                event.set_archive_path(coord.archive_path.clone());
            }
            stats.value_matches += 1;
            events.push(event);
        }
    }

    let mut warnings = 0u64;
    if let Some(mut warn_ev) = depth_warning {
        if !coord.archive_path.is_empty() {
            warn_ev.set_archive_path(coord.archive_path.clone());
        }
        warnings = 1;
        events.push(warn_ev);
    }

    let total_matches = stats.total_matches();
    events.push(SearchEvent::End {
        path: coord.path.clone(),
        archive_path: coord.archive_path.clone(),
        stats,
    });

    FileOutcome {
        events,
        matches: total_matches,
        warnings,
        has_begin: true,
        compressed_members_skipped: 0,
    }
}

#[allow(clippy::too_many_arguments)]
fn process_open_data_file(
    file_id: u64,
    path: PathBuf,
    format: Format,
    query: &SearchQuery,
    file_opts: &FileSearchOptions,
    queue: &WorkQueue,
    budget: &EngineBudget,
    cancel: &AtomicBool,
) -> Option<FileOutcome> {
    let _permit = if format.engine_class() == EngineClass::Heavy {
        Some(budget.acquire(cancel)?)
    } else {
        None
    };

    match format {
        Format::Parquet => match prepare_parquet(&path, query, file_opts, cancel) {
            Ok(ParquetPlan::Completed {
                events: inner_events,
                depth_warning,
                stats,
            }) => {
                let mut events = Vec::with_capacity(inner_events.len() + 3);
                events.push(SearchEvent::Begin {
                    path: path.clone(),
                    archive_path: Vec::new(),
                    format,
                });
                events.extend(inner_events);
                let mut warnings = 0u64;
                if let Some(warn_ev) = depth_warning {
                    warnings = 1;
                    events.push(warn_ev);
                }
                events.push(SearchEvent::End {
                    path,
                    archive_path: Vec::new(),
                    stats,
                });
                Some(FileOutcome {
                    events,
                    matches: stats.total_matches(),
                    warnings,
                    has_begin: true,
                    compressed_members_skipped: 0,
                })
            }
            Ok(ParquetPlan::FanOut {
                metadata,
                header_events,
                depth_warning,
                schema_matches,
                metadata_matches,
                columns_scanned,
                row_groups,
            }) => {
                let items = build_parquet_fanout_items(
                    file_id,
                    path,
                    Vec::new(),
                    None,
                    format,
                    metadata,
                    header_events,
                    depth_warning,
                    schema_matches,
                    metadata_matches,
                    columns_scanned,
                    file_opts.max_count,
                    row_groups,
                );
                queue.push_fanout(items);
                None
            }
            Err(err) => Some(FileOutcome {
                events: vec![
                    SearchEvent::Begin {
                        path: path.clone(),
                        archive_path: Vec::new(),
                        format,
                    },
                    SearchEvent::Warning {
                        path,
                        archive_path: Vec::new(),
                        code: err.warning_code(),
                        message: err.to_string(),
                    },
                ],
                matches: 0,
                warnings: 1,
                has_begin: true,
                compressed_members_skipped: 0,
            }),
        },
        Format::ArrowIpc
        | Format::Csv
        | Format::Tsv
        | Format::Jsonl
        | Format::Json
        | Format::Sqlite
        | Format::Xlsx
        | Format::Hdf5
        | Format::DuckDb => {
            let mut match_events = Vec::new();
            match search_file_cancellable(
                &path,
                format,
                query,
                file_opts,
                cancel,
                &mut |ev| match_events.push(ev),
            ) {
                Ok(stats) => {
                    let warnings = match_events
                        .iter()
                        .filter(|e| matches!(e, SearchEvent::Warning { .. }))
                        .count() as u64;
                    let mut events = Vec::with_capacity(match_events.len() + 2);
                    events.push(SearchEvent::Begin {
                        path: path.clone(),
                        archive_path: Vec::new(),
                        format,
                    });
                    events.extend(match_events);
                    events.push(SearchEvent::End {
                        path,
                        archive_path: Vec::new(),
                        stats,
                    });
                    Some(FileOutcome {
                        events,
                        matches: stats.total_matches(),
                        warnings,
                        has_begin: true,
                        compressed_members_skipped: 0,
                    })
                }
                Err(err) => Some(FileOutcome {
                    events: vec![
                        SearchEvent::Begin {
                            path: path.clone(),
                            archive_path: Vec::new(),
                            format,
                        },
                        SearchEvent::Warning {
                            path,
                            archive_path: Vec::new(),
                            code: err.warning_code(),
                            message: err.to_string(),
                        },
                    ],
                    matches: 0,
                    warnings: 1,
                    has_begin: true,
                    compressed_members_skipped: 0,
                }),
            }
        }
    }
}

/// Run the 3-stage streaming parallel search pipeline:
/// parallel discovery -> deduplicating priority dispatcher -> fixed worker pool.
pub(crate) fn run_parallel_search(
    config: &SearchConfig,
    query: &SearchQuery,
    file_opts: &FileSearchOptions,
    worker_threads: usize,
    cancel: &Arc<AtomicBool>,
    sink: &mut dyn FnMut(SearchEvent) -> ControlFlow<()>,
) -> Result<SearchSummary, DripError> {
    let walk_threads = worker_threads.clamp(1, 4);
    let queue = WorkQueue::new((worker_threads * 16).max(64));
    let budget = EngineBudget::new((worker_threads / 2).clamp(1, 2));
    let spill_budget = TempSpillBudget::new(DEFAULT_MAX_CONCURRENT_TEMP_BYTES);
    let archive_opts = ArchiveOptions {
        max_member_size: config
            .max_archive_member_size
            .unwrap_or(DEFAULT_MAX_ARCHIVE_MEMBER_SIZE),
        max_depth: config
            .max_archive_depth
            .unwrap_or(DEFAULT_MAX_ARCHIVE_DEPTH),
    };
    let next_file_id = AtomicU64::new(0);

    let (disc_tx, disc_rx) = mpsc::sync_channel::<DiscoveredItem>(512);
    let (out_tx, out_rx) = mpsc::sync_channel::<FileOutcome>((worker_threads * 8).max(32));
    let walk_stats = Arc::new(Mutex::new(DiscoveryStats::default()));

    let mut summary = SearchSummary::default();

    std::thread::scope(|scope| {
        // Stage 1: Streaming parallel directory traversal.
        let walk_cancel = Arc::clone(cancel);
        let walk_stats_tx = Arc::clone(&walk_stats);
        scope.spawn(move || {
            discover_items_streaming_with_stats(
                &config.paths,
                &config.walk,
                walk_threads,
                &walk_cancel,
                disc_tx,
                walk_stats_tx,
            );
        });

        // Stage 2: Dispatcher (dedup, workload tracking, breadth-first LPT priority queue).
        let queue_ref = &queue;
        let next_file_id_disp = &next_file_id;
        let disp_cancel = Arc::clone(cancel);
        let disp_out = out_tx.clone();
        let budget_disp = &budget;
        let spill_disp = &spill_budget;
        scope.spawn(move || {
            let mut seen_paths: HashSet<(PathBuf, Option<Vec<String>>)> = HashSet::new();
            let mut seen_warnings: HashSet<(PathBuf, Option<WarningCode>, String)> = HashSet::new();
            let mut stats = WorkloadStats::default();
            let mut pending_batch = Vec::with_capacity(64);

            while let Ok(first) = disc_rx.recv() {
                if disp_cancel.load(Ordering::Acquire) {
                    break;
                }
                pending_batch.push(first);
                while pending_batch.len() < 64 {
                    match disc_rx.try_recv() {
                        Ok(item) => pending_batch.push(item),
                        Err(_) => break,
                    }
                }

                for item in pending_batch.drain(..) {
                    if disp_cancel.load(Ordering::Acquire) {
                        break;
                    }
                    let file = match item {
                        DiscoveredItem::Target(t) => t,
                        DiscoveredItem::Warning(w) => {
                            let key = (w.path.clone(), w.code, w.message.clone());
                            if !seen_warnings.insert(key) {
                                continue;
                            }
                            let outcome = FileOutcome {
                                events: vec![SearchEvent::Warning {
                                    path: w.path,
                                    archive_path: Vec::new(),
                                    code: w.code,
                                    message: w.message,
                                }],
                                matches: 0,
                                warnings: 1,
                                has_begin: false,
                                compressed_members_skipped: 0,
                            };
                            if !send_outcome(
                                &disp_out,
                                outcome,
                                &disp_cancel,
                                queue_ref,
                                budget_disp,
                                spill_disp,
                            ) {
                                break;
                            }
                            continue;
                        }
                    };
                    let dedup_key = (
                        file.path.clone(),
                        file.member_path().map(<[String]>::to_vec),
                    );
                    if !seen_paths.insert(dedup_key) {
                        continue;
                    }
                    if let TargetKind::Data(fmt) = file.kind {
                        stats.record(fmt, file.size_bytes);
                    }
                    let file_id = next_file_id_disp.fetch_add(1, Ordering::Relaxed);
                    if !queue_ref.push_open_file(WorkItem::OpenFile { file_id, file }, &disp_cancel)
                    {
                        break;
                    }
                }
            }

            drop(disc_rx);
            drop(disp_out);
            queue_ref.mark_discovery_done();
        });

        // Stage 3: Fixed worker pool consuming the 4-tier priority work queue.
        let budget_ref = &budget;
        let spill_budget_ref = &spill_budget;
        let next_file_id_workers = &next_file_id;
        for _ in 0..worker_threads {
            let worker_out = out_tx.clone();
            let worker_cancel = Arc::clone(cancel);
            std::thread::Builder::new()
                .stack_size(8 * 1024 * 1024)
                .spawn_scoped(scope, move || {
                while let Some((item, _work_guard)) = queue_ref.pop(&worker_cancel) {
                    match item {
                        WorkItem::OpenFile { file_id, file } => match file.kind {
                            TargetKind::Data(format) => {
                                if let Some(outcome) = process_open_data_file(
                                    file_id,
                                    file.path,
                                    format,
                                    query,
                                    file_opts,
                                    queue_ref,
                                    budget_ref,
                                    &worker_cancel,
                                ) && !send_outcome(
                                    &worker_out,
                                    outcome,
                                    &worker_cancel,
                                    queue_ref,
                                    budget_ref,
                                    spill_budget_ref,
                                ) {
                                    break;
                                }
                            }
                            TargetKind::Archive {
                                kind,
                                explicit_file,
                                member_path,
                            } if matches!(
                                kind,
                                ArchiveKind::Zip
                                    | ArchiveKind::MzPeak
                                    | ArchiveKind::TacoZip
                                    | ArchiveKind::Tar
                            ) =>
                            {
                                let size_bytes = file.size_bytes;
                                let res = index_random_access_archive(
                                    &file.path,
                                    kind,
                                    explicit_file,
                                    member_path.as_deref(),
                                    query,
                                    &config.walk,
                                    file_opts,
                                    archive_opts,
                                    budget_ref,
                                    spill_budget_ref,
                                    &worker_cancel,
                                );
                                let mut pipe_broken = false;
                                for batch in res.immediate_events {
                                    if !send_outcome(
                                        &worker_out,
                                        outcome_from_events(batch),
                                        &worker_cancel,
                                        queue_ref,
                                        budget_ref,
                                        spill_budget_ref,
                                    ) {
                                        pipe_broken = true;
                                        break;
                                    }
                                }
                                if pipe_broken {
                                    break;
                                }
                                if let Some(pool) = res.pool
                                    && !worker_cancel.load(Ordering::Acquire)
                                {
                                    let token_count = pool.len().min(worker_threads).max(1);
                                    let tokens = (0..token_count)
                                        .map(|_| WorkItem::ArchiveWorker {
                                            archive_id: file_id,
                                            size_bytes,
                                            pool: Arc::clone(&pool),
                                        })
                                        .collect();
                                    queue_ref.push_fanout(tokens);
                                }
                            }
                            TargetKind::Archive {
                                kind,
                                explicit_file,
                                member_path,
                            } => {
                                search_archive_cancellable(
                                    &file.path,
                                    kind,
                                    explicit_file,
                                    member_path.as_deref(),
                                    query,
                                    &config.walk,
                                    file_opts,
                                    archive_opts,
                                    budget_ref,
                                    spill_budget_ref,
                                    &worker_cancel,
                                    &mut |events| {
                                        if worker_cancel.load(Ordering::Acquire) {
                                            return;
                                        }
                                        let _ = send_outcome(
                                            &worker_out,
                                            outcome_from_events(events),
                                            &worker_cancel,
                                            queue_ref,
                                            budget_ref,
                                            spill_budget_ref,
                                        );
                                    },
                                );
                                if worker_cancel.load(Ordering::Acquire) {
                                    break;
                                }
                            }
                        },
                        WorkItem::ArchiveWorker {
                            archive_id,
                            size_bytes,
                            pool,
                        } => {
                            if let Some(task_idx) = pool.pop_next() {
                                match execute_archive_task(
                                    &pool,
                                    task_idx,
                                    query,
                                    &config.walk,
                                    file_opts,
                                    archive_opts,
                                    budget_ref,
                                    spill_budget_ref,
                                    &worker_cancel,
                                ) {
                                    ArchiveTaskResult::Completed(batches) => {
                                        let mut pipe_broken = false;
                                        for batch in batches {
                                            if !send_outcome(
                                                &worker_out,
                                                outcome_from_events(batch),
                                                &worker_cancel,
                                                queue_ref,
                                                budget_ref,
                                                spill_budget_ref,
                                            ) {
                                                pipe_broken = true;
                                                break;
                                            }
                                        }
                                        if pipe_broken {
                                            break;
                                        }
                                    }
                                    ArchiveTaskResult::ParquetFanOut {
                                        outer_path,
                                        archive_path,
                                        range,
                                        plan,
                                    } => {
                                        if let ParquetPlan::FanOut {
                                            metadata,
                                            header_events,
                                            depth_warning,
                                            schema_matches,
                                            metadata_matches,
                                            columns_scanned,
                                            row_groups,
                                        } = *plan
                                        {
                                            let pq_file_id = next_file_id_workers
                                                .fetch_add(1, Ordering::Relaxed);
                                            let items = build_parquet_fanout_items(
                                                pq_file_id,
                                                outer_path,
                                                archive_path,
                                                Some(range),
                                                Format::Parquet,
                                                metadata,
                                                header_events,
                                                depth_warning,
                                                schema_matches,
                                                metadata_matches,
                                                columns_scanned,
                                                file_opts.max_count,
                                                row_groups,
                                            );
                                            queue_ref.push_fanout(items);
                                        }
                                    }
                                }
                                if !worker_cancel.load(Ordering::Acquire) && pool.has_remaining() {
                                    queue_ref.push_fanout(vec![WorkItem::ArchiveWorker {
                                        archive_id,
                                        size_bytes,
                                        pool,
                                    }]);
                                }
                            }
                        }
                        WorkItem::ParquetRowGroup {
                            rg_idx,
                            slot_idx,
                            row_offset,
                            coordinator,
                            ..
                        } => {
                            let res = scan_parquet_row_group(
                                &coordinator.path,
                                coordinator.table.as_deref(),
                                coordinator.slice,
                                &coordinator.metadata,
                                &coordinator.rg_projections[slot_idx],
                                rg_idx,
                                row_offset,
                                query,
                                file_opts,
                                &coordinator.matched,
                                &worker_cancel,
                            );
                            {
                                let mut slots = coordinator.slots.lock().unwrap();
                                slots[slot_idx] = Some(res);
                            }
                            if coordinator.remaining.fetch_sub(1, Ordering::AcqRel) == 1
                                && !send_outcome(
                                    &worker_out,
                                    assemble_parquet_outcome(&coordinator),
                                    &worker_cancel,
                                    queue_ref,
                                    budget_ref,
                                    spill_budget_ref,
                                )
                            {
                                break;
                            }
                        }
                    }
                }
            })
            .expect("spawn worker thread");
        }
        drop(out_tx);

        // Receiver loop on the calling thread. Poll periodically so external
        // cancellation always wakes blocked dispatcher/worker/budget waiters.
        loop {
            let outcome = match out_rx.recv_timeout(std::time::Duration::from_millis(25)) {
                Ok(outcome) => outcome,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {
                    if cancel.load(Ordering::Acquire) {
                        queue.notify_cancel();
                        budget.notify_cancel();
                        spill_budget.notify_cancel();
                        break;
                    }
                    continue;
                }
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
            };
            if cancel.load(Ordering::Acquire) {
                queue.notify_cancel();
                budget.notify_cancel();
                spill_budget.notify_cancel();
                break;
            }
            if outcome.has_begin {
                summary.files_searched += 1;
            }
            summary.total_matches += outcome.matches;
            summary.warnings += outcome.warnings;
            summary.discovery.skipped_compressed_members += outcome.compressed_members_skipped;
            let mut stopped = false;
            for event in outcome.events {
                match &event {
                    SearchEvent::Begin { format, .. } => {
                        summary.discovery.record_scanned(*format);
                    }
                    SearchEvent::End { stats, .. } => {
                        summary.discovery.rows_scanned += stats.rows_scanned;
                        if file_opts.scope.values && stats.columns_scanned == 0 {
                            summary.discovery.files_without_text_columns += 1;
                        }
                    }
                    _ => {}
                }
                if sink(event).is_break() {
                    cancel.store(true, Ordering::Release);
                    queue.notify_cancel();
                    budget.notify_cancel();
                    spill_budget.notify_cancel();
                    stopped = true;
                    break;
                }
            }
            if stopped {
                break;
            }
        }
        // Explicitly drop receiver before scope joins workers so any blocked send() unblocks.
        drop(out_rx);
    });

    if let Ok(guard) = walk_stats.lock() {
        summary.discovery.merge_skips(&guard);
    }

    Ok(summary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Barrier;

    fn make_open(file_id: u64, size_bytes: u64) -> WorkItem {
        WorkItem::OpenFile {
            file_id,
            file: DiscoveredTarget {
                path: PathBuf::from(format!("f_{file_id}.parquet")),
                kind: TargetKind::Data(Format::Parquet),
                size_bytes,
            },
        }
    }

    fn make_open_archive(file_id: u64, size_bytes: u64) -> WorkItem {
        WorkItem::OpenFile {
            file_id,
            file: DiscoveredTarget {
                path: PathBuf::from(format!("arch_{file_id}.zip")),
                kind: TargetKind::Archive {
                    kind: ArchiveKind::Zip,
                    explicit_file: false,
                    member_path: None,
                },
                size_bytes,
            },
        }
    }

    fn make_dummy_coordinator(file_name: &str, num_slots: usize) -> Arc<ParquetFileCoordinator> {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("meta.parquet");
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "s",
            arrow_schema::DataType::Utf8,
            false,
        )]));
        let batch = arrow_array::RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(arrow_array::StringArray::from(vec!["a"]))],
        )
        .unwrap();
        let file = std::fs::File::create(&p).unwrap();
        let mut writer = parquet::arrow::ArrowWriter::try_new(file, schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
        let f = std::fs::File::open(&p).unwrap();
        let metadata =
            ArrowReaderMetadata::load(&f, parquet::arrow::arrow_reader::ArrowReaderOptions::new())
                .unwrap();

        let mut slots = Vec::with_capacity(num_slots);
        slots.resize_with(num_slots, || None);

        Arc::new(ParquetFileCoordinator {
            path: PathBuf::from(file_name),
            archive_path: Vec::new(),
            table: None,
            slice: None,
            format: Format::Parquet,
            metadata,
            rg_projections: vec![ProjectionMask::all(); num_slots],
            header_events: Mutex::new(Vec::new()),
            depth_warning: Mutex::new(None),
            schema_matches: 0,
            metadata_matches: 0,
            columns_scanned: 1,
            max_count: None,
            matched: AtomicU64::new(0),
            slots: Mutex::new(slots),
            remaining: AtomicUsize::new(num_slots),
        })
    }

    #[test]
    fn work_queue_prioritizes_fanout_and_larger_files() {
        let queue = WorkQueue::new(16);
        let cancel = AtomicBool::new(false);

        assert!(queue.push_open_file(make_open(0, 100), &cancel));
        assert!(queue.push_open_file(make_open(1, 1_000), &cancel));
        assert!(queue.push_open_file(make_open(2, 500), &cancel));
        queue.mark_discovery_done();

        // First pop: largest OpenFile (file_id 1, size 1000).
        let (first, guard1) = queue.pop(&cancel).expect("first item");
        assert!(matches!(first, WorkItem::OpenFile { file_id: 1, .. }));

        // Simulate Parquet fan-out while holding guard1.
        let coord = make_dummy_coordinator("f_1.parquet", 2);
        queue.push_fanout(vec![
            WorkItem::ParquetRowGroup {
                file_id: 1,
                rg_idx: 1,
                slot_idx: 1,
                row_offset: 10,
                coordinator: Arc::clone(&coord),
            },
            WorkItem::ParquetRowGroup {
                file_id: 1,
                rg_idx: 0,
                slot_idx: 0,
                row_offset: 0,
                coordinator: Arc::clone(&coord),
            },
        ]);
        drop(guard1);

        // Next two pops must be ParquetRowGroup in ascending rg_idx order, ahead of remaining OpenFiles.
        let (rg0, _g0) = queue.pop(&cancel).expect("rg0");
        assert!(matches!(
            rg0,
            WorkItem::ParquetRowGroup {
                file_id: 1,
                rg_idx: 0,
                ..
            }
        ));
        let (rg1, _g1) = queue.pop(&cancel).expect("rg1");
        assert!(matches!(
            rg1,
            WorkItem::ParquetRowGroup {
                file_id: 1,
                rg_idx: 1,
                ..
            }
        ));

        // Remaining OpenFiles in descending size_bytes order: file_id 2 (500) then file_id 0 (100).
        let (next, _gn) = queue.pop(&cancel).expect("file 2");
        assert!(matches!(next, WorkItem::OpenFile { file_id: 2, .. }));
        let (last, _gl) = queue.pop(&cancel).expect("file 0");
        assert!(matches!(last, WorkItem::OpenFile { file_id: 0, .. }));
    }

    #[test]
    fn work_queue_enforces_breadth_first_archive_tiers() {
        let queue = WorkQueue::new(16);
        let cancel = AtomicBool::new(false);
        let coord = make_dummy_coordinator("f_9.parquet", 1);

        let pool_early = ArchiveWorkPool::empty_for_test(PathBuf::from("a10.zip"));
        let pool_late = ArchiveWorkPool::empty_for_test(PathBuf::from("a20.zip"));

        // Push archives (even huge ones!), small loose data file, ArchiveWorker tokens, and ParquetRowGroup.
        assert!(queue.push_open_file(make_open_archive(1, 50_000_000), &cancel));
        assert!(queue.push_open_file(make_open_archive(2, 100_000_000), &cancel));
        assert!(queue.push_open_file(make_open(3, 64), &cancel));
        assert!(queue.push_open_file(make_open(4, 256), &cancel));
        queue.mark_discovery_done();

        // Hold an in-flight guard while fanning out lower-id and higher-id ArchiveWorker + ParquetRowGroup.
        let (top_data, guard) = queue.pop(&cancel).expect("loose data 4");
        assert!(matches!(top_data, WorkItem::OpenFile { file_id: 4, .. }));

        queue.push_fanout(vec![
            WorkItem::ArchiveWorker {
                archive_id: 20,
                size_bytes: 99_999,
                pool: Arc::clone(&pool_late),
            },
            WorkItem::ArchiveWorker {
                archive_id: 10,
                size_bytes: 1_000,
                pool: Arc::clone(&pool_early),
            },
            WorkItem::ParquetRowGroup {
                file_id: 9,
                rg_idx: 0,
                slot_idx: 0,
                row_offset: 0,
                coordinator: Arc::clone(&coord),
            },
        ]);
        drop(guard);

        // Tier 3: ParquetRowGroup pops first.
        let (t3, g3) = queue.pop(&cancel).unwrap();
        assert!(matches!(t3, WorkItem::ParquetRowGroup { file_id: 9, .. }));
        drop(g3);

        // Tier 2: Loose data file 3 (64 bytes) pops ahead of ALL archives & ArchiveWorkers.
        let (t2, g2) = queue.pop(&cancel).unwrap();
        assert!(matches!(t2, WorkItem::OpenFile { file_id: 3, .. }));
        drop(g2);

        // Tier 1: ArchiveWorker pops ahead of opening new archives, ordered by archive_id ascending (10 before 20).
        let (t1a, g1a) = queue.pop(&cancel).unwrap();
        assert!(matches!(t1a, WorkItem::ArchiveWorker { archive_id: 10, .. }));
        drop(g1a);
        let (t1b, g1b) = queue.pop(&cancel).unwrap();
        assert!(matches!(t1b, WorkItem::ArchiveWorker { archive_id: 20, .. }));
        drop(g1b);

        // Tier 0: Unopened archives pop last, ordered by size_bytes descending (2 before 1).
        let (t0a, g0a) = queue.pop(&cancel).unwrap();
        assert!(matches!(t0a, WorkItem::OpenFile { file_id: 2, .. }));
        drop(g0a);
        let (t0b, g0b) = queue.pop(&cancel).unwrap();
        assert!(matches!(t0b, WorkItem::OpenFile { file_id: 1, .. }));
        drop(g0b);

        assert!(queue.pop(&cancel).is_none());
    }

    #[test]
    fn engine_budget_enforces_limit_and_releases_on_drop() {
        let budget = EngineBudget::new(2);
        let cancel = AtomicBool::new(false);
        let active = AtomicUsize::new(0);
        let max_observed = AtomicUsize::new(0);
        let barrier = Barrier::new(4);

        std::thread::scope(|s| {
            for _ in 0..4 {
                s.spawn(|| {
                    barrier.wait();
                    let _permit = budget.acquire(&cancel).expect("acquired permit");
                    let now = active.fetch_add(1, Ordering::SeqCst) + 1;
                    max_observed.fetch_max(now, Ordering::SeqCst);
                    std::thread::yield_now();
                    active.fetch_sub(1, Ordering::SeqCst);
                });
            }
        });

        assert!(max_observed.load(Ordering::SeqCst) <= 2);
        assert_eq!(active.load(Ordering::SeqCst), 0);

        // Permits are fully restored after all guards drop.
        let _p1 = budget.acquire(&cancel).unwrap();
        let _p2 = budget.acquire(&cancel).unwrap();
    }

    #[test]
    fn engine_budget_unblocks_on_cancel() {
        let budget = EngineBudget::new(1);
        let cancel = AtomicBool::new(false);
        let _held = budget.acquire(&cancel).expect("first permit");

        std::thread::scope(|s| {
            let handle = s.spawn(|| budget.acquire(&cancel).is_none());
            // Give the waiter a chance to enter wait, then cancel.
            std::thread::yield_now();
            cancel.store(true, Ordering::Release);
            budget.notify_cancel();
            assert!(handle.join().unwrap(), "acquire must unblock with None");
        });
    }

    #[test]
    fn engine_budget_adaptive_internal_threads() {
        let budget = EngineBudget::new(2);
        assert_eq!(budget.recommended_internal_threads(8, 0), 8);
        assert_eq!(budget.recommended_internal_threads(8, 5), 1);
        assert_eq!(budget.recommended_internal_threads(0, 0), 1);

        let mut stats = WorkloadStats::default();
        stats.record(Format::Parquet, 128);
        stats.record(Format::Parquet, 256);
        assert_eq!(stats.count_for(Format::Parquet), 2);
        assert_eq!(stats.bytes_for(Format::Parquet), 384);
        assert_eq!(stats.count_for(Format::ArrowIpc), 0);
    }

    #[test]
    fn engine_budget_and_work_queue_unblock_all_waiters_on_external_cancel() {
        let budget = EngineBudget::new(1);
        let cancel = AtomicBool::new(false);
        let held = budget.acquire(&cancel).expect("first permit");

        std::thread::scope(|s| {
            let w1 = s.spawn(|| budget.acquire(&cancel).is_none());
            let w2 = s.spawn(|| budget.acquire(&cancel).is_none());
            std::thread::sleep(std::time::Duration::from_millis(20));
            // External cancel without calling notify_cancel(): dropping `held` must wake both waiters.
            cancel.store(true, Ordering::Release);
            drop(held);
            assert!(w1.join().unwrap(), "waiter 1 must unblock");
            assert!(w2.join().unwrap(), "waiter 2 must unblock");
        });

        let queue = WorkQueue::new(1);
        let q_cancel = AtomicBool::new(false);
        assert!(queue.push_open_file(make_open(0, 10), &q_cancel));
        std::thread::scope(|s| {
            let pusher = s.spawn(|| queue.push_open_file(make_open(1, 10), &q_cancel));
            std::thread::sleep(std::time::Duration::from_millis(20));
            q_cancel.store(true, Ordering::Release);
            // Worker observing cancel in pop() must notify space_cv so pusher unblocks.
            assert!(queue.pop(&q_cancel).is_none());
            assert!(!pusher.join().unwrap(), "blocked pusher must return false on cancel");
        });
    }
}
