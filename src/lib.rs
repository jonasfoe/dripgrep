//! Core library for `dripgrep`, a ripgrep-inspired search tool for
//! structured columnar data.

pub mod catalog;
pub mod cli;
pub mod credentials;
pub mod error;
pub mod format;
pub mod head;
pub mod matcher;
pub mod mcp;
pub mod model;
pub mod output;
pub(crate) mod scheduler;
pub mod text;
pub mod walk;

use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::credentials::{PasswordConfig, PasswordStore};
use crate::error::DripError;
use crate::format::archive::{
    ArchiveOptions, DEFAULT_MAX_ARCHIVE_DEPTH, DEFAULT_MAX_ARCHIVE_MEMBER_SIZE,
    DEFAULT_MAX_CONCURRENT_TEMP_BYTES, TempSpillBudget, search_archive_cancellable,
};
use crate::format::{FileSearchOptions, SearchScope, search_file_cancellable};
use crate::matcher::{
    ColumnFilter, FieldPredicate, Matcher, MatcherOptions, SearchQuery, TableFilter,
};
use crate::model::{DiscoveryStats, Format, SearchEvent, SearchSummary, WarningCode};
use crate::scheduler::{EngineBudget, effective_threads, run_parallel_search};
use crate::walk::{DiscoveredItem, TargetKind, WalkOptions, discover_items_with_stats};

/// High-level configuration for running a search across files and directories.
#[derive(Debug, Clone)]
pub struct SearchConfig {
    /// Regex or literal pattern string (unused when `patterns` or `where_clauses` is non-empty).
    pub pattern: String,
    /// Optional repeatable regex/literal patterns ORed together (`-e` / `--regexp`).
    pub patterns: Vec<String>,
    /// Optional `COLUMN_GLOB:VALUE` typed predicates (`AND` semantics per row).
    pub where_clauses: Vec<String>,
    /// Paths to search (files and/or directories).
    pub paths: Vec<PathBuf>,
    /// Pattern matching options.
    pub matcher: MatcherOptions,
    /// Directory traversal options.
    pub walk: WalkOptions,
    /// Scope (schema, values, or both).
    pub scope: SearchScope,
    /// Optional column path/glob filters (case-sensitive, supports nested paths; empty = all).
    pub columns: Vec<String>,
    /// Optional case-insensitive column path/glob filters (empty = all).
    pub icolumns: Vec<String>,
    /// Optional case-insensitive table/sheet/group glob filters (empty = all; skips unnamed flat files).
    pub tables: Vec<String>,
    /// Also pattern-search non-text scalar columns (numbers, booleans, dates, VARIANT).
    pub all_types: bool,
    /// Search raw binary/BLOB columns as strict UTF-8 text (invalid UTF-8 cells skipped).
    pub binary_as_utf8: bool,
    /// Optional maximum number of matches per file.
    pub max_count: Option<u64>,
    /// Maximum nested field depth to descend (`None` = default safety cap 64 with warning).
    pub max_field_depth: Option<usize>,
    /// Maximum decompressed/extracted bytes per archive member (`None` = 512 MiB; `Some(0)` = unlimited).
    pub max_archive_member_size: Option<u64>,
    /// Maximum nested archive-in-archive recursion depth (`None` = default 1).
    pub max_archive_depth: Option<usize>,
    /// Number of worker threads (`0` = automatic, `1` = single-threaded).
    pub threads: usize,
    /// Password rules, password files, env vars, and opt-in defaults for encrypted files/archives.
    pub passwords: PasswordConfig,
}

impl SearchConfig {
    /// Create a default configuration searching `paths` for `pattern`.
    pub fn new(pattern: impl Into<String>, paths: Vec<PathBuf>) -> Self {
        Self {
            pattern: pattern.into(),
            patterns: Vec::new(),
            where_clauses: Vec::new(),
            paths,
            matcher: MatcherOptions::default(),
            walk: WalkOptions::default(),
            scope: SearchScope::default(),
            columns: Vec::new(),
            icolumns: Vec::new(),
            tables: Vec::new(),
            all_types: false,
            binary_as_utf8: false,
            max_count: None,
            max_field_depth: None,
            max_archive_member_size: None,
            max_archive_depth: None,
            threads: 0,
            passwords: PasswordConfig::default(),
        }
    }

    /// Create a configuration searching `paths` using typed `COLUMN_GLOB:VALUE` predicates.
    pub fn new_where(where_clauses: Vec<String>, paths: Vec<PathBuf>) -> Self {
        Self {
            pattern: String::new(),
            patterns: Vec::new(),
            where_clauses,
            paths,
            matcher: MatcherOptions::default(),
            walk: WalkOptions::default(),
            scope: SearchScope::default(),
            columns: Vec::new(),
            icolumns: Vec::new(),
            tables: Vec::new(),
            all_types: false,
            binary_as_utf8: false,
            max_count: None,
            max_field_depth: None,
            max_archive_member_size: None,
            max_archive_depth: None,
            threads: 0,
            passwords: PasswordConfig::default(),
        }
    }
}

fn run_single_file_cancellable(
    path: &Path,
    format: Format,
    query: &SearchQuery,
    file_opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent) -> ControlFlow<()>,
) -> (u64, u64, u64, Option<usize>) {
    if sink(SearchEvent::Begin {
        path: path.to_path_buf(),
        archive_path: Vec::new(),
        format,
    })
    .is_break()
    {
        cancel.store(true, Ordering::Release);
        return (0, 0, 0, None);
    }

    let mut cancelled_by_sink = false;
    let mut delivered_matches = 0u64;
    let mut delivered_warnings = 0u64;
    let res = search_file_cancellable(path, format, query, file_opts, cancel, &mut |ev| {
        if cancelled_by_sink || cancel.load(Ordering::Relaxed) {
            return;
        }
        match &ev {
            SearchEvent::Match { .. } => delivered_matches += 1,
            SearchEvent::Warning { .. } => delivered_warnings += 1,
            _ => {}
        }
        if sink(ev).is_break() {
            cancelled_by_sink = true;
            cancel.store(true, Ordering::Release);
        }
    });

    if cancelled_by_sink || cancel.load(Ordering::Relaxed) {
        return (delivered_matches, delivered_warnings, 0, None);
    }

    match res {
        Ok(stats) => {
            let rows_scanned = stats.rows_scanned;
            let cols_scanned = stats.columns_scanned;
            if sink(SearchEvent::End {
                path: path.to_path_buf(),
                archive_path: Vec::new(),
                stats,
            })
            .is_break()
            {
                cancel.store(true, Ordering::Release);
            }
            (
                delivered_matches,
                delivered_warnings,
                rows_scanned,
                Some(cols_scanned),
            )
        }
        Err(err) => {
            delivered_warnings += 1;
            if sink(SearchEvent::Warning {
                path: path.to_path_buf(),
                archive_path: Vec::new(),
                code: err.warning_code(),
                message: err.to_string(),
            })
            .is_break()
            {
                cancel.store(true, Ordering::Release);
            }
            (delivered_matches, delivered_warnings, 0, None)
        }
    }
}

/// Execute a search according to `config`, streaming [`SearchEvent`]s to `sink`.
///
/// Per-file read/parse failures are emitted as [`SearchEvent::Warning`] rather
/// than aborting the whole search. Fatal errors (such as an invalid regex)
/// return `Err(DripError)`.
pub fn search_paths(
    config: &SearchConfig,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<SearchSummary, DripError> {
    let cancel = Arc::new(AtomicBool::new(false));
    search_paths_cancellable(config, cancel, &mut |ev| {
        sink(ev);
        ControlFlow::Continue(())
    })
}

/// Execute a cancellable search according to `config`, streaming [`SearchEvent`]s
/// to `sink` until completion, external cancellation via `cancel`, or
/// `ControlFlow::Break(())` from `sink`.
pub fn search_paths_cancellable(
    config: &SearchConfig,
    cancel: Arc<AtomicBool>,
    sink: &mut dyn FnMut(SearchEvent) -> ControlFlow<()>,
) -> Result<SearchSummary, DripError> {
    search_paths_internal(config, false, cancel, sink)
}

pub(crate) fn search_paths_internal(
    config: &SearchConfig,
    collect_row_counts: bool,
    cancel: Arc<AtomicBool>,
    sink: &mut dyn FnMut(SearchEvent) -> ControlFlow<()>,
) -> Result<SearchSummary, DripError> {
    let query = if config.where_clauses.is_empty() {
        let matcher = if !config.patterns.is_empty() {
            Matcher::new_many(&config.patterns, config.matcher)?
        } else {
            Matcher::new(&config.pattern, config.matcher)?
        };
        SearchQuery::Pattern(matcher)
    } else {
        let preds = config
            .where_clauses
            .iter()
            .map(|spec| FieldPredicate::parse(spec, config.matcher))
            .collect::<Result<Vec<_>, _>>()?;
        SearchQuery::Where(preds)
    };
    crate::walk::validate_virtual_paths(&config.paths)?;
    crate::walk::validate_walk_options(&config.walk)?;
    let compiled_column_filter = ColumnFilter::new(&config.columns, &config.icolumns)?;
    let compiled_table_filter = TableFilter::new(&config.tables)?;
    let password_store = Arc::new(PasswordStore::from_config(&config.passwords)?);
    let threads = effective_threads(config.threads);
    let file_opts = FileSearchOptions {
        scope: config.scope,
        columns: config.columns.clone(),
        icolumns: config.icolumns.clone(),
        tables: config.tables.clone(),
        all_types: config.all_types,
        binary_as_utf8: config.binary_as_utf8,
        max_count: config.max_count,
        max_field_depth: config.max_field_depth,
        parallel: threads > 1,
        collect_row_counts,
        compiled_column_filter: Some(compiled_column_filter),
        compiled_table_filter: Some(compiled_table_filter),
        passwords: Some(password_store),
    };

    if threads <= 1 {
        let mut summary = SearchSummary::default();
        if cancel.load(Ordering::Acquire) {
            return Ok(summary);
        }
        let mut walk_stats = DiscoveryStats::default();
        let items = discover_items_with_stats(&config.paths, &config.walk, &mut walk_stats);
        summary.discovery.merge_skips(&walk_stats);
        let archive_opts = ArchiveOptions {
            max_member_size: config
                .max_archive_member_size
                .unwrap_or(DEFAULT_MAX_ARCHIVE_MEMBER_SIZE),
            max_depth: config
                .max_archive_depth
                .unwrap_or(DEFAULT_MAX_ARCHIVE_DEPTH),
        };
        let engine_budget = EngineBudget::new(1);
        let spill_budget = TempSpillBudget::new(DEFAULT_MAX_CONCURRENT_TEMP_BYTES);

        for item in items {
            if cancel.load(Ordering::Acquire) {
                break;
            }
            let target = match item {
                DiscoveredItem::Target(t) => t,
                DiscoveredItem::Warning(w) => {
                    summary.warnings += 1;
                    if sink(SearchEvent::Warning {
                        path: w.path,
                        archive_path: Vec::new(),
                        code: w.code,
                        message: w.message,
                    })
                    .is_break()
                    {
                        cancel.store(true, Ordering::Release);
                        break;
                    }
                    continue;
                }
            };
            match target.kind {
                TargetKind::Data(format) => {
                    summary.files_searched += 1;
                    summary.discovery.record_scanned(format);
                    let (matches, warnings, rows_scanned, cols_scanned) =
                        run_single_file_cancellable(
                            &target.path,
                            format,
                            &query,
                            &file_opts,
                            &cancel,
                            sink,
                        );
                    summary.total_matches += matches;
                    summary.warnings += warnings;
                    summary.discovery.rows_scanned += rows_scanned;
                    if file_opts.scope.values && cols_scanned == Some(0) {
                        summary.discovery.files_without_text_columns += 1;
                    }
                }
                TargetKind::Archive {
                    kind,
                    explicit_file,
                    member_path,
                } => {
                    search_archive_cancellable(
                        &target.path,
                        kind,
                        explicit_file,
                        member_path.as_deref(),
                        &query,
                        &config.walk,
                        &file_opts,
                        archive_opts,
                        &engine_budget,
                        &spill_budget,
                        &cancel,
                        &mut |events| {
                            if cancel.load(Ordering::Relaxed) {
                                return;
                            }
                            if let Some(SearchEvent::Begin { format, .. }) = events.first() {
                                summary.files_searched += 1;
                                summary.discovery.record_scanned(*format);
                            }
                            for ev in events {
                                match &ev {
                                    SearchEvent::Match { .. } => summary.total_matches += 1,
                                    SearchEvent::Warning { code, .. } => {
                                        summary.warnings += 1;
                                        if matches!(
                                            code,
                                            Some(WarningCode::CompressedArchiveSkipped)
                                        ) {
                                            summary.discovery.skipped_compressed_members += 1;
                                        }
                                    }
                                    SearchEvent::End { stats, .. } => {
                                        summary.discovery.rows_scanned += stats.rows_scanned;
                                        if file_opts.scope.values && stats.columns_scanned == 0 {
                                            summary.discovery.files_without_text_columns += 1;
                                        }
                                    }
                                    _ => {}
                                }
                                if sink(ev).is_break() {
                                    cancel.store(true, Ordering::Release);
                                    break;
                                }
                            }
                        },
                    );
                }
            }
            if cancel.load(Ordering::Acquire) {
                break;
            }
        }
        return Ok(summary);
    }

    run_parallel_search(config, &query, &file_opts, threads, &cancel, sink)
}
