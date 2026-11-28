//! Core library for `dripgrep`, a ripgrep-inspired search tool for
//! structured columnar data.

pub mod cli;
pub mod error;
pub mod format;
pub mod matcher;
pub mod model;
pub mod output;
pub(crate) mod scheduler;
pub mod text;
pub mod walk;

use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use crate::error::DripError;
use crate::format::{FileSearchOptions, SearchScope, search_file_cancellable};
use crate::matcher::{FieldPredicate, Matcher, MatcherOptions, SearchQuery};
use crate::model::{Format, SearchEvent, SearchSummary};
use crate::scheduler::{effective_threads, run_parallel_search};
use crate::walk::{WalkOptions, discover_files};

/// High-level configuration for running a search across files and directories.
#[derive(Debug, Clone)]
pub struct SearchConfig {
    /// Regex or literal pattern string (unused when `where_clauses` is non-empty).
    pub pattern: String,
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
    /// Optional column name filters (exact case-sensitive match; empty = all).
    pub columns: Vec<String>,
    /// Also pattern-search non-text scalar columns (numbers, booleans, dates, VARIANT).
    pub all_types: bool,
    /// Optional maximum number of matches per file.
    pub max_count: Option<u64>,
    /// Number of worker threads (`0` = automatic, `1` = single-threaded).
    pub threads: usize,
}

impl SearchConfig {
    /// Create a default configuration searching `paths` for `pattern`.
    pub fn new(pattern: impl Into<String>, paths: Vec<PathBuf>) -> Self {
        Self {
            pattern: pattern.into(),
            where_clauses: Vec::new(),
            paths,
            matcher: MatcherOptions::default(),
            walk: WalkOptions::default(),
            scope: SearchScope::default(),
            columns: Vec::new(),
            all_types: false,
            max_count: None,
            threads: 0,
        }
    }

    /// Create a configuration searching `paths` using typed `COLUMN_GLOB:VALUE` predicates.
    pub fn new_where(where_clauses: Vec<String>, paths: Vec<PathBuf>) -> Self {
        Self {
            pattern: String::new(),
            where_clauses,
            paths,
            matcher: MatcherOptions::default(),
            walk: WalkOptions::default(),
            scope: SearchScope::default(),
            columns: Vec::new(),
            all_types: false,
            max_count: None,
            threads: 0,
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
) -> (u64, bool) {
    if sink(SearchEvent::Begin {
        path: path.to_path_buf(),
        format,
    })
    .is_break()
    {
        cancel.store(true, Ordering::Release);
        return (0, false);
    }

    let mut cancelled_by_sink = false;
    let res = search_file_cancellable(path, format, query, file_opts, cancel, &mut |ev| {
        if cancelled_by_sink || cancel.load(Ordering::Relaxed) {
            return;
        }
        if sink(ev).is_break() {
            cancelled_by_sink = true;
            cancel.store(true, Ordering::Release);
        }
    });

    if cancelled_by_sink || cancel.load(Ordering::Relaxed) {
        return (0, false);
    }

    match res {
        Ok(stats) => {
            let matches = stats.total_matches();
            if sink(SearchEvent::End {
                path: path.to_path_buf(),
                stats,
            })
            .is_break()
            {
                cancel.store(true, Ordering::Release);
            }
            (matches, false)
        }
        Err(err) => {
            if sink(SearchEvent::Warning {
                path: path.to_path_buf(),
                message: err.to_string(),
            })
            .is_break()
            {
                cancel.store(true, Ordering::Release);
            }
            (0, true)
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
    let query = if config.where_clauses.is_empty() {
        SearchQuery::Pattern(Matcher::new(&config.pattern, config.matcher)?)
    } else {
        let preds = config
            .where_clauses
            .iter()
            .map(|spec| FieldPredicate::parse(spec, config.matcher))
            .collect::<Result<Vec<_>, _>>()?;
        SearchQuery::Where(preds)
    };
    let threads = effective_threads(config.threads);
    let file_opts = FileSearchOptions {
        scope: config.scope,
        columns: config.columns.clone(),
        all_types: config.all_types,
        max_count: config.max_count,
        parallel: threads > 1,
    };

    if threads <= 1 {
        let mut summary = SearchSummary::default();
        if cancel.load(Ordering::Acquire) {
            return Ok(summary);
        }
        let files = discover_files(&config.paths, &config.walk);
        for (path, format) in files {
            if cancel.load(Ordering::Acquire) {
                break;
            }
            summary.files_searched += 1;
            let (matches, warned) =
                run_single_file_cancellable(&path, format, &query, &file_opts, &cancel, sink);
            summary.total_matches += matches;
            if warned {
                summary.warnings += 1;
            }
            if cancel.load(Ordering::Acquire) {
                break;
            }
        }
        return Ok(summary);
    }

    run_parallel_search(config, &query, &file_opts, threads, &cancel, sink)
}
