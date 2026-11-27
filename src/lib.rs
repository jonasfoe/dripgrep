//! Core library for `dripgrep` (`dg`), a ripgrep-inspired search tool for
//! structured columnar data.

pub mod cli;
pub mod error;
pub mod format;
pub mod matcher;
pub mod model;
pub mod output;
pub mod text;
pub mod walk;

use std::path::{Path, PathBuf};
use std::sync::mpsc;

use rayon::prelude::*;

use crate::error::DripError;
use crate::format::{FileSearchOptions, SearchScope, search_file};
use crate::matcher::{Matcher, MatcherOptions};
use crate::model::{Format, SearchEvent, SearchSummary};
use crate::walk::{WalkOptions, discover_files};

/// High-level configuration for running a search across files and directories.
#[derive(Debug, Clone)]
pub struct SearchConfig {
    /// Regex or literal pattern string.
    pub pattern: String,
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
            paths,
            matcher: MatcherOptions::default(),
            walk: WalkOptions::default(),
            scope: SearchScope::default(),
            columns: Vec::new(),
            max_count: None,
            threads: 0,
        }
    }
}

struct FileOutcome {
    events: Vec<SearchEvent>,
    matches: u64,
    warned: bool,
}

fn run_single_file(
    path: &Path,
    format: Format,
    matcher: &Matcher,
    file_opts: &FileSearchOptions,
    sink: &mut dyn FnMut(SearchEvent),
) -> (u64, bool) {
    sink(SearchEvent::Begin {
        path: path.to_path_buf(),
        format,
    });

    match search_file(path, format, matcher, file_opts, sink) {
        Ok(stats) => {
            let matches = stats.schema_matches + stats.value_matches;
            sink(SearchEvent::End {
                path: path.to_path_buf(),
                stats,
            });
            (matches, false)
        }
        Err(err) => {
            sink(SearchEvent::Warning {
                path: path.to_path_buf(),
                message: err.to_string(),
            });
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
    let matcher = Matcher::new(&config.pattern, config.matcher)?;
    let files = discover_files(&config.paths, &config.walk);
    let parallel = config.threads != 1 && !files.is_empty();
    let file_opts = FileSearchOptions {
        scope: config.scope,
        columns: config.columns.clone(),
        max_count: config.max_count,
        parallel,
    };

    let mut summary = SearchSummary::default();

    if !parallel {
        for (path, format) in files {
            summary.files_searched += 1;
            let (matches, warned) = run_single_file(&path, format, &matcher, &file_opts, sink);
            summary.total_matches += matches;
            if warned {
                summary.warnings += 1;
            }
        }
        return Ok(summary);
    }

    let pool = rayon::ThreadPoolBuilder::new()
        .num_threads(config.threads)
        .build()
        .map_err(|err| DripError::Io(std::io::Error::other(err)))?;

    std::thread::scope(|scope| {
        let (tx, rx) = mpsc::channel::<FileOutcome>();
        let files_ref = &files;
        let matcher_ref = &matcher;
        let file_opts_ref = &file_opts;

        scope.spawn(move || {
            pool.install(|| {
                files_ref
                    .par_iter()
                    .for_each_with(tx, |tx, (path, format)| {
                        let mut events = Vec::new();
                        let (matches, warned) = run_single_file(
                            path,
                            *format,
                            matcher_ref,
                            file_opts_ref,
                            &mut |ev| events.push(ev),
                        );
                        let _ = tx.send(FileOutcome {
                            events,
                            matches,
                            warned,
                        });
                    });
            });
        });

        for outcome in rx {
            summary.files_searched += 1;
            summary.total_matches += outcome.matches;
            if outcome.warned {
                summary.warnings += 1;
            }
            for event in outcome.events {
                sink(event);
            }
        }
    });

    Ok(summary)
}
