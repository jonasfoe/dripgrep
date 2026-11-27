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

use std::path::PathBuf;

use crate::error::DripError;
use crate::format::{FileSearchOptions, SearchScope, search_file};
use crate::matcher::{Matcher, MatcherOptions};
use crate::model::{SearchEvent, SearchSummary};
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
    let file_opts = FileSearchOptions {
        scope: config.scope,
        columns: config.columns.clone(),
        max_count: config.max_count,
    };

    let mut summary = SearchSummary::default();

    for (path, format) in files {
        summary.files_searched += 1;
        sink(SearchEvent::Begin {
            path: path.clone(),
            format,
        });

        match search_file(&path, format, &matcher, &file_opts, sink) {
            Ok(stats) => {
                summary.total_matches += stats.schema_matches + stats.value_matches;
                sink(SearchEvent::End { path, stats });
            }
            Err(err) => {
                summary.warnings += 1;
                sink(SearchEvent::Warning {
                    path,
                    message: err.to_string(),
                });
            }
        }
    }

    Ok(summary)
}
