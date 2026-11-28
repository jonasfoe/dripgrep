//! Format dispatch and shared column-selection helpers.

pub mod arrow_ipc;
pub mod parquet;

use std::path::Path;
use std::sync::atomic::AtomicBool;

use arrow_schema::Schema;

use crate::error::DripError;
use crate::matcher::{Matcher, SearchQuery};
use crate::model::{FileStats, Format, SearchEvent};
use crate::text::{column_allowed, contains_text_type};

/// Which parts of each file to search.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchScope {
    pub schema: bool,
    pub values: bool,
    pub metadata: bool,
}

impl SearchScope {
    /// Search only schema column/field names.
    pub fn schema_only() -> Self {
        Self {
            schema: true,
            values: false,
            metadata: false,
        }
    }

    /// Search only text cell values.
    pub fn values_only() -> Self {
        Self {
            schema: false,
            values: true,
            metadata: false,
        }
    }

    /// Search only file/container metadata entries.
    pub fn metadata_only() -> Self {
        Self {
            schema: false,
            values: false,
            metadata: true,
        }
    }
}

impl Default for SearchScope {
    fn default() -> Self {
        Self {
            schema: true,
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
    pub max_count: Option<u64>,
    pub parallel: bool,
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

pub(crate) fn search_file_cancellable(
    path: &Path,
    format: Format,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    match format {
        Format::Parquet => parquet::search_parquet_cancellable(path, query, opts, cancel, sink),
        Format::ArrowIpc => {
            arrow_ipc::search_arrow_ipc_cancellable(path, query, opts, cancel, sink)
        }
    }
}

/// Select top-level Arrow column indices containing UTF-8 text (directly or nested)
/// and allowed by `column_filter`.
pub fn select_text_column_indices(schema: &Schema, column_filter: &[String]) -> Vec<usize> {
    schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            contains_text_type(field.data_type()) && column_allowed(field.name(), column_filter)
        })
        .map(|(idx, _)| idx)
        .collect()
}
