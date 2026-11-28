//! Format dispatch and shared column-selection helpers.

pub mod arrow_ipc;
pub mod parquet;

use std::path::Path;
use std::sync::atomic::AtomicBool;

use arrow_schema::Schema;

use crate::error::DripError;
use crate::matcher::Matcher;
use crate::model::{FileStats, Format, SearchEvent};
use crate::text::{column_allowed, is_text_type};

/// Which parts of each file to search.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SearchScope {
    pub schema: bool,
    pub values: bool,
}

impl Default for SearchScope {
    fn default() -> Self {
        Self {
            schema: true,
            values: true,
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
    search_file_cancellable(path, format, matcher, opts, &never_cancel, sink)
}

pub(crate) fn search_file_cancellable(
    path: &Path,
    format: Format,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    match format {
        Format::Parquet => parquet::search_parquet_cancellable(path, matcher, opts, cancel, sink),
        Format::ArrowIpc => {
            arrow_ipc::search_arrow_ipc_cancellable(path, matcher, opts, cancel, sink)
        }
    }
}

/// Select top-level Arrow column indices matching `is_text_type` and `column_filter`.
pub fn select_text_column_indices(schema: &Schema, column_filter: &[String]) -> Vec<usize> {
    schema
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, field)| {
            is_text_type(field.data_type()) && column_allowed(field.name(), column_filter)
        })
        .map(|(idx, _)| idx)
        .collect()
}
