//! Apache Arrow IPC file and stream search adapter.

use std::fs::File;
use std::io::{Seek, SeekFrom};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_array::RecordBatch;
use arrow_ipc::reader::{FileReader, StreamReader};
use arrow_schema::{ArrowError, SchemaRef};

use crate::error::DripError;
use crate::format::{FileSearchOptions, select_pattern_column_indices_filtered};
use crate::matcher::{Matcher, SearchQuery};
use crate::model::{FileStats, SearchEvent};
use crate::text::{
    search_metadata, search_record_batch_where_filtered,
    search_record_batch_with_options_filtered, search_schema_filtered,
    select_where_column_indices_filtered,
};

enum IpcReader {
    File(FileReader<File>),
    Stream(StreamReader<File>),
}

impl IpcReader {
    fn open(path: &Path, projection: Option<Vec<usize>>) -> Result<Self, DripError> {
        let mut file = File::open(path)?;
        match FileReader::try_new(file.try_clone()?, projection.clone()) {
            Ok(reader) => Ok(Self::File(reader)),
            Err(file_err) => {
                file.seek(SeekFrom::Start(0))?;
                match StreamReader::try_new(file, projection) {
                    Ok(reader) => Ok(Self::Stream(reader)),
                    Err(_) => Err(DripError::Arrow(file_err)),
                }
            }
        }
    }

    fn schema(&self) -> SchemaRef {
        match self {
            Self::File(r) => r.schema(),
            Self::Stream(r) => r.schema(),
        }
    }
}

impl Iterator for IpcReader {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::File(r) => r.next(),
            Self::Stream(r) => r.next(),
        }
    }
}

/// Search an Arrow IPC file or stream (`.arrow`, `.arrows`, `.ipc`, `.feather`).
pub fn search_arrow_ipc(
    path: &Path,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let never_cancel = AtomicBool::new(false);
    let query = SearchQuery::Pattern(matcher.clone());
    search_arrow_ipc_cancellable(path, &query, opts, &never_cancel, sink)
}

pub(crate) fn search_arrow_ipc_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let col_filter = opts.effective_column_filter()?;
    let max_depth = opts.effective_max_field_depth();
    let mut depth_truncated = false;

    let reader = IpcReader::open(path, None)?;
    let schema = reader.schema();

    let mut stats = FileStats::default();

    if let SearchQuery::Pattern(matcher) = query {
        if opts.scope.schema {
            stats.schema_matches = search_schema_filtered(
                path,
                None,
                &schema,
                matcher,
                &col_filter,
                max_depth,
                &mut depth_truncated,
                opts.max_count,
                sink,
            );
        }

        if opts.scope.metadata && col_filter.is_empty() {
            let remaining = opts
                .max_count
                .map(|limit| limit.saturating_sub(stats.schema_matches));
            if remaining != Some(0) && !schema.metadata().is_empty() {
                let mut entries: Vec<(&str, &str)> = schema
                    .metadata()
                    .iter()
                    .map(|(k, v)| (k.as_str(), v.as_str()))
                    .collect();
                entries.sort_unstable_by(|a, b| a.0.cmp(b.0));
                stats.metadata_matches =
                    search_metadata(path, entries.into_iter(), matcher, remaining, sink);
            }
        }
    }

    if !opts.scope.values
        || cancel.load(Ordering::Relaxed)
        || opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
    {
        if depth_truncated && opts.warn_on_depth_truncation() {
            sink(FileSearchOptions::depth_truncation_warning(path));
        }
        return Ok(stats);
    }

    let col_indices = match query {
        SearchQuery::Pattern(_) => select_pattern_column_indices_filtered(
            &schema,
            &col_filter,
            opts.all_types,
            max_depth,
            &mut depth_truncated,
        ),
        SearchQuery::Where(preds) => match select_where_column_indices_filtered(
            &schema,
            preds,
            &col_filter,
            max_depth,
            &mut depth_truncated,
        ) {
            Some(indices) => indices,
            None => {
                if depth_truncated && opts.warn_on_depth_truncation() {
                    sink(FileSearchOptions::depth_truncation_warning(path));
                }
                return Ok(stats);
            }
        },
    };
    stats.columns_scanned = col_indices.len();
    if col_indices.is_empty() {
        if depth_truncated && opts.warn_on_depth_truncation() {
            sink(FileSearchOptions::depth_truncation_warning(path));
        }
        return Ok(stats);
    }

    let projected = IpcReader::open(path, Some(col_indices))?;
    let mut row_offset = 0u64;
    let mut dummy_truncated = false;

    for batch_res in projected {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        let batch = batch_res?;
        let batch_rows = batch.num_rows() as u64;
        let remaining = opts
            .max_count
            .map(|limit| limit.saturating_sub(stats.total_matches()));

        stats.value_matches += match query {
            SearchQuery::Pattern(matcher) => search_record_batch_with_options_filtered(
                path,
                None,
                &batch,
                row_offset,
                matcher,
                &col_filter,
                opts.all_types,
                max_depth,
                &mut dummy_truncated,
                remaining,
                sink,
            ),
            SearchQuery::Where(preds) => search_record_batch_where_filtered(
                path,
                None,
                &batch,
                row_offset,
                preds,
                &col_filter,
                max_depth,
                &mut dummy_truncated,
                remaining,
                sink,
            ),
        };

        row_offset += batch_rows;
        stats.rows_scanned = row_offset;

        if let Some(limit) = opts.max_count
            && stats.total_matches() >= limit
        {
            break;
        }
    }

    if depth_truncated && opts.warn_on_depth_truncation() {
        sink(FileSearchOptions::depth_truncation_warning(path));
    }

    Ok(stats)
}
