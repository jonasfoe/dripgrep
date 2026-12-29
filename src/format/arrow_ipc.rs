//! Apache Arrow IPC file and stream search adapter.

use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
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
    BatchSearchPlan, BatchWherePlan, search_metadata, search_record_batch_where_with_plan,
    search_record_batch_with_plan, search_schema_filtered,
    select_where_column_indices_filtered,
};

#[derive(Clone, Copy)]
enum IpcKind {
    File,
    Stream,
}

enum IpcReader<R: Read + Seek> {
    File(FileReader<R>),
    Stream(StreamReader<R>),
}

impl<R: Read + Seek> IpcReader<R> {
    fn probe(mut reader: &mut R) -> Result<(IpcKind, SchemaRef), DripError> {
        reader.seek(SeekFrom::Start(0))?;
        match FileReader::try_new(&mut reader, None) {
            Ok(fr) => Ok((IpcKind::File, fr.schema())),
            Err(file_err) => {
                reader.seek(SeekFrom::Start(0))?;
                match StreamReader::try_new(&mut reader, None) {
                    Ok(sr) => Ok((IpcKind::Stream, sr.schema())),
                    Err(_) => Err(DripError::Arrow(file_err)),
                }
            }
        }
    }

    fn open_projected(
        reader: &mut R,
        kind: IpcKind,
        projection: Vec<usize>,
    ) -> Result<IpcReader<&mut R>, DripError> {
        reader.seek(SeekFrom::Start(0))?;
        match kind {
            IpcKind::File => Ok(IpcReader::File(FileReader::try_new(
                reader,
                Some(projection),
            )?)),
            IpcKind::Stream => Ok(IpcReader::Stream(StreamReader::try_new(
                reader,
                Some(projection),
            )?)),
        }
    }
}

impl<R: Read + Seek> Iterator for IpcReader<R> {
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
    let file = File::open(path)?;
    search_arrow_ipc_reader(path, file, query, opts, cancel, sink)
}

/// Search an Arrow IPC file or stream from any `Read + Seek` source using `path` for coordinates.
pub(crate) fn search_arrow_ipc_reader<R: Read + Seek>(
    path: &Path,
    mut reader: R,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let col_filter = opts.effective_column_filter()?;
    if !opts.effective_table_filter()?.allows_unnamed() {
        return Ok(FileStats::default());
    }
    let max_depth = opts.effective_max_field_depth();
    let mut depth_truncated = false;

    let (ipc_kind, schema) = IpcReader::probe(&mut reader)?;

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

    let scan = opts.arrow_scan_options();

    let col_indices = match query {
        SearchQuery::Pattern(_) => select_pattern_column_indices_filtered(
            &schema,
            &col_filter,
            scan,
            &mut depth_truncated,
        ),
        SearchQuery::Where(preds) => match select_where_column_indices_filtered(
            &schema,
            preds,
            &col_filter,
            scan,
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

    let projected = IpcReader::open_projected(&mut reader, ipc_kind, col_indices)?;
    let mut row_offset = 0u64;
    let mut dummy_truncated = false;
    let mut search_plan: Option<BatchSearchPlan> = None;
    let mut where_plan: Option<BatchWherePlan> = None;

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
            SearchQuery::Pattern(matcher) => {
                let plan = search_plan.get_or_insert_with(|| {
                    BatchSearchPlan::build(
                        batch.schema().as_ref(),
                        &col_filter,
                        scan,
                        &mut dummy_truncated,
                    )
                });
                search_record_batch_with_plan(
                    path,
                    None,
                    &batch,
                    row_offset,
                    matcher,
                    plan,
                    remaining,
                    sink,
                )
            }
            SearchQuery::Where(preds) => {
                let plan = where_plan.get_or_insert_with(|| {
                    BatchWherePlan::build(
                        batch.schema().as_ref(),
                        preds,
                        &col_filter,
                        scan,
                        &mut dummy_truncated,
                    )
                });
                search_record_batch_where_with_plan(
                    path,
                    None,
                    &batch,
                    row_offset,
                    preds,
                    plan,
                    remaining,
                    sink,
                )
            }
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

/// Preview the first rows of an Arrow IPC file or stream.
pub(crate) fn head_arrow_ipc_cancellable(
    path: &Path,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    if !opts.table_filter.allows_unnamed() || cancel.load(Ordering::Relaxed) {
        return Ok(Vec::new());
    }
    let file = File::open(path)?;
    head_arrow_ipc_reader(file, opts, cancel)
}

/// Preview the first rows of an Arrow IPC `Read + Seek` source.
pub(crate) fn head_arrow_ipc_reader<R: Read + Seek>(
    mut reader: R,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    if !opts.table_filter.allows_unnamed() || cancel.load(Ordering::Relaxed) {
        return Ok(Vec::new());
    }

    let (ipc_kind, schema) = IpcReader::probe(&mut reader)?;
    let names: Vec<&str> = schema.fields().iter().map(|f| f.name().as_str()).collect();
    let nested_flags: Vec<bool> = schema
        .fields()
        .iter()
        .map(|f| crate::text::is_nested_container(f.data_type()))
        .collect();
    let (selected, columns_truncated) = crate::head::select_head_columns(
        &names,
        Some(&nested_flags),
        &opts.col_filter,
        opts.max_columns,
    );
    if selected.is_empty() && columns_truncated.is_none() {
        return Ok(Vec::new());
    }

    let columns: Vec<String> = selected.iter().map(|&i| names[i].to_owned()).collect();
    if selected.is_empty() {
        return Ok(vec![crate::head::HeadTable {
            name: None,
            object_type: None,
            total_rows: None,
            columns,
            columns_truncated,
            rows: Vec::new(),
            has_more_rows: false,
        }]);
    }

    let projected = IpcReader::open_projected(&mut reader, ipc_kind, selected)?;
    let (rows, has_more_rows) =
        crate::head::record_batches_to_head_rows(projected, opts.rows, opts.binary_as_utf8)?;

    Ok(vec![crate::head::HeadTable {
        name: None,
        object_type: None,
        total_rows: None,
        columns,
        columns_truncated,
        rows,
        has_more_rows,
    }])
}
