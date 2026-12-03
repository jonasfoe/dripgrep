//! Vortex columnar file search adapter with footer schema/metadata fast paths,
//! column projection, nested Arrow scanning, and zero-copy archive slice reads.

use std::collections::HashSet;
use std::fs::File;
use std::future::Future;
use std::io;
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_schema::Schema;
use vortex::VortexSessionDefault;
use vortex::array::buffer::BufferHandle;
use vortex::arrow::ArrowSessionExt;
use vortex::buffer::{Alignment, ByteBuffer};
use vortex::dtype::{FieldName, FieldNames};
use vortex::error::{VortexError, VortexResult};
use vortex::expr::{root, select};
use vortex::file::{OpenOptionsSessionExt, VortexFile};
use vortex::io::runtime::current::CurrentThreadRuntime;
use vortex::io::runtime::{BlockingRuntime, Handle};
use vortex::io::session::RuntimeSessionExt;
use vortex::io::std_file::read_exact_at;
use vortex::io::{CoalesceConfig, VortexReadAt};
use vortex::session::VortexSession;

use crate::error::DripError;
use crate::format::container::FileSlice;
use crate::format::{FileSearchOptions, select_pattern_column_indices_filtered};
use crate::matcher::{Matcher, SearchQuery};
use crate::model::{FileStats, SearchEvent};
use crate::text::{
    search_metadata, search_record_batch_where_filtered,
    search_record_batch_with_options_filtered, search_schema_filtered,
    select_where_column_indices_filtered,
};

fn map_vortex_err(err: VortexError) -> DripError {
    DripError::Vortex(err.to_string())
}

struct FileSliceReadAt {
    uri: Arc<str>,
    file: Arc<File>,
    offset: u64,
    len: u64,
    handle: Handle,
}

impl FileSliceReadAt {
    fn from_slice(event_path: &Path, slice: FileSlice, handle: Handle) -> Self {
        let (file, range) = slice.into_parts();
        Self {
            uri: event_path.to_string_lossy().into_owned().into(),
            file: Arc::new(file),
            offset: range.offset,
            len: range.len,
            handle,
        }
    }
}

impl VortexReadAt for FileSliceReadAt {
    fn uri(&self) -> Option<&Arc<str>> {
        Some(&self.uri)
    }

    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        Some(CoalesceConfig::file())
    }

    fn concurrency(&self) -> usize {
        16
    }

    fn size(&self) -> Pin<Box<dyn Future<Output = VortexResult<u64>> + Send + 'static>> {
        let len = self.len;
        Box::pin(async move { Ok(len) })
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> Pin<Box<dyn Future<Output = VortexResult<BufferHandle>> + Send + 'static>> {
        let req_len = u64::try_from(length);
        let end = req_len.ok().and_then(|l| offset.checked_add(l));
        let len = self.len;
        let abs_offset = self.offset.checked_add(offset);
        let file = Arc::clone(&self.file);
        let handle = self.handle.clone();

        Box::pin(async move {
            let Some(end) = end else {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "vortex slice read length overflows u64",
                )
                .into());
            };
            if end > len {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("vortex slice read [{offset}..{end}) exceeds slice length {len}"),
                )
                .into());
            }
            let Some(abs_offset) = abs_offset else {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "vortex slice offset overflows u64",
                )
                .into());
            };
            handle
                .spawn_blocking(move || {
                    let mut raw = vec![0u8; length];
                    read_exact_at(&file, &mut raw, abs_offset)?;
                    Ok(BufferHandle::new_host(ByteBuffer::copy_from_aligned(
                        &raw, alignment,
                    )))
                })
                .await
        })
    }
}

/// Search a Vortex file (`.vortex`).
pub fn search_vortex(
    path: &Path,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let never_cancel = AtomicBool::new(false);
    let query = SearchQuery::Pattern(matcher.clone());
    search_vortex_cancellable(path, &query, opts, &never_cancel, sink)
}

pub(crate) fn search_vortex_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    search_vortex_path_as(path, path, query, opts, cancel, sink)
}

pub(crate) fn search_vortex_path_as(
    event_path: &Path,
    fs_path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let include_metadata = should_include_metadata(query, opts)?;
    let vortex_file = runtime
        .block_on(
            session
                .open_options()
                .with_include_metadata(include_metadata)
                .open_path(fs_path),
        )
        .map_err(map_vortex_err)?;

    search_vortex_file(
        event_path,
        &vortex_file,
        &session,
        &runtime,
        query,
        opts,
        cancel,
        sink,
    )
}

pub(crate) fn search_vortex_buffer(
    event_path: &Path,
    bytes: Vec<u8>,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let include_metadata = should_include_metadata(query, opts)?;
    let vortex_file = session
        .open_options()
        .with_include_metadata(include_metadata)
        .open_buffer(ByteBuffer::from(bytes))
        .map_err(map_vortex_err)?;

    search_vortex_file(
        event_path,
        &vortex_file,
        &session,
        &runtime,
        query,
        opts,
        cancel,
        sink,
    )
}

pub(crate) fn search_vortex_slice(
    event_path: &Path,
    slice: FileSlice,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let runtime = CurrentThreadRuntime::new();
    let session = VortexSession::default().with_handle(runtime.handle());
    let include_metadata = should_include_metadata(query, opts)?;
    let source = Arc::new(FileSliceReadAt::from_slice(
        event_path,
        slice,
        runtime.handle(),
    ));
    let vortex_file = runtime
        .block_on(
            session
                .open_options()
                .with_include_metadata(include_metadata)
                .open(source),
        )
        .map_err(map_vortex_err)?;

    search_vortex_file(
        event_path,
        &vortex_file,
        &session,
        &runtime,
        query,
        opts,
        cancel,
        sink,
    )
}

fn should_include_metadata(query: &SearchQuery, opts: &FileSearchOptions) -> Result<bool, DripError> {
    let col_filter = opts.effective_column_filter()?;
    Ok(matches!(query, SearchQuery::Pattern(_)) && opts.scope.metadata && col_filter.is_empty())
}

fn can_project_by_name(schema: &Schema, col_indices: &[usize]) -> bool {
    if col_indices.len() >= schema.fields().len() {
        return false;
    }
    let mut all_names = HashSet::with_capacity(schema.fields().len());
    for field in schema.fields() {
        if !all_names.insert(field.name().as_str()) {
            return false;
        }
    }
    true
}

#[allow(clippy::too_many_arguments)]
fn search_vortex_file(
    path: &Path,
    vortex_file: &VortexFile,
    session: &VortexSession,
    runtime: &CurrentThreadRuntime,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let col_filter = opts.effective_column_filter()?;
    let max_depth = opts.effective_max_field_depth();
    let mut depth_truncated = false;

    let schema = session
        .arrow()
        .to_arrow_schema(vortex_file.dtype())
        .map_err(map_vortex_err)?;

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
            if remaining != Some(0) {
                let mut entries: Vec<(&str, &str)> = Vec::new();
                for (k, bytes) in vortex_file.metadata_segments() {
                    if let Ok(v) = std::str::from_utf8(bytes.as_slice()) {
                        entries.push((k, v));
                    }
                }
                for (k, v) in schema.metadata() {
                    entries.push((k.as_str(), v.as_str()));
                }
                if !entries.is_empty() {
                    entries.sort_unstable();
                    entries.dedup();
                    stats.metadata_matches =
                        search_metadata(path, entries.into_iter(), matcher, remaining, sink);
                }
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

    let (target_schema, projection) = if can_project_by_name(&schema, &col_indices) {
        let field_names: FieldNames = col_indices
            .iter()
            .map(|&idx| FieldName::from(schema.field(idx).name().as_str()))
            .collect();
        let proj = select(field_names, root())
            .bind(vortex_file.dtype())
            .and_then(|bound| bound.optimize_recursive())
            .map_err(map_vortex_err)?;
        (Arc::new(schema.project(&col_indices)?), Some(proj))
    } else {
        (Arc::new(schema), None)
    };

    let mut scan = vortex_file.scan().map_err(map_vortex_err)?;
    if let Some(proj) = projection {
        scan = scan.with_projection(proj);
    }
    let reader = scan
        .into_record_batch_reader(target_schema, runtime)
        .map_err(map_vortex_err)?;

    let mut row_offset = 0u64;
    let mut dummy_truncated = false;

    for batch_res in reader {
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
