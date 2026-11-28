//! Apache Parquet file search adapter with column projection, shared
//! metadata parsing, and cancellable row-group scanning.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};

use crate::error::DripError;
use crate::format::{FileSearchOptions, select_text_column_indices};
use crate::matcher::Matcher;
use crate::model::{FileStats, SearchEvent};
use crate::text::{search_metadata, search_record_batch, search_schema};

#[derive(Default)]
pub(crate) struct RowGroupResult {
    pub events: Vec<SearchEvent>,
    pub rows_scanned: u64,
}

pub(crate) enum ParquetPlan {
    Completed {
        events: Vec<SearchEvent>,
        stats: FileStats,
    },
    FanOut {
        metadata: ArrowReaderMetadata,
        text_indices: Arc<[usize]>,
        header_events: Vec<SearchEvent>,
        schema_matches: u64,
        metadata_matches: u64,
        columns_scanned: usize,
        row_groups: Vec<(usize, u64)>,
    },
}

fn search_parquet_headers(
    path: &Path,
    reader_meta: &ArrowReaderMetadata,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    sink: &mut dyn FnMut(SearchEvent),
) {
    if opts.scope.schema {
        stats.schema_matches = search_schema(
            path,
            reader_meta.schema(),
            matcher,
            &opts.columns,
            opts.max_count,
            sink,
        );
    }

    if opts.scope.metadata && opts.columns.is_empty() {
        let remaining = opts
            .max_count
            .map(|limit| limit.saturating_sub(stats.schema_matches));
        if remaining != Some(0) {
            let mut entries: Vec<(&str, &str)> = reader_meta
                .schema()
                .metadata()
                .iter()
                .map(|(k, v)| (k.as_str(), v.as_str()))
                .collect();
            if let Some(kv_list) = reader_meta.metadata().file_metadata().key_value_metadata() {
                for kv in kv_list {
                    if kv.key == "ARROW:schema" {
                        continue;
                    }
                    let val = kv.value.as_deref().unwrap_or("");
                    if !entries.iter().any(|(ek, ev)| *ek == kv.key && *ev == val) {
                        entries.push((kv.key.as_str(), val));
                    }
                }
            }
            entries.sort_unstable();
            stats.metadata_matches =
                search_metadata(path, entries.into_iter(), matcher, remaining, sink);
        }
    }
}

/// Search a Parquet file's schema and/or projected text columns sequentially.
pub fn search_parquet(
    path: &Path,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let never_cancel = AtomicBool::new(false);
    search_parquet_cancellable(path, matcher, opts, &never_cancel, sink)
}

pub(crate) fn search_parquet_cancellable(
    path: &Path,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let file = File::open(path)?;
    let reader_meta = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())?;
    let arrow_schema = reader_meta.schema();

    let mut stats = FileStats::default();
    search_parquet_headers(path, &reader_meta, matcher, opts, &mut stats, sink);

    if !opts.scope.values
        || cancel.load(Ordering::Relaxed)
        || opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
    {
        return Ok(stats);
    }

    let text_indices = select_text_column_indices(arrow_schema, &opts.columns);
    stats.columns_scanned = text_indices.len();
    if text_indices.is_empty() {
        return Ok(stats);
    }

    scan_parquet_sequential(
        path,
        file,
        reader_meta,
        &text_indices,
        matcher,
        opts,
        stats,
        cancel,
        sink,
    )
}

/// Parse Parquet metadata once and either complete inline or prepare row-group fan-out.
pub(crate) fn prepare_parquet(
    path: &Path,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
) -> Result<ParquetPlan, DripError> {
    let file = File::open(path)?;
    let reader_meta = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())?;
    let arrow_schema = reader_meta.schema();

    let mut stats = FileStats::default();
    let mut header_events = Vec::new();
    search_parquet_headers(
        path,
        &reader_meta,
        matcher,
        opts,
        &mut stats,
        &mut |ev| header_events.push(ev),
    );

    if !opts.scope.values
        || cancel.load(Ordering::Relaxed)
        || opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
    {
        return Ok(ParquetPlan::Completed {
            events: header_events,
            stats,
        });
    }

    let text_indices = select_text_column_indices(arrow_schema, &opts.columns);
    stats.columns_scanned = text_indices.len();
    if text_indices.is_empty() {
        return Ok(ParquetPlan::Completed {
            events: header_events,
            stats,
        });
    }

    let num_row_groups = reader_meta.metadata().num_row_groups();
    if !opts.parallel || num_row_groups <= 1 {
        let mut events = header_events;
        let stats = scan_parquet_sequential(
            path,
            file,
            reader_meta,
            &text_indices,
            matcher,
            opts,
            stats,
            cancel,
            &mut |ev| events.push(ev),
        )?;
        return Ok(ParquetPlan::Completed { events, stats });
    }

    let mut row_offset = 0u64;
    let row_groups = reader_meta
        .metadata()
        .row_groups()
        .iter()
        .enumerate()
        .map(|(idx, rg)| {
            let start = row_offset;
            row_offset += rg.num_rows() as u64;
            (idx, start)
        })
        .collect();

    Ok(ParquetPlan::FanOut {
        metadata: reader_meta,
        text_indices: Arc::from(text_indices),
        header_events,
        schema_matches: stats.schema_matches,
        metadata_matches: stats.metadata_matches,
        columns_scanned: stats.columns_scanned,
        row_groups,
    })
}

/// Scan a single row group using pre-parsed [`ArrowReaderMetadata`].
#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_parquet_row_group(
    path: &Path,
    metadata: &ArrowReaderMetadata,
    text_indices: &[usize],
    rg_idx: usize,
    rg_row_offset: u64,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    matched: &AtomicU64,
    cancel: &AtomicBool,
) -> Result<RowGroupResult, DripError> {
    if cancel.load(Ordering::Relaxed)
        || opts
            .max_count
            .is_some_and(|limit| matched.load(Ordering::Relaxed) >= limit)
    {
        return Ok(RowGroupResult::default());
    }

    let rg_file = File::open(path)?;
    let rg_builder = ParquetRecordBatchReaderBuilder::new_with_metadata(rg_file, metadata.clone());
    let mask = ProjectionMask::roots(rg_builder.parquet_schema(), text_indices.iter().copied());
    let reader = rg_builder
        .with_projection(mask)
        .with_row_groups(vec![rg_idx])
        .build()?;

    let mut rg_res = RowGroupResult::default();
    let mut local_row_offset = rg_row_offset;

    for batch_res in reader {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        let current = matched.load(Ordering::Relaxed);
        if let Some(limit) = opts.max_count
            && current >= limit
        {
            break;
        }

        let batch = batch_res?;
        let batch_rows = batch.num_rows() as u64;
        let remaining = opts.max_count.map(|limit| limit.saturating_sub(current));

        let batch_matches = search_record_batch(
            path,
            &batch,
            local_row_offset,
            matcher,
            &opts.columns,
            remaining,
            &mut |ev| rg_res.events.push(ev),
        );

        matched.fetch_add(batch_matches, Ordering::Relaxed);
        local_row_offset += batch_rows;
        rg_res.rows_scanned += batch_rows;
    }

    Ok(rg_res)
}

#[allow(clippy::too_many_arguments)]
fn scan_parquet_sequential(
    path: &Path,
    file: File,
    reader_meta: ArrowReaderMetadata,
    text_indices: &[usize],
    matcher: &Matcher,
    opts: &FileSearchOptions,
    mut stats: FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, reader_meta);
    let mask = ProjectionMask::roots(builder.parquet_schema(), text_indices.iter().copied());
    let reader = builder.with_projection(mask).build()?;

    let mut row_offset = 0u64;
    for batch_res in reader {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        let batch = batch_res?;
        let batch_rows = batch.num_rows() as u64;
        let remaining = opts
            .max_count
            .map(|limit| limit.saturating_sub(stats.total_matches()));

        stats.value_matches += search_record_batch(
            path,
            &batch,
            row_offset,
            matcher,
            &opts.columns,
            remaining,
            sink,
        );

        row_offset += batch_rows;
        stats.rows_scanned = row_offset;

        if let Some(limit) = opts.max_count
            && stats.total_matches() >= limit
        {
            break;
        }
    }

    Ok(stats)
}
