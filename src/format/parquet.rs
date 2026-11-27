//! Apache Parquet file search adapter with column projection and parallel
//! row-group scanning.

use std::fs::File;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use rayon::prelude::*;

use crate::error::DripError;
use crate::format::{FileSearchOptions, select_text_column_indices};
use crate::matcher::Matcher;
use crate::model::{FileStats, SearchEvent};
use crate::text::{search_record_batch, search_schema};

#[derive(Default)]
struct RowGroupResult {
    events: Vec<SearchEvent>,
    rows_scanned: u64,
}

/// Search a Parquet file's schema and/or projected text columns.
pub fn search_parquet(
    path: &Path,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let file = File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let arrow_schema = builder.schema().clone();
    let metadata = builder.metadata().clone();

    let mut stats = FileStats::default();

    if opts.scope.schema {
        stats.schema_matches = search_schema(
            path,
            &arrow_schema,
            matcher,
            &opts.columns,
            opts.max_count,
            sink,
        );
    }

    if !opts.scope.values {
        return Ok(stats);
    }

    if let Some(limit) = opts.max_count
        && stats.schema_matches >= limit
    {
        return Ok(stats);
    }

    let text_indices = select_text_column_indices(&arrow_schema, &opts.columns);
    stats.columns_scanned = text_indices.len();
    if text_indices.is_empty() {
        return Ok(stats);
    }

    let num_row_groups = metadata.num_row_groups();
    if !opts.parallel || num_row_groups <= 1 {
        return search_parquet_sequential(path, builder, &text_indices, matcher, opts, stats, sink);
    }

    search_parquet_parallel(path, &metadata, &text_indices, matcher, opts, stats, sink)
}

fn search_parquet_sequential(
    path: &Path,
    builder: ParquetRecordBatchReaderBuilder<File>,
    text_indices: &[usize],
    matcher: &Matcher,
    opts: &FileSearchOptions,
    mut stats: FileStats,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let mask = ProjectionMask::roots(builder.parquet_schema(), text_indices.iter().copied());
    let reader = builder.with_projection(mask).build()?;

    let mut row_offset = 0u64;
    for batch_res in reader {
        let batch = batch_res?;
        let batch_rows = batch.num_rows() as u64;
        let remaining = opts
            .max_count
            .map(|limit| limit.saturating_sub(stats.schema_matches + stats.value_matches));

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
            && stats.schema_matches + stats.value_matches >= limit
        {
            break;
        }
    }

    Ok(stats)
}

fn search_parquet_parallel(
    path: &Path,
    metadata: &parquet::file::metadata::ParquetMetaData,
    text_indices: &[usize],
    matcher: &Matcher,
    opts: &FileSearchOptions,
    mut stats: FileStats,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let mut row_offset = 0u64;
    let plans: Vec<(usize, u64)> = metadata
        .row_groups()
        .iter()
        .enumerate()
        .map(|(idx, rg)| {
            let start = row_offset;
            row_offset += rg.num_rows() as u64;
            (idx, start)
        })
        .collect();

    let matched = AtomicU64::new(stats.schema_matches);

    let results: Result<Vec<RowGroupResult>, DripError> = plans
        .par_iter()
        .map(|&(rg_idx, rg_row_offset)| {
            if let Some(limit) = opts.max_count
                && matched.load(Ordering::Relaxed) >= limit
            {
                return Ok(RowGroupResult::default());
            }

            let rg_file = File::open(path)?;
            let rg_builder = ParquetRecordBatchReaderBuilder::try_new(rg_file)?;
            let mask =
                ProjectionMask::roots(rg_builder.parquet_schema(), text_indices.iter().copied());
            let reader = rg_builder
                .with_projection(mask)
                .with_row_groups(vec![rg_idx])
                .build()?;

            let mut rg_res = RowGroupResult::default();
            let mut local_row_offset = rg_row_offset;

            for batch_res in reader {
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
        })
        .collect();

    for rg_res in results? {
        stats.rows_scanned += rg_res.rows_scanned;
        for event in rg_res.events {
            if let Some(limit) = opts.max_count
                && stats.schema_matches + stats.value_matches >= limit
            {
                break;
            }
            stats.value_matches += 1;
            sink(event);
        }
    }

    Ok(stats)
}
