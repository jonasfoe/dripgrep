//! Apache Parquet file search adapter with column projection.

use std::fs::File;
use std::path::Path;

use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

use crate::error::DripError;
use crate::format::{FileSearchOptions, select_text_column_indices};
use crate::matcher::Matcher;
use crate::model::{FileStats, SearchEvent};
use crate::text::{search_record_batch, search_schema};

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

    let mask = ProjectionMask::roots(builder.parquet_schema(), text_indices);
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
