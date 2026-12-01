//! Apache Parquet file search adapter with column projection, shared
//! metadata parsing, and cancellable row-group scanning.

use std::fs::File;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrow_schema::{DataType, Schema};
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::schema::types::{SchemaDescriptor, Type as ParquetType};

use crate::error::DripError;
use crate::format::FileSearchOptions;
use crate::matcher::{ColumnFilter, Matcher, SearchQuery};
use crate::model::{FileStats, SearchEvent};
use crate::text::{
    NestedPlan, WherePlan, search_metadata, search_record_batch_where_filtered,
    search_record_batch_with_options_filtered, search_schema_filtered,
};

#[derive(Default)]
pub(crate) struct RowGroupResult {
    pub events: Vec<SearchEvent>,
    pub rows_scanned: u64,
}

pub(crate) enum ParquetPlan {
    Completed {
        events: Vec<SearchEvent>,
        depth_warning: Option<SearchEvent>,
        stats: FileStats,
    },
    FanOut {
        metadata: ArrowReaderMetadata,
        projection: ProjectionMask,
        header_events: Vec<SearchEvent>,
        depth_warning: Option<SearchEvent>,
        schema_matches: u64,
        metadata_matches: u64,
        columns_scanned: usize,
        row_groups: Vec<(usize, u64)>,
    },
}

fn count_pq_leaves(ty: &ParquetType) -> usize {
    match ty {
        ParquetType::PrimitiveType { .. } => 1,
        ParquetType::GroupType { fields, .. } => fields.iter().map(|f| count_pq_leaves(f)).sum(),
    }
}

fn collect_leaves_for_pattern(
    arrow_dt: &DataType,
    pq_ty: &ParquetType,
    leaf_offset: usize,
    plan: &NestedPlan,
    out_leaves: &mut Vec<usize>,
) {
    match (arrow_dt, pq_ty, plan) {
        (_, ParquetType::PrimitiveType { .. }, _) => {
            out_leaves.push(leaf_offset);
        }
        (
            DataType::Struct(a_fields),
            ParquetType::GroupType {
                fields: pq_fields, ..
            },
            NestedPlan::Struct(children),
        ) if a_fields.len() == pq_fields.len()
            && a_fields
                .iter()
                .zip(pq_fields.iter())
                .all(|(af, pf)| af.name() == pf.name()) =>
        {
            let mut offset = leaf_offset;
            for (idx, (af, pf)) in a_fields.iter().zip(pq_fields.iter()).enumerate() {
                let leaves = count_pq_leaves(pf);
                if let Some((_, child_plan)) = children.iter().find(|(ci, _)| *ci == idx) {
                    collect_leaves_for_pattern(
                        af.data_type(),
                        pf,
                        offset,
                        child_plan,
                        out_leaves,
                    );
                }
                offset += leaves;
            }
        }
        _ => {
            let leaves = count_pq_leaves(pq_ty);
            out_leaves.extend(leaf_offset..leaf_offset + leaves);
        }
    }
}

fn collect_leaves_for_where(
    arrow_dt: &DataType,
    pq_ty: &ParquetType,
    leaf_offset: usize,
    plans: &[&WherePlan],
    out_leaves: &mut Vec<usize>,
) {
    if plans.is_empty() {
        return;
    }
    match (arrow_dt, pq_ty) {
        (_, ParquetType::PrimitiveType { .. }) => {
            out_leaves.push(leaf_offset);
        }
        (
            DataType::Struct(a_fields),
            ParquetType::GroupType {
                fields: pq_fields, ..
            },
        ) if a_fields.len() == pq_fields.len()
            && a_fields
                .iter()
                .zip(pq_fields.iter())
                .all(|(af, pf)| af.name() == pf.name())
            && plans.iter().all(|p| matches!(p, WherePlan::Struct(_))) =>
        {
            let mut offset = leaf_offset;
            for (idx, (af, pf)) in a_fields.iter().zip(pq_fields.iter()).enumerate() {
                let leaves = count_pq_leaves(pf);
                let mut child_plans = Vec::new();
                for p in plans {
                    if let WherePlan::Struct(children) = p
                        && let Some((_, cp)) = children.iter().find(|(ci, _)| *ci == idx)
                    {
                        child_plans.push(cp);
                    }
                }
                if !child_plans.is_empty() {
                    collect_leaves_for_where(
                        af.data_type(),
                        pf,
                        offset,
                        &child_plans,
                        out_leaves,
                    );
                }
                offset += leaves;
            }
        }
        _ => {
            let leaves = count_pq_leaves(pq_ty);
            out_leaves.extend(leaf_offset..leaf_offset + leaves);
        }
    }
}

fn build_parquet_projection(
    arrow_schema: &Schema,
    parquet_schema: &SchemaDescriptor,
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    all_types: bool,
    max_depth: usize,
    depth_truncated: &mut bool,
) -> Option<(ProjectionMask, usize)> {
    let pq_root_fields = parquet_schema.root_schema().get_fields();
    let leaf_aligned = arrow_schema.fields().len() == pq_root_fields.len()
        && arrow_schema
            .fields()
            .iter()
            .zip(pq_root_fields.iter())
            .all(|(af, pf)| af.name() == pf.name());

    match query {
        SearchQuery::Pattern(_) => {
            let mut root_indices = Vec::new();
            let mut leaf_indices = Vec::new();
            let mut leaf_offset = 0usize;

            for (idx, field) in arrow_schema.fields().iter().enumerate() {
                let pq_leaves = if leaf_aligned {
                    count_pq_leaves(&pq_root_fields[idx])
                } else {
                    0
                };
                if let Some(plan) = NestedPlan::build_root(
                    field.data_type(),
                    field.name(),
                    col_filter,
                    all_types,
                    max_depth,
                    depth_truncated,
                ) {
                    root_indices.push(idx);
                    if leaf_aligned {
                        collect_leaves_for_pattern(
                            field.data_type(),
                            &pq_root_fields[idx],
                            leaf_offset,
                            &plan,
                            &mut leaf_indices,
                        );
                    }
                }
                leaf_offset += pq_leaves;
            }

            let mask = if leaf_aligned {
                ProjectionMask::leaves(parquet_schema, leaf_indices)
            } else {
                ProjectionMask::roots(parquet_schema, root_indices.iter().copied())
            };
            Some((mask, root_indices.len()))
        }
        SearchQuery::Where(preds) => {
            if preds.is_empty() {
                return Some((ProjectionMask::none(parquet_schema.num_columns()), 0));
            }
            let mut plans_by_col: Vec<Vec<WherePlan>> =
                (0..arrow_schema.fields().len()).map(|_| Vec::new()).collect();

            for pred in preds {
                let mut pred_matched_any = false;
                for (idx, field) in arrow_schema.fields().iter().enumerate() {
                    if let Some(plan) = WherePlan::build_root(
                        field.data_type(),
                        field.name(),
                        col_filter,
                        pred,
                        max_depth,
                        depth_truncated,
                    ) {
                        plans_by_col[idx].push(plan);
                        pred_matched_any = true;
                    }
                }
                if !pred_matched_any {
                    return None;
                }
            }

            let mut root_indices = Vec::new();
            let mut leaf_indices = Vec::new();
            let mut leaf_offset = 0usize;

            for (idx, field) in arrow_schema.fields().iter().enumerate() {
                let pq_leaves = if leaf_aligned {
                    count_pq_leaves(&pq_root_fields[idx])
                } else {
                    0
                };
                if !plans_by_col[idx].is_empty() {
                    root_indices.push(idx);
                    if leaf_aligned {
                        let refs: Vec<&WherePlan> = plans_by_col[idx].iter().collect();
                        collect_leaves_for_where(
                            field.data_type(),
                            &pq_root_fields[idx],
                            leaf_offset,
                            &refs,
                            &mut leaf_indices,
                        );
                    }
                }
                leaf_offset += pq_leaves;
            }

            let mask = if leaf_aligned {
                ProjectionMask::leaves(parquet_schema, leaf_indices)
            } else {
                ProjectionMask::roots(parquet_schema, root_indices.iter().copied())
            };
            Some((mask, root_indices.len()))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn search_parquet_headers(
    path: &Path,
    reader_meta: &ArrowReaderMetadata,
    matcher: &Matcher,
    col_filter: &ColumnFilter,
    max_depth: usize,
    depth_truncated: &mut bool,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    sink: &mut dyn FnMut(SearchEvent),
) {
    if opts.scope.schema {
        stats.schema_matches = search_schema_filtered(
            path,
            None,
            reader_meta.schema(),
            matcher,
            col_filter,
            max_depth,
            depth_truncated,
            opts.max_count,
            sink,
        );
    }

    if opts.scope.metadata && col_filter.is_empty() {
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
    let query = SearchQuery::Pattern(matcher.clone());
    search_parquet_cancellable(path, &query, opts, &never_cancel, sink)
}

pub(crate) fn search_parquet_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let col_filter = opts.effective_column_filter()?;
    let max_depth = opts.effective_max_field_depth();
    let mut depth_truncated = false;

    let file = File::open(path)?;
    let reader_meta = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())?;
    let arrow_schema = reader_meta.schema();

    let mut stats = FileStats::default();
    if let SearchQuery::Pattern(matcher) = query {
        search_parquet_headers(
            path,
            &reader_meta,
            matcher,
            &col_filter,
            max_depth,
            &mut depth_truncated,
            opts,
            &mut stats,
            sink,
        );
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

    let Some((projection, columns_scanned)) = build_parquet_projection(
        arrow_schema,
        reader_meta.parquet_schema(),
        query,
        &col_filter,
        opts.all_types,
        max_depth,
        &mut depth_truncated,
    ) else {
        if depth_truncated && opts.warn_on_depth_truncation() {
            sink(FileSearchOptions::depth_truncation_warning(path));
        }
        return Ok(stats);
    };
    stats.columns_scanned = columns_scanned;
    if columns_scanned == 0 {
        if depth_truncated && opts.warn_on_depth_truncation() {
            sink(FileSearchOptions::depth_truncation_warning(path));
        }
        return Ok(stats);
    }

    let stats = scan_parquet_sequential(
        path,
        file,
        reader_meta,
        projection,
        query,
        &col_filter,
        max_depth,
        opts,
        stats,
        cancel,
        sink,
    )?;

    if depth_truncated && opts.warn_on_depth_truncation() {
        sink(FileSearchOptions::depth_truncation_warning(path));
    }

    Ok(stats)
}

/// Parse Parquet metadata once and either complete inline or prepare row-group fan-out.
pub(crate) fn prepare_parquet(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
) -> Result<ParquetPlan, DripError> {
    let col_filter = opts.effective_column_filter()?;
    let max_depth = opts.effective_max_field_depth();
    let mut depth_truncated = false;

    let file = File::open(path)?;
    let reader_meta = ArrowReaderMetadata::load(&file, ArrowReaderOptions::new())?;
    let arrow_schema = reader_meta.schema();

    let mut stats = FileStats::default();
    let mut header_events = Vec::new();
    if let SearchQuery::Pattern(matcher) = query {
        search_parquet_headers(
            path,
            &reader_meta,
            matcher,
            &col_filter,
            max_depth,
            &mut depth_truncated,
            opts,
            &mut stats,
            &mut |ev| header_events.push(ev),
        );
    }

    if !opts.scope.values
        || cancel.load(Ordering::Relaxed)
        || opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
    {
        let depth_warning = (depth_truncated && opts.warn_on_depth_truncation())
            .then(|| FileSearchOptions::depth_truncation_warning(path));
        return Ok(ParquetPlan::Completed {
            events: header_events,
            depth_warning,
            stats,
        });
    }

    let Some((projection, columns_scanned)) = build_parquet_projection(
        arrow_schema,
        reader_meta.parquet_schema(),
        query,
        &col_filter,
        opts.all_types,
        max_depth,
        &mut depth_truncated,
    ) else {
        let depth_warning = (depth_truncated && opts.warn_on_depth_truncation())
            .then(|| FileSearchOptions::depth_truncation_warning(path));
        return Ok(ParquetPlan::Completed {
            events: header_events,
            depth_warning,
            stats,
        });
    };
    stats.columns_scanned = columns_scanned;
    if columns_scanned == 0 {
        let depth_warning = (depth_truncated && opts.warn_on_depth_truncation())
            .then(|| FileSearchOptions::depth_truncation_warning(path));
        return Ok(ParquetPlan::Completed {
            events: header_events,
            depth_warning,
            stats,
        });
    }

    let depth_warning = (depth_truncated && opts.warn_on_depth_truncation())
        .then(|| FileSearchOptions::depth_truncation_warning(path));

    let num_row_groups = reader_meta.metadata().num_row_groups();
    if !opts.parallel || num_row_groups <= 1 {
        let mut events = header_events;
        let stats = scan_parquet_sequential(
            path,
            file,
            reader_meta,
            projection,
            query,
            &col_filter,
            max_depth,
            opts,
            stats,
            cancel,
            &mut |ev| events.push(ev),
        )?;
        return Ok(ParquetPlan::Completed {
            events,
            depth_warning,
            stats,
        });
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
        projection,
        header_events,
        depth_warning,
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
    projection: &ProjectionMask,
    rg_idx: usize,
    rg_row_offset: u64,
    query: &SearchQuery,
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

    let col_filter = opts.effective_column_filter()?;
    let max_depth = opts.effective_max_field_depth();
    let mut dummy_truncated = false;

    let rg_file = File::open(path)?;
    let rg_builder = ParquetRecordBatchReaderBuilder::new_with_metadata(rg_file, metadata.clone());
    let reader = rg_builder
        .with_projection(projection.clone())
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

        let batch_matches = match query {
            SearchQuery::Pattern(matcher) => search_record_batch_with_options_filtered(
                path,
                None,
                &batch,
                local_row_offset,
                matcher,
                &col_filter,
                opts.all_types,
                max_depth,
                &mut dummy_truncated,
                remaining,
                &mut |ev| rg_res.events.push(ev),
            ),
            SearchQuery::Where(preds) => search_record_batch_where_filtered(
                path,
                None,
                &batch,
                local_row_offset,
                preds,
                &col_filter,
                max_depth,
                &mut dummy_truncated,
                remaining,
                &mut |ev| rg_res.events.push(ev),
            ),
        };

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
    projection: ProjectionMask,
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    max_depth: usize,
    opts: &FileSearchOptions,
    mut stats: FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let builder = ParquetRecordBatchReaderBuilder::new_with_metadata(file, reader_meta);
    let reader = builder.with_projection(projection).build()?;
    let mut dummy_truncated = false;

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

        stats.value_matches += match query {
            SearchQuery::Pattern(matcher) => search_record_batch_with_options_filtered(
                path,
                None,
                &batch,
                row_offset,
                matcher,
                col_filter,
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
                col_filter,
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

    Ok(stats)
}
