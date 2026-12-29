//! Apache Parquet file search adapter with column projection, shared
//! metadata parsing, and cancellable row-group scanning.

use std::fs::File;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use arrow_schema::{DataType, Schema};
use bytes::Bytes;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::{
    ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder,
};
use parquet::file::reader::{ChunkReader, Length};
use parquet::schema::types::{SchemaDescriptor, Type as ParquetType};

use crate::error::DripError;
use crate::format::FileSearchOptions;
use crate::format::container::{ByteRange, FileSlice};
use crate::matcher::{ColumnFilter, Matcher, SearchQuery};
use crate::model::{FileStats, SearchEvent};
use crate::text::{
    ArrowScanOptions, BatchSearchPlan, BatchWherePlan, NestedPlan, WherePlan,
    search_metadata_for_table, search_record_batch_where_with_plan,
    search_record_batch_with_plan, search_schema_filtered,
};

pub(super) struct SharedChunkReader<R>(pub(super) Arc<R>);

impl<R> Clone for SharedChunkReader<R> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<R: ChunkReader> Length for SharedChunkReader<R> {
    fn len(&self) -> u64 {
        self.0.len()
    }
}

impl<R: ChunkReader> ChunkReader for SharedChunkReader<R> {
    type T = R::T;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        self.0.get_read(start)
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        self.0.get_bytes(start, length)
    }
}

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
        header_events: Vec<SearchEvent>,
        depth_warning: Option<SearchEvent>,
        schema_matches: u64,
        metadata_matches: u64,
        columns_scanned: usize,
        row_groups: Vec<(usize, u64, ProjectionMask)>,
    },
}

#[derive(Clone)]
pub(super) struct ProjectedLeaf {
    pub(super) leaf_idx: usize,
    pub(super) arrow_type: Option<DataType>,
}

pub(super) enum ParquetLeafPlan {
    Pattern {
        base_projection: ProjectionMask,
        leaves: Vec<ProjectedLeaf>,
        leaf_aligned: bool,
    },
    Where {
        base_projection: ProjectionMask,
        per_pred_leaves: Vec<Vec<ProjectedLeaf>>,
    },
}

fn count_pq_leaves(ty: &ParquetType) -> usize {
    match ty {
        ParquetType::PrimitiveType { .. } => 1,
        ParquetType::GroupType { fields, .. } => fields.iter().map(|f| count_pq_leaves(f)).sum(),
    }
}

fn single_leaf_scalar_type(dt: &DataType) -> Option<DataType> {
    match dt {
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::FixedSizeList(f, _)
        | DataType::ListView(f)
        | DataType::LargeListView(f) => single_leaf_scalar_type(f.data_type()),
        DataType::Struct(_) | DataType::Map(_, _) | DataType::Union(_, _) | DataType::RunEndEncoded(_, _) => None,
        DataType::Dictionary(_, val_dt) => Some((**val_dt).clone()),
        _ => Some(dt.clone()),
    }
}

fn collect_leaves_for_pattern(
    arrow_dt: &DataType,
    pq_ty: &ParquetType,
    leaf_offset: usize,
    plan: &NestedPlan,
    out_leaves: &mut Vec<ProjectedLeaf>,
) {
    match (arrow_dt, pq_ty, plan) {
        (_, ParquetType::PrimitiveType { .. }, _) => {
            out_leaves.push(ProjectedLeaf {
                leaf_idx: leaf_offset,
                arrow_type: single_leaf_scalar_type(arrow_dt),
            });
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
            let scalar_ty = (leaves == 1)
                .then(|| single_leaf_scalar_type(arrow_dt))
                .flatten();
            for leaf_idx in leaf_offset..leaf_offset + leaves {
                out_leaves.push(ProjectedLeaf {
                    leaf_idx,
                    arrow_type: scalar_ty.clone(),
                });
            }
        }
    }
}

fn collect_leaves_for_where(
    arrow_dt: &DataType,
    pq_ty: &ParquetType,
    leaf_offset: usize,
    plans: &[&WherePlan],
    out_leaves: &mut Vec<ProjectedLeaf>,
) {
    if plans.is_empty() {
        return;
    }
    match (arrow_dt, pq_ty) {
        (_, ParquetType::PrimitiveType { .. }) => {
            out_leaves.push(ProjectedLeaf {
                leaf_idx: leaf_offset,
                arrow_type: single_leaf_scalar_type(arrow_dt),
            });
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
            let scalar_ty = (leaves == 1)
                .then(|| single_leaf_scalar_type(arrow_dt))
                .flatten();
            for leaf_idx in leaf_offset..leaf_offset + leaves {
                out_leaves.push(ProjectedLeaf {
                    leaf_idx,
                    arrow_type: scalar_ty.clone(),
                });
            }
        }
    }
}

fn build_parquet_projection(
    arrow_schema: &Schema,
    parquet_schema: &SchemaDescriptor,
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    scan: ArrowScanOptions,
    depth_truncated: &mut bool,
) -> Option<(ParquetLeafPlan, usize)> {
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
            let mut leaves = Vec::new();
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
                    scan,
                    depth_truncated,
                ) {
                    root_indices.push(idx);
                    if leaf_aligned {
                        collect_leaves_for_pattern(
                            field.data_type(),
                            &pq_root_fields[idx],
                            leaf_offset,
                            &plan,
                            &mut leaves,
                        );
                    }
                }
                leaf_offset += pq_leaves;
            }

            let base_projection = if leaf_aligned {
                ProjectionMask::leaves(parquet_schema, leaves.iter().map(|l| l.leaf_idx))
            } else {
                ProjectionMask::roots(parquet_schema, root_indices.iter().copied())
            };
            Some((
                ParquetLeafPlan::Pattern {
                    base_projection,
                    leaves,
                    leaf_aligned,
                },
                root_indices.len(),
            ))
        }
        SearchQuery::Where(preds) => {
            if preds.is_empty() {
                return Some((
                    ParquetLeafPlan::Where {
                        base_projection: ProjectionMask::none(parquet_schema.num_columns()),
                        per_pred_leaves: Vec::new(),
                    },
                    0,
                ));
            }
            let mut plans_by_col: Vec<Vec<(usize, WherePlan)>> =
                (0..arrow_schema.fields().len()).map(|_| Vec::new()).collect();

            for (pred_idx, pred) in preds.iter().enumerate() {
                let mut pred_matched_any = false;
                for (idx, field) in arrow_schema.fields().iter().enumerate() {
                    if let Some(plan) = WherePlan::build_root(
                        field.data_type(),
                        field.name(),
                        col_filter,
                        pred,
                        scan,
                        depth_truncated,
                    ) {
                        plans_by_col[idx].push((pred_idx, plan));
                        pred_matched_any = true;
                    }
                }
                if !pred_matched_any {
                    return None;
                }
            }

            let mut root_indices = Vec::new();
            let mut all_leaves = Vec::new();
            let mut per_pred_leaves: Vec<Vec<ProjectedLeaf>> = vec![Vec::new(); preds.len()];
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
                        let refs: Vec<&WherePlan> =
                            plans_by_col[idx].iter().map(|(_, p)| p).collect();
                        collect_leaves_for_where(
                            field.data_type(),
                            &pq_root_fields[idx],
                            leaf_offset,
                            &refs,
                            &mut all_leaves,
                        );
                        for (pred_idx, dst) in per_pred_leaves.iter_mut().enumerate() {
                            let pred_refs: Vec<&WherePlan> = plans_by_col[idx]
                                .iter()
                                .filter(|(pi, _)| *pi == pred_idx)
                                .map(|(_, p)| p)
                                .collect();
                            if !pred_refs.is_empty() {
                                collect_leaves_for_where(
                                    field.data_type(),
                                    &pq_root_fields[idx],
                                    leaf_offset,
                                    &pred_refs,
                                    dst,
                                );
                            }
                        }
                    }
                }
                leaf_offset += pq_leaves;
            }

            let base_projection = if leaf_aligned {
                ProjectionMask::leaves(parquet_schema, all_leaves.iter().map(|l| l.leaf_idx))
            } else {
                ProjectionMask::roots(parquet_schema, root_indices.iter().copied())
            };
            Some((
                ParquetLeafPlan::Where {
                    base_projection,
                    per_pred_leaves,
                },
                root_indices.len(),
            ))
        }
    }
}


mod prune;
use prune::prune_parquet_row_groups;

#[allow(clippy::too_many_arguments)]
fn search_parquet_headers(
    path: &Path,
    table: Option<&str>,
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
            table,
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
                search_metadata_for_table(path, table, entries.into_iter(), matcher, remaining, sink);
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
    let file = File::open(path)?;
    search_parquet_reader(path, None, file, query, opts, cancel, sink)
}

/// Search a Parquet [`ChunkReader`] (e.g., a whole `File` or bounded [`FileSlice`])
/// with an optional container `table` / member name.
pub(crate) fn search_parquet_reader<R: ChunkReader + 'static>(
    path: &Path,
    table: Option<&str>,
    reader: R,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let table_filter = opts.effective_table_filter()?;
    let table_allowed = match table {
        Some(t) => table_filter.matches_named(t),
        None => table_filter.allows_unnamed(),
    };
    if !table_allowed {
        return Ok(FileStats::default());
    }
    let col_filter = opts.effective_column_filter()?;
    let scan = opts.arrow_scan_options();
    let mut depth_truncated = false;

    let shared = SharedChunkReader(Arc::new(reader));
    let reader_meta = ArrowReaderMetadata::load(&shared, ArrowReaderOptions::new())?;
    let arrow_schema = reader_meta.schema();

    let mut stats = FileStats::default();
    if opts.collect_row_counts {
        stats.rows_total = u64::try_from(reader_meta.metadata().file_metadata().num_rows()).ok();
    }
    if let SearchQuery::Pattern(matcher) = query {
        search_parquet_headers(
            path,
            table,
            &reader_meta,
            matcher,
            &col_filter,
            scan.max_depth,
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

    let Some((leaf_plan, columns_scanned)) = build_parquet_projection(
        arrow_schema,
        reader_meta.parquet_schema(),
        query,
        &col_filter,
        scan,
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

    let kept_row_groups = prune_parquet_row_groups(
        &shared,
        &reader_meta,
        &leaf_plan,
        query,
        opts.binary_as_utf8,
        cancel,
    );
    if kept_row_groups.is_empty() {
        if depth_truncated && opts.warn_on_depth_truncation() {
            sink(FileSearchOptions::depth_truncation_warning(path));
        }
        return Ok(stats);
    }

    let stats = scan_parquet_sequential(
        path,
        table,
        shared,
        reader_meta,
        kept_row_groups,
        query,
        &col_filter,
        scan,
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
    prepare_parquet_source(path, None, None, query, opts, cancel)
}

/// Parse Parquet metadata for a whole file or a bounded container [`ByteRange`].
pub(crate) fn prepare_parquet_source(
    path: &Path,
    table: Option<&str>,
    slice: Option<ByteRange>,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
) -> Result<ParquetPlan, DripError> {
    let table_filter = opts.effective_table_filter()?;
    let table_allowed = match table {
        Some(t) => table_filter.matches_named(t),
        None => table_filter.allows_unnamed(),
    };
    if !table_allowed {
        return Ok(ParquetPlan::Completed {
            events: Vec::new(),
            depth_warning: None,
            stats: FileStats::default(),
        });
    }
    match slice {
        None => {
            let file = File::open(path)?;
            prepare_parquet_with_reader(path, table, file, query, opts, cancel)
        }
        Some(range) => {
            let file_slice = FileSlice::open(path, range)?;
            prepare_parquet_with_reader(path, table, file_slice, query, opts, cancel)
        }
    }
}

fn prepare_parquet_with_reader<R: ChunkReader + 'static>(
    path: &Path,
    table: Option<&str>,
    reader: R,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
) -> Result<ParquetPlan, DripError> {
    let table_filter = opts.effective_table_filter()?;
    let table_allowed = match table {
        Some(t) => table_filter.matches_named(t),
        None => table_filter.allows_unnamed(),
    };
    if !table_allowed {
        return Ok(ParquetPlan::Completed {
            events: Vec::new(),
            depth_warning: None,
            stats: FileStats::default(),
        });
    }
    let col_filter = opts.effective_column_filter()?;
    let scan = opts.arrow_scan_options();
    let mut depth_truncated = false;

    let shared = SharedChunkReader(Arc::new(reader));
    let reader_meta = ArrowReaderMetadata::load(&shared, ArrowReaderOptions::new())?;
    let arrow_schema = reader_meta.schema();

    let mut stats = FileStats::default();
    if opts.collect_row_counts {
        stats.rows_total = u64::try_from(reader_meta.metadata().file_metadata().num_rows()).ok();
    }
    let mut header_events = Vec::new();
    if let SearchQuery::Pattern(matcher) = query {
        search_parquet_headers(
            path,
            table,
            &reader_meta,
            matcher,
            &col_filter,
            scan.max_depth,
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

    let Some((leaf_plan, columns_scanned)) = build_parquet_projection(
        arrow_schema,
        reader_meta.parquet_schema(),
        query,
        &col_filter,
        scan,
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

    let kept_row_groups = prune_parquet_row_groups(
        &shared,
        &reader_meta,
        &leaf_plan,
        query,
        opts.binary_as_utf8,
        cancel,
    );
    if kept_row_groups.is_empty() {
        return Ok(ParquetPlan::Completed {
            events: header_events,
            depth_warning,
            stats,
        });
    }

    if !opts.parallel || kept_row_groups.len() <= 1 {
        let mut events = header_events;
        let stats = scan_parquet_sequential(
            path,
            table,
            shared,
            reader_meta,
            kept_row_groups,
            query,
            &col_filter,
            scan,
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

    Ok(ParquetPlan::FanOut {
        metadata: reader_meta,
        header_events,
        depth_warning,
        schema_matches: stats.schema_matches,
        metadata_matches: stats.metadata_matches,
        columns_scanned: stats.columns_scanned,
        row_groups: kept_row_groups,
    })
}

/// Scan a single row group using pre-parsed [`ArrowReaderMetadata`].
#[allow(clippy::too_many_arguments)]
pub(crate) fn scan_parquet_row_group(
    path: &Path,
    table: Option<&str>,
    slice: Option<ByteRange>,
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

    match slice {
        None => {
            let rg_file = File::open(path)?;
            scan_parquet_row_group_reader(
                path,
                table,
                rg_file,
                metadata,
                projection,
                rg_idx,
                rg_row_offset,
                query,
                opts,
                matched,
                cancel,
            )
        }
        Some(range) => {
            let rg_slice = FileSlice::open(path, range)?;
            scan_parquet_row_group_reader(
                path,
                table,
                rg_slice,
                metadata,
                projection,
                rg_idx,
                rg_row_offset,
                query,
                opts,
                matched,
                cancel,
            )
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_parquet_row_group_reader<R: ChunkReader + 'static>(
    path: &Path,
    table: Option<&str>,
    reader: R,
    metadata: &ArrowReaderMetadata,
    projection: &ProjectionMask,
    rg_idx: usize,
    rg_row_offset: u64,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    matched: &AtomicU64,
    cancel: &AtomicBool,
) -> Result<RowGroupResult, DripError> {
    let col_filter = opts.effective_column_filter()?;
    let scan = opts.arrow_scan_options();
    let mut dummy_truncated = false;

    let rg_builder = ParquetRecordBatchReaderBuilder::new_with_metadata(reader, metadata.clone());
    let reader = rg_builder
        .with_projection(projection.clone())
        .with_row_groups(vec![rg_idx])
        .build()?;

    let mut rg_res = RowGroupResult::default();
    let mut local_row_offset = rg_row_offset;
    let mut search_plan: Option<BatchSearchPlan> = None;
    let mut where_plan: Option<BatchWherePlan> = None;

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
                    table,
                    &batch,
                    local_row_offset,
                    matcher,
                    plan,
                    remaining,
                    &mut |ev| rg_res.events.push(ev),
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
                    table,
                    &batch,
                    local_row_offset,
                    preds,
                    plan,
                    remaining,
                    &mut |ev| rg_res.events.push(ev),
                )
            }
        };

        matched.fetch_add(batch_matches, Ordering::Relaxed);
        local_row_offset += batch_rows;
        rg_res.rows_scanned += batch_rows;
    }

    Ok(rg_res)
}

#[allow(clippy::too_many_arguments)]
fn scan_parquet_sequential<R: ChunkReader + 'static>(
    path: &Path,
    table: Option<&str>,
    reader: SharedChunkReader<R>,
    reader_meta: ArrowReaderMetadata,
    row_groups: Vec<(usize, u64, ProjectionMask)>,
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    scan: ArrowScanOptions,
    opts: &FileSearchOptions,
    mut stats: FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let mut dummy_truncated = false;

    for (rg_idx, rg_row_offset, projection) in row_groups {
        if cancel.load(Ordering::Relaxed)
            || opts
                .max_count
                .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }

        let builder =
            ParquetRecordBatchReaderBuilder::new_with_metadata(reader.clone(), reader_meta.clone());
        let rg_reader = builder
            .with_projection(projection)
            .with_row_groups(vec![rg_idx])
            .build()?;

        let mut row_offset = rg_row_offset;
        let mut search_plan: Option<BatchSearchPlan> = None;
        let mut where_plan: Option<BatchWherePlan> = None;
        for batch_res in rg_reader {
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
                            col_filter,
                            scan,
                            &mut dummy_truncated,
                        )
                    });
                    search_record_batch_with_plan(
                        path,
                        table,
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
                            col_filter,
                            scan,
                            &mut dummy_truncated,
                        )
                    });
                    search_record_batch_where_with_plan(
                        path,
                        table,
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
            stats.rows_scanned += batch_rows;

            if let Some(limit) = opts.max_count
                && stats.total_matches() >= limit
            {
                break;
            }
        }
    }

    Ok(stats)
}

/// Preview the first rows of a Parquet file using column projection and `with_limit`.
pub(crate) fn head_parquet_cancellable(
    path: &Path,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    if !opts.table_filter.allows_unnamed() || cancel.load(Ordering::Relaxed) {
        return Ok(Vec::new());
    }
    let file = File::open(path)?;
    head_parquet_reader(file, opts, cancel)
}

/// Preview the first rows of any Parquet [`ChunkReader`] (file or bounded `FileSlice`).
pub(crate) fn head_parquet_reader<R: ChunkReader + 'static>(
    reader: R,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    if !opts.table_filter.allows_unnamed() || cancel.load(Ordering::Relaxed) {
        return Ok(Vec::new());
    }

    let shared = SharedChunkReader(Arc::new(reader));
    let reader_meta = ArrowReaderMetadata::load(&shared, ArrowReaderOptions::new())?;
    let arrow_schema = reader_meta.schema();
    let total_rows = u64::try_from(reader_meta.metadata().file_metadata().num_rows()).ok();

    let names: Vec<&str> = arrow_schema
        .fields()
        .iter()
        .map(|f| f.name().as_str())
        .collect();
    let nested_flags: Vec<bool> = arrow_schema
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
    if opts.rows == 0 || selected.is_empty() {
        return Ok(vec![crate::head::HeadTable {
            name: None,
            object_type: None,
            total_rows,
            columns,
            columns_truncated,
            rows: Vec::new(),
            has_more_rows: total_rows.is_some_and(|n| n > 0),
        }]);
    }

    let mask = ProjectionMask::roots(reader_meta.parquet_schema(), selected);
    let batch_reader = ParquetRecordBatchReaderBuilder::new_with_metadata(shared, reader_meta)
        .with_projection(mask)
        .with_batch_size((opts.rows + 1).max(1))
        .with_limit(opts.rows + 1)
        .build()?;
    let (rows, more) =
        crate::head::record_batches_to_head_rows(batch_reader, opts.rows, opts.binary_as_utf8)?;
    let has_more_rows = total_rows.map_or(more, |n| (rows.len() as u64) < n);

    Ok(vec![crate::head::HeadTable {
        name: None,
        object_type: None,
        total_rows,
        columns,
        columns_truncated,
        rows,
        has_more_rows,
    }])
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::io::Write;
    use std::sync::Arc;

    use arrow_array::builder::{ListBuilder, StringBuilder, StructBuilder};
    use arrow_array::{ArrayRef, Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Fields, Schema};
    use parquet::arrow::ArrowWriter;
    use parquet::file::metadata::KeyValue;
    use parquet::file::properties::WriterProperties;
    use tempfile::NamedTempFile;

    use super::*;
    use crate::format::SearchScope;
    use crate::matcher::{FieldPredicate, MatcherOptions};
    use crate::model::MatchKind;

    fn build_nested_parquet_bytes(rows_per_rg: usize) -> Vec<u8> {
        let addr_fields = Fields::from(vec![
            Field::new("city", DataType::Utf8, false),
            Field::new("zip", DataType::Utf8, false),
        ]);
        let schema = Arc::new(
            Schema::new(vec![
                Field::new("id", DataType::Int64, false),
                Field::new("address", DataType::Struct(addr_fields.clone()), false),
                Field::new(
                    "tags",
                    DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
                    false,
                ),
            ])
            .with_metadata(HashMap::from([("dataset".to_owned(), "mzpeak-demo".to_owned())])),
        );

        let props = WriterProperties::builder()
            .set_key_value_metadata(Some(vec![KeyValue {
                key: "mzpeak_table".to_owned(),
                value: Some("spectra_metadata".to_owned()),
            }]))
            .build();

        let mut buf = Vec::new();
        {
            let mut writer = ArrowWriter::try_new(&mut buf, schema.clone(), Some(props)).unwrap();
            for batch_idx in 0..2 {
                let mut ids = Vec::new();
                let mut addr_builder = StructBuilder::from_fields(addr_fields.clone(), rows_per_rg);
                let mut tags_builder = ListBuilder::new(StringBuilder::new());
                for i in 0..rows_per_rg {
                    let global = (batch_idx * rows_per_rg + i) as i64;
                    ids.push(global + 100);

                    let city_b = addr_builder.field_builder::<StringBuilder>(0).unwrap();
                    city_b.append_value(if global == 2 { "Berlin" } else { "Paris" });
                    let zip_b = addr_builder.field_builder::<StringBuilder>(1).unwrap();
                    zip_b.append_value(format!("10{global:03}"));
                    addr_builder.append(true);

                    tags_builder.values().append_value(if global == 1 {
                        "proteomics"
                    } else {
                        "raw"
                    });
                    tags_builder.append(true);
                }
                let batch = RecordBatch::try_new(
                    schema.clone(),
                    vec![
                        Arc::new(Int64Array::from(ids)) as ArrayRef,
                        Arc::new(addr_builder.finish()),
                        Arc::new(tags_builder.finish()),
                    ],
                )
                .unwrap();
                writer.write(&batch).unwrap();
                writer.flush().unwrap();
            }
            writer.close().unwrap();
        }
        buf
    }

    fn write_wrapped_container(payload: &[u8]) -> (NamedTempFile, ByteRange) {
        let prefix = b"PK\x03\x04SYNTHETIC_ZIP_HEADER_GARBAGE_BYTES_0123456789";
        let suffix = b"PK\x01\x02TRAILING_CENTRAL_DIRECTORY_GARBAGE_9876543210";
        let mut tmp = NamedTempFile::new().unwrap();
        tmp.write_all(prefix).unwrap();
        tmp.write_all(payload).unwrap();
        tmp.write_all(suffix).unwrap();
        tmp.flush().unwrap();
        let range = ByteRange {
            offset: prefix.len() as u64,
            len: payload.len() as u64,
        };
        (tmp, range)
    }

    #[test]
    fn sliced_parquet_supports_schema_metadata_values_and_projection() {
        let pq_bytes = build_nested_parquet_bytes(2);
        let (tmp, range) = write_wrapped_container(&pq_bytes);

        let matcher = Matcher::new("Berlin|city|mzpeak", MatcherOptions::default()).unwrap();
        let query = SearchQuery::Pattern(matcher);
        let opts = FileSearchOptions {
            scope: SearchScope::default(),
            columns: vec!["address.city".to_owned()],
            ..Default::default()
        };

        let slice = FileSlice::open(tmp.path(), range).unwrap();
        let mut events = Vec::new();
        let stats = search_parquet_reader(
            tmp.path(),
            Some("sub/spectra_metadata.parquet"),
            slice,
            &query,
            &opts,
            &AtomicBool::new(false),
            &mut |ev| events.push(ev),
        )
        .unwrap();

        // RG 0's address.city dictionary is only ["Paris"] -> pruned without scanning its 2 rows.
        assert_eq!(stats.rows_scanned, 2);
        assert_eq!(stats.schema_matches, 1);
        assert_eq!(stats.value_matches, 1);
        // Metadata skipped when -c filter is active.
        assert_eq!(stats.metadata_matches, 0);

        for ev in &events {
            if let SearchEvent::Match { table, kind, .. } = ev {
                assert_eq!(table.as_deref(), Some("sub/spectra_metadata.parquet"));
                match kind {
                    MatchKind::Schema {
                        column, field_path, ..
                    } => {
                        assert_eq!(column, "address");
                        assert_eq!(field_path.as_deref(), Some("city"));
                    }
                    MatchKind::Value {
                        row,
                        column,
                        field_path,
                        value,
                        ..
                    } => {
                        assert_eq!(*row, 2);
                        assert_eq!(column, "address");
                        assert_eq!(field_path.as_deref(), Some("city"));
                        assert_eq!(value, "Berlin");
                    }
                    MatchKind::Metadata { .. } => panic!("unexpected metadata under -c"),
                    MatchKind::Table { .. } => panic!("unexpected table match in parquet"),
                }
            }
        }

        // Now verify metadata + --where without -c on the same sliced container.
        let meta_matcher = Matcher::new("mzpeak", MatcherOptions::default()).unwrap();
        let meta_opts = FileSearchOptions {
            scope: SearchScope::metadata_only(),
            ..Default::default()
        };
        let mut meta_events = Vec::new();
        let meta_stats = search_parquet_reader(
            tmp.path(),
            Some("sub/spectra_metadata.parquet"),
            FileSlice::open(tmp.path(), range).unwrap(),
            &SearchQuery::Pattern(meta_matcher),
            &meta_opts,
            &AtomicBool::new(false),
            &mut |ev| meta_events.push(ev),
        )
        .unwrap();
        assert_eq!(meta_stats.metadata_matches, 2);
        assert!(meta_events.iter().all(|ev| matches!(
            ev,
            SearchEvent::Match { table: Some(t), kind: MatchKind::Metadata { .. }, .. }
                if t == "sub/spectra_metadata.parquet"
        )));

        let where_query = SearchQuery::Where(vec![
            FieldPredicate::parse("tags[]:proteomics", MatcherOptions::default()).unwrap(),
        ]);
        let mut where_events = Vec::new();
        let where_stats = search_parquet_reader(
            tmp.path(),
            Some("sub/spectra_metadata.parquet"),
            FileSlice::open(tmp.path(), range).unwrap(),
            &where_query,
            &FileSearchOptions::default(),
            &AtomicBool::new(false),
            &mut |ev| where_events.push(ev),
        )
        .unwrap();
        assert_eq!(where_stats.value_matches, 1);
        assert!(matches!(
            where_events.as_slice(),
            [SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 1, column, field_path: Some(fp), value, .. },
                ..
            }] if t == "sub/spectra_metadata.parquet" && column == "tags" && fp == "[]" && value == "proteomics"
        ));
    }

    #[test]
    fn sliced_parquet_fanout_matches_row_offsets() {
        let pq_bytes = build_nested_parquet_bytes(2);
        let (tmp, range) = write_wrapped_container(&pq_bytes);

        let matcher = Matcher::new("Berlin|proteomics", MatcherOptions::default()).unwrap();
        let query = SearchQuery::Pattern(matcher);
        let opts = FileSearchOptions {
            parallel: true,
            ..Default::default()
        };

        let plan = prepare_parquet_source(
            tmp.path(),
            Some("spectra.parquet"),
            Some(range),
            &query,
            &opts,
            &AtomicBool::new(false),
        )
        .unwrap();

        match plan {
            ParquetPlan::FanOut {
                metadata,
                row_groups,
                ..
            } => {
                assert_eq!(row_groups.len(), 2);
                assert_eq!(row_groups[0].0, 0);
                assert_eq!(row_groups[0].1, 0);
                assert_eq!(row_groups[1].0, 1);
                assert_eq!(row_groups[1].1, 2);
                let matched = AtomicU64::new(0);
                let cancel = AtomicBool::new(false);
                let mut all_hits = Vec::new();
                for (rg_idx, row_offset, rg_proj) in row_groups {
                    let rg_res = scan_parquet_row_group(
                        tmp.path(),
                        Some("spectra.parquet"),
                        Some(range),
                        &metadata,
                        &rg_proj,
                        rg_idx,
                        row_offset,
                        &query,
                        &opts,
                        &matched,
                        &cancel,
                    )
                    .unwrap();
                    assert_eq!(rg_res.rows_scanned, 2);
                    all_hits.extend(rg_res.events);
                }
                assert_eq!(all_hits.len(), 2);
                assert!(all_hits.iter().any(|ev| matches!(
                    ev,
                    SearchEvent::Match {
                        table: Some(t),
                        kind: MatchKind::Value { row: 1, column, value, .. },
                        ..
                    } if t == "spectra.parquet" && column == "tags" && value == "proteomics"
                )));
                assert!(all_hits.iter().any(|ev| matches!(
                    ev,
                    SearchEvent::Match {
                        table: Some(t),
                        kind: MatchKind::Value { row: 2, column, value, .. },
                        ..
                    } if t == "spectra.parquet" && column == "address" && value == "Berlin"
                )));
            }
            ParquetPlan::Completed { .. } => panic!("expected multi-row-group FanOut plan"),
        }
    }
}
