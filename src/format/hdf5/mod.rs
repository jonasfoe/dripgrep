//! Pure-Rust HDF5 search adapter (`.h5`, `.hdf5`, `.h5ad`, `.h5mu`, `.loom`, `.nc` NetCDF-4).
//!
//! Discovers groups and datasets recursively via `hdf5-pure`, treats AnnData / MuData DataFrame
//! groups (including `{categories, codes}` and legacy `__categories` encodings) as tabular tables,
//! exposes Compound datasets as multi-column tables, searches group/dataset attributes as
//! `MatchKind::Metadata`, and skips dense numeric matrices unless `--all-types` is enabled.

mod decode;
mod discover;

use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use hdf5_pure::{CompoundMember, Datatype, File};

use crate::error::DripError;
use crate::format::{FileSearchOptions, emit_table_matches_with_rows};
use crate::matcher::{ColumnFilter, FieldPredicate, Matcher, SearchQuery};
use crate::model::{FileStats, MatchKind, MatchSpan, SearchEvent, WarningCode};

use decode::{
    ColumnCellValue, MAX_MATRIX_ELEMENTS, SCALAR_VALUE_COLUMN, decode_compound_member_cell,
    decode_compound_member_text, format_datatype, format_datatype_with_shape,
    is_text_like_datatype, read_codes_i64, read_dataset_text_values, read_standalone_cells,
    shape_element_count,
};
use discover::{
    DataFrameColSource, DataFrameColumn, DiscoveredHdf5, Hdf5DataFrame, Hdf5Standalone,
    MAX_HDF5_DEPTH, MAX_HDF5_GROUPS, discover_group,
};

pub fn search_hdf5_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    search_hdf5_path(path, &[], path, query, opts, cancel, sink)
}

/// Search an HDF5 file stored at `fs_path` while tagging emitted events with `path` and `archive_path`.
pub(crate) fn search_hdf5_path(
    path: &Path,
    archive_path: &[String],
    fs_path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    if cancel.load(Ordering::Relaxed) {
        return Ok(FileStats::default());
    }
    let file = File::open(fs_path).map_err(|e| DripError::Hdf5(e.to_string()))?;
    search_hdf5_file(path, archive_path, &file, query, opts, cancel, sink)
}

/// Search an in-memory HDF5 buffer (used for archive members extracted into memory).
pub(crate) fn search_hdf5_bytes(
    path: &Path,
    archive_path: &[String],
    bytes: Vec<u8>,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    if cancel.load(Ordering::Relaxed) {
        return Ok(FileStats::default());
    }
    let file = File::from_bytes(bytes).map_err(|e| DripError::Hdf5(e.to_string()))?;
    search_hdf5_file(path, archive_path, &file, query, opts, cancel, sink)
}

fn search_hdf5_file(
    path: &Path,
    archive_path: &[String],
    file: &File,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let col_filter = opts.effective_column_filter()?;
    let table_filter = opts.effective_table_filter()?;
    let mut stats = FileStats::default();

    let mut discovered = DiscoveredHdf5::default();

    let root = file.root();
    discover_group(&root, "", 0, cancel, &mut discovered)?;

    if cancel.load(Ordering::Relaxed) {
        return Ok(stats);
    }

    if discovered.depth_truncated {
        sink(SearchEvent::Warning {
            path: path.to_path_buf(),
            archive_path: archive_path.to_vec(),
            code: Some(WarningCode::DepthTruncated),
            message: format!(
                "skipped HDF5 groups nested deeper than max group depth ({MAX_HDF5_DEPTH})"
            ),
        });
    }

    if discovered.group_limit_truncated {
        sink(SearchEvent::Warning {
            path: path.to_path_buf(),
            archive_path: archive_path.to_vec(),
            code: Some(WarningCode::DepthTruncated),
            message: format!(
                "skipped remaining HDF5 groups after reaching max visited group limit ({MAX_HDF5_GROUPS})"
            ),
        });
    }

    let (df_rows, ds_rows): (HashMap<&str, u64>, HashMap<&str, u64>) = if opts.collect_row_counts {
        let mut df_map = HashMap::new();
        for df in &discovered.dataframes {
            if let Some(first_col) = df.columns.first() {
                let first_dim = match &first_col.source {
                    DataFrameColSource::Scalar(ds) => {
                        ds.shape().ok().and_then(|s| s.first().copied())
                    }
                    DataFrameColSource::Categorical { codes, .. } => {
                        codes.shape().ok().and_then(|s| s.first().copied())
                    }
                };
                if let Some(n) = first_dim {
                    df_map.insert(df.table.as_str(), n);
                }
            }
        }
        let mut ds_map = HashMap::new();
        for st in &discovered.standalones {
            if let Some(n) = st.shape.first().copied() {
                ds_map.insert(st.table.as_str(), n);
            }
        }
        (df_map, ds_map)
    } else {
        (HashMap::new(), HashMap::new())
    };

    // Pass 1: emit MatchKind::Table before per-table schema, metadata, and values.
    emit_table_matches_with_rows(
        path,
        archive_path,
        discovered
            .group_tables
            .iter()
            .filter(|t| table_filter.matches_named(t))
            .map(|t| (Cow::Borrowed(t.as_str()), df_rows.get(t.as_str()).copied())),
        "group",
        query,
        &col_filter,
        opts,
        &mut stats,
        cancel,
        sink,
    );
    emit_table_matches_with_rows(
        path,
        archive_path,
        discovered
            .dataset_tables
            .iter()
            .filter(|t| table_filter.matches_named(t))
            .map(|t| (Cow::Borrowed(t.as_str()), ds_rows.get(t.as_str()).copied())),
        "dataset",
        query,
        &col_filter,
        opts,
        &mut stats,
        cancel,
        sink,
    );

    if limit_or_cancel(opts, &stats, cancel) {
        return Ok(stats);
    }

    // Pass 2a: file-level (root) and non-DataFrame group metadata.
    if let SearchQuery::Pattern(matcher) = query
        && opts.scope.metadata
        && col_filter.is_empty()
    {
        if table_filter.allows_unnamed() {
            emit_metadata_entries(
                path,
                archive_path,
                None,
                &discovered.root_meta,
                matcher,
                opts,
                &mut stats,
                cancel,
                sink,
            );
        }
        for (group_table, meta) in &discovered.group_meta {
            if !table_filter.matches_named(group_table) {
                continue;
            }
            if limit_or_cancel(opts, &stats, cancel) {
                return Ok(stats);
            }
            emit_metadata_entries(
                path,
                archive_path,
                Some(group_table.as_str()),
                meta,
                matcher,
                opts,
                &mut stats,
                cancel,
                sink,
            );
        }
    }

    // Pass 2b: AnnData / MuData DataFrame groups.
    for df in &discovered.dataframes {
        if !table_filter.matches_named(&df.table) {
            continue;
        }
        if limit_or_cancel(opts, &stats, cancel) {
            return Ok(stats);
        }
        search_dataframe(
            path,
            archive_path,
            df,
            query,
            &col_filter,
            opts,
            &mut stats,
            cancel,
            sink,
        )?;
    }

    // Pass 2c: standalone and Compound datasets.
    for ds in &discovered.standalones {
        if !table_filter.matches_named(&ds.table) {
            continue;
        }
        if limit_or_cancel(opts, &stats, cancel) {
            return Ok(stats);
        }
        search_standalone_dataset(
            path,
            archive_path,
            ds,
            query,
            &col_filter,
            opts,
            &mut stats,
            cancel,
            sink,
        )?;
    }

    Ok(stats)
}

#[allow(clippy::too_many_arguments)]
fn search_dataframe(
    path: &Path,
    archive_path: &[String],
    df: &Hdf5DataFrame,
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    match query {
        SearchQuery::Pattern(matcher) => {
            if opts.scope.schema {
                for col in &df.columns {
                    if limit_or_cancel(opts, stats, cancel) {
                        return Ok(());
                    }
                    if !col_filter.matches_flat(&col.name) {
                        continue;
                    }
                    let spans = matcher.find_spans(&col.name);
                    if !spans.is_empty() {
                        stats.schema_matches += 1;
                        sink(SearchEvent::Match {
                            path: path.to_path_buf(),
                            archive_path: archive_path.to_vec(),
                            table: Some(df.table.clone()),
                            kind: MatchKind::Schema {
                                column: col.name.clone(),
                                field_path: None,
                                data_type: col.dtype_str.clone(),
                                spans,
                            },
                        });
                    }
                }
            }

            if opts.scope.metadata && col_filter.is_empty() {
                emit_metadata_entries(
                    path,
                    archive_path,
                    Some(df.table.as_str()),
                    &df.meta,
                    matcher,
                    opts,
                    stats,
                    cancel,
                    sink,
                );
            }

            if !opts.scope.values || limit_or_cancel(opts, stats, cancel) {
                return Ok(());
            }

            let mut max_rows = 0u64;
            let mut scanned_any = false;

            for col in &df.columns {
                if limit_or_cancel(opts, stats, cancel) {
                    break;
                }
                if !col_filter.matches_flat(&col.name) {
                    continue;
                }
                let scanned_rows = search_df_col_pattern(
                    path,
                    archive_path,
                    &df.table,
                    col,
                    matcher,
                    opts,
                    stats,
                    cancel,
                    sink,
                )?;
                if let Some(rows) = scanned_rows {
                    scanned_any = true;
                    max_rows = max_rows.max(rows);
                    stats.columns_scanned += 1;
                }
            }

            if scanned_any {
                stats.rows_scanned += max_rows;
            }
        }
        SearchQuery::Where(preds) => {
            if !opts.scope.values || preds.is_empty() {
                return Ok(());
            }
            search_dataframe_where(
                path,
                archive_path,
                df,
                preds,
                col_filter,
                opts,
                stats,
                cancel,
                sink,
            )?;
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn search_df_col_pattern(
    path: &Path,
    archive_path: &[String],
    table: &str,
    col: &DataFrameColumn,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<Option<u64>, DripError> {
    match &col.source {
        DataFrameColSource::Categorical { categories, codes } => {
            let cat_elems = categories
                .shape()
                .ok()
                .map_or(0, |s| shape_element_count(&s));
            let code_shape = codes.shape().ok().unwrap_or_default();
            let code_elems = shape_element_count(&code_shape);
            if cat_elems > MAX_MATRIX_ELEMENTS || code_elems > MAX_MATRIX_ELEMENTS {
                emit_matrix_cap_warning(
                    path,
                    archive_path,
                    &format!("{table}.{}", col.name),
                    cat_elems.max(code_elems),
                    sink,
                );
                return Ok(None);
            }

            let cat_strs = read_dataset_text_values(categories, opts.all_types)?;

            // Precompute matcher spans once per distinct category label before decoding codes.
            let mut cat_hits: Vec<Option<Vec<MatchSpan>>> = Vec::with_capacity(cat_strs.len());
            let mut any_cat_matches = false;
            for cat in &cat_strs {
                let spans = cat
                    .as_deref()
                    .map(|s| matcher.find_spans(s))
                    .unwrap_or_default();
                if !spans.is_empty() {
                    any_cat_matches = true;
                    cat_hits.push(Some(spans));
                } else {
                    cat_hits.push(None);
                }
            }

            if !any_cat_matches {
                let row_count = code_shape.first().copied().unwrap_or(0);
                return Ok(Some(row_count));
            }

            let code_vals = read_codes_i64(codes)?;
            let row_count = code_vals.len() as u64;

            for (row_idx, &code) in code_vals.iter().enumerate() {
                if (row_idx & 1023) == 0 && cancel.load(Ordering::Relaxed) {
                    break;
                }
                if opts
                    .max_count
                    .is_some_and(|limit| stats.total_matches() >= limit)
                {
                    break;
                }
                if code < 0 {
                    continue;
                }
                let Ok(cat_idx) = usize::try_from(code) else {
                    continue;
                };
                let Some(Some(spans)) = cat_hits.get(cat_idx) else {
                    continue;
                };
                let Some(Some(label)) = cat_strs.get(cat_idx) else {
                    continue;
                };
                stats.value_matches += 1;
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
                    archive_path: archive_path.to_vec(),
                    table: Some(table.to_owned()),
                    kind: MatchKind::Value {
                        row: row_idx as u64,
                        column: col.name.clone(),
                        field_path: None,
                        value: label.clone(),
                        spans: spans.clone(),
                    },
                });
            }
            Ok(Some(row_count))
        }
        DataFrameColSource::Scalar(ds) => {
            let datatype = ds.datatype().map_err(|e| DripError::Hdf5(e.to_string()))?;
            if !opts.all_types && !is_text_like_datatype(&datatype) {
                return Ok(None);
            }
            let total_elements = ds.shape().ok().map_or(0, |s| shape_element_count(&s));
            if total_elements > MAX_MATRIX_ELEMENTS {
                emit_matrix_cap_warning(
                    path,
                    archive_path,
                    &format!("{table}.{}", col.name),
                    total_elements,
                    sink,
                );
                return Ok(None);
            }
            let values = read_dataset_text_values(ds, opts.all_types)?;
            let row_count = values.len() as u64;
            emit_text_value_hits(
                path,
                archive_path,
                table,
                &col.name,
                values,
                matcher,
                opts,
                stats,
                cancel,
                sink,
            );
            Ok(Some(row_count))
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn search_dataframe_where(
    path: &Path,
    archive_path: &[String],
    df: &Hdf5DataFrame,
    preds: &[FieldPredicate],
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    let mut per_pred_cols: Vec<Vec<usize>> = Vec::with_capacity(preds.len());
    let mut unique_cols = HashSet::new();

    for pred in preds {
        let mut matched_cols = Vec::new();
        for (idx, col) in df.columns.iter().enumerate() {
            if col_filter.matches_flat(&col.name) && pred.matches_column(&col.name) {
                matched_cols.push(idx);
                unique_cols.insert(idx);
            }
        }
        if matched_cols.is_empty() {
            return Ok(());
        }
        per_pred_cols.push(matched_cols);
    }

    // Projection: materialize only the referenced columns.
    let mut loaded: HashMap<usize, Vec<ColumnCellValue>> =
        HashMap::with_capacity(unique_cols.len());
    let mut max_rows = 0usize;
    for &col_idx in &unique_cols {
        if cancel.load(Ordering::Relaxed) {
            return Ok(());
        }
        let col = &df.columns[col_idx];
        let elems = match &col.source {
            DataFrameColSource::Scalar(ds) => {
                ds.shape().ok().map_or(0, |s| shape_element_count(&s))
            }
            DataFrameColSource::Categorical { categories, codes } => {
                let c1 = categories
                    .shape()
                    .ok()
                    .map_or(0, |s| shape_element_count(&s));
                let c2 = codes.shape().ok().map_or(0, |s| shape_element_count(&s));
                c1.max(c2)
            }
        };
        if elems > MAX_MATRIX_ELEMENTS {
            emit_matrix_cap_warning(
                path,
                archive_path,
                &format!("{}.{}", df.table, col.name),
                elems,
                sink,
            );
            return Ok(());
        }
        let cells = read_df_column_cells(col)?;
        max_rows = max_rows.max(cells.len());
        loaded.insert(col_idx, cells);
    }

    stats.columns_scanned += unique_cols.len();

    for row_idx in 0..max_rows {
        let row_num = row_idx as u64;
        if (row_num & 1023) == 0 && cancel.load(Ordering::Relaxed) {
            break;
        }
        if opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }

        eval_where_row(
            path,
            archive_path,
            &df.table,
            row_num,
            preds,
            &per_pred_cols,
            |col_idx| &df.columns[col_idx].name,
            |col_idx| {
                loaded
                    .get(&col_idx)
                    .and_then(|vals| vals.get(row_idx))
                    .cloned()
                    .unwrap_or(ColumnCellValue::Missing)
            },
            opts,
            stats,
            sink,
        );
        stats.rows_scanned += 1;
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn search_standalone_dataset(
    path: &Path,
    archive_path: &[String],
    ds: &Hdf5Standalone,
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    if let Datatype::Compound(ct) = &ds.datatype {
        return search_compound_dataset(
            path,
            archive_path,
            ds,
            ct.size().get() as usize,
            ct.members(),
            query,
            col_filter,
            opts,
            stats,
            cancel,
            sink,
        );
    }

    let dtype_str = format_datatype_with_shape(&ds.datatype, &ds.shape);
    let total_elements = shape_element_count(&ds.shape);
    let is_numeric_or_other = !is_text_like_datatype(&ds.datatype);

    match query {
        SearchQuery::Pattern(matcher) => {
            if opts.scope.schema && col_filter.matches_flat(SCALAR_VALUE_COLUMN) {
                let spans = matcher.find_spans(SCALAR_VALUE_COLUMN);
                if !spans.is_empty() && !limit_or_cancel(opts, stats, cancel) {
                    stats.schema_matches += 1;
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
                        archive_path: archive_path.to_vec(),
                        table: Some(ds.table.clone()),
                        kind: MatchKind::Schema {
                            column: SCALAR_VALUE_COLUMN.to_owned(),
                            field_path: None,
                            data_type: dtype_str,
                            spans,
                        },
                    });
                }
            }

            if opts.scope.metadata && col_filter.is_empty() && !limit_or_cancel(opts, stats, cancel)
            {
                emit_metadata_entries(
                    path,
                    archive_path,
                    Some(ds.table.as_str()),
                    &ds.meta,
                    matcher,
                    opts,
                    stats,
                    cancel,
                    sink,
                );
            }

            if !opts.scope.values
                || limit_or_cancel(opts, stats, cancel)
                || !col_filter.matches_flat(SCALAR_VALUE_COLUMN)
            {
                return Ok(());
            }

            // Skip dense numeric arrays/matrices by default unless `--all-types` is requested.
            if is_numeric_or_other && !opts.all_types {
                return Ok(());
            }

            if total_elements > MAX_MATRIX_ELEMENTS {
                emit_matrix_cap_warning(path, archive_path, &ds.table, total_elements, sink);
                return Ok(());
            }

            let values = read_dataset_text_values(&ds.dataset, opts.all_types)?;
            let count = values.len() as u64;
            stats.columns_scanned += 1;
            stats.rows_scanned += count;
            emit_text_value_hits(
                path,
                archive_path,
                &ds.table,
                SCALAR_VALUE_COLUMN,
                values,
                matcher,
                opts,
                stats,
                cancel,
                sink,
            );
        }
        SearchQuery::Where(preds) => {
            if !opts.scope.values || preds.is_empty() {
                return Ok(());
            }
            let mut per_pred_cols: Vec<Vec<usize>> = Vec::with_capacity(preds.len());
            for pred in preds {
                if col_filter.matches_flat(SCALAR_VALUE_COLUMN)
                    && pred.matches_column(SCALAR_VALUE_COLUMN)
                {
                    per_pred_cols.push(vec![0]);
                } else {
                    return Ok(());
                }
            }

            if total_elements > MAX_MATRIX_ELEMENTS {
                emit_matrix_cap_warning(path, archive_path, &ds.table, total_elements, sink);
                return Ok(());
            }

            let cells = read_standalone_cells(&ds.dataset, &ds.datatype)?;
            stats.columns_scanned += 1;
            for (row_idx, cell) in cells.into_iter().enumerate() {
                let row_num = row_idx as u64;
                if (row_num & 1023) == 0 && cancel.load(Ordering::Relaxed) {
                    break;
                }
                if opts
                    .max_count
                    .is_some_and(|limit| stats.total_matches() >= limit)
                {
                    break;
                }
                eval_where_row(
                    path,
                    archive_path,
                    &ds.table,
                    row_num,
                    preds,
                    &per_pred_cols,
                    |_| SCALAR_VALUE_COLUMN,
                    |_| cell.clone(),
                    opts,
                    stats,
                    sink,
                );
                stats.rows_scanned += 1;
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn search_compound_dataset(
    path: &Path,
    archive_path: &[String],
    ds: &Hdf5Standalone,
    elem_size: usize,
    members: &[CompoundMember],
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<(), DripError> {
    let total_elements = shape_element_count(&ds.shape);

    match query {
        SearchQuery::Pattern(matcher) => {
            if opts.scope.schema {
                for member in members {
                    if limit_or_cancel(opts, stats, cancel) {
                        return Ok(());
                    }
                    let member_name = String::from_utf8_lossy(member.name().as_bytes());
                    if !col_filter.matches_flat(&member_name) {
                        continue;
                    }
                    let spans = matcher.find_spans(&member_name);
                    if !spans.is_empty() {
                        stats.schema_matches += 1;
                        sink(SearchEvent::Match {
                            path: path.to_path_buf(),
                            archive_path: archive_path.to_vec(),
                            table: Some(ds.table.clone()),
                            kind: MatchKind::Schema {
                                column: member_name.into_owned(),
                                field_path: None,
                                data_type: format_datatype(member.datatype()),
                                spans,
                            },
                        });
                    }
                }
            }

            if opts.scope.metadata && col_filter.is_empty() && !limit_or_cancel(opts, stats, cancel)
            {
                emit_metadata_entries(
                    path,
                    archive_path,
                    Some(ds.table.as_str()),
                    &ds.meta,
                    matcher,
                    opts,
                    stats,
                    cancel,
                    sink,
                );
            }

            if !opts.scope.values || limit_or_cancel(opts, stats, cancel) || elem_size == 0 {
                return Ok(());
            }

            if total_elements > MAX_MATRIX_ELEMENTS {
                emit_matrix_cap_warning(path, archive_path, &ds.table, total_elements, sink);
                return Ok(());
            }

            let mut decodable_indices = Vec::new();
            let mut vlen_cols: Vec<Cow<'_, str>> = Vec::new();
            for (idx, member) in members.iter().enumerate() {
                let member_name = String::from_utf8_lossy(member.name().as_bytes());
                if !col_filter.matches_flat(&member_name)
                    || (!opts.all_types && !is_text_like_datatype(member.datatype()))
                {
                    continue;
                }
                if matches!(member.datatype(), Datatype::VariableLength(_)) {
                    vlen_cols.push(member_name);
                } else {
                    decodable_indices.push(idx);
                }
            }

            if !vlen_cols.is_empty() {
                let vlen_refs: Vec<&str> = vlen_cols.iter().map(Cow::as_ref).collect();
                emit_compound_vlen_warning(path, archive_path, &ds.table, &vlen_refs, sink);
            }

            if decodable_indices.is_empty() {
                return Ok(());
            }

            let raw = ds
                .dataset
                .read_raw()
                .map_err(|e| DripError::Hdf5(e.to_string()))?;
            let row_count = raw.len() / elem_size;
            stats.columns_scanned += decodable_indices.len();

            for row_idx in 0..row_count {
                let row_num = row_idx as u64;
                if (row_num & 1023) == 0 && cancel.load(Ordering::Relaxed) {
                    break;
                }
                if opts
                    .max_count
                    .is_some_and(|limit| stats.total_matches() >= limit)
                {
                    break;
                }
                let record = &raw[row_idx * elem_size..(row_idx + 1) * elem_size];
                for &col_idx in &decodable_indices {
                    if opts
                        .max_count
                        .is_some_and(|limit| stats.total_matches() >= limit)
                    {
                        break;
                    }
                    let member = &members[col_idx];
                    let Some(val) = decode_compound_member_text(record, member, opts.all_types)
                    else {
                        continue;
                    };
                    let spans = matcher.find_spans(&val);
                    if !spans.is_empty() {
                        stats.value_matches += 1;
                        sink(SearchEvent::Match {
                            path: path.to_path_buf(),
                            archive_path: archive_path.to_vec(),
                            table: Some(ds.table.clone()),
                            kind: MatchKind::Value {
                                row: row_num,
                                column: String::from_utf8_lossy(member.name().as_bytes())
                                    .into_owned(),
                                field_path: None,
                                value: val,
                                spans,
                            },
                        });
                    }
                }
                stats.rows_scanned += 1;
            }
        }
        SearchQuery::Where(preds) => {
            if !opts.scope.values || preds.is_empty() || elem_size == 0 {
                return Ok(());
            }
            if total_elements > MAX_MATRIX_ELEMENTS {
                emit_matrix_cap_warning(path, archive_path, &ds.table, total_elements, sink);
                return Ok(());
            }
            let mut per_pred_cols: Vec<Vec<usize>> = Vec::with_capacity(preds.len());
            let mut unique_cols = HashSet::new();
            for pred in preds {
                let mut matched = Vec::new();
                for (idx, member) in members.iter().enumerate() {
                    let member_name = String::from_utf8_lossy(member.name().as_bytes());
                    if col_filter.matches_flat(&member_name) && pred.matches_column(&member_name) {
                        matched.push(idx);
                        unique_cols.insert(idx);
                    }
                }
                if matched.is_empty() {
                    return Ok(());
                }
                per_pred_cols.push(matched);
            }

            let vlen_cols: Vec<Cow<'_, str>> = members
                .iter()
                .enumerate()
                .filter(|(idx, member)| {
                    unique_cols.contains(idx)
                        && matches!(member.datatype(), Datatype::VariableLength(_))
                })
                .map(|(_, member)| String::from_utf8_lossy(member.name().as_bytes()))
                .collect();
            if !vlen_cols.is_empty() {
                let vlen_refs: Vec<&str> = vlen_cols.iter().map(Cow::as_ref).collect();
                emit_compound_vlen_warning(path, archive_path, &ds.table, &vlen_refs, sink);
            }

            let raw = ds
                .dataset
                .read_raw()
                .map_err(|e| DripError::Hdf5(e.to_string()))?;
            let row_count = raw.len() / elem_size;
            stats.columns_scanned += unique_cols.len();
            let member_names: Vec<Cow<'_, str>> = members
                .iter()
                .map(|m| String::from_utf8_lossy(m.name().as_bytes()))
                .collect();

            for row_idx in 0..row_count {
                let row_num = row_idx as u64;
                if (row_num & 1023) == 0 && cancel.load(Ordering::Relaxed) {
                    break;
                }
                if opts
                    .max_count
                    .is_some_and(|limit| stats.total_matches() >= limit)
                {
                    break;
                }
                let record = &raw[row_idx * elem_size..(row_idx + 1) * elem_size];
                eval_where_row(
                    path,
                    archive_path,
                    &ds.table,
                    row_num,
                    preds,
                    &per_pred_cols,
                    |col_idx| member_names[col_idx].as_ref(),
                    |col_idx| decode_compound_member_cell(record, &members[col_idx]),
                    opts,
                    stats,
                    sink,
                );
                stats.rows_scanned += 1;
            }
        }
    }

    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn eval_where_row<'a>(
    path: &Path,
    archive_path: &[String],
    table: &str,
    row_num: u64,
    preds: &[FieldPredicate],
    per_pred_cols: &[Vec<usize>],
    col_name: impl Fn(usize) -> &'a str,
    cell_at: impl Fn(usize) -> ColumnCellValue,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    sink: &mut dyn FnMut(SearchEvent),
) {
    if preds.len() == 1 {
        let pred = &preds[0];
        for &col_idx in &per_pred_cols[0] {
            if opts
                .max_count
                .is_some_and(|limit| stats.total_matches() >= limit)
            {
                break;
            }
            if let Some(val) = match_cell_predicate(pred, &cell_at(col_idx)) {
                stats.value_matches += 1;
                let len = val.len();
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
                    archive_path: archive_path.to_vec(),
                    table: Some(table.to_owned()),
                    kind: MatchKind::Value {
                        row: row_num,
                        column: col_name(col_idx).to_owned(),
                        field_path: None,
                        value: val,
                        spans: vec![MatchSpan { start: 0, end: len }],
                    },
                });
            }
        }
        return;
    }

    let mut row_hits: Vec<(usize, String)> = Vec::new();
    for (pred, pred_cols) in preds.iter().zip(per_pred_cols.iter()) {
        let mut this_pred_hit = false;
        for &col_idx in pred_cols {
            if let Some(val) = match_cell_predicate(pred, &cell_at(col_idx)) {
                this_pred_hit = true;
                row_hits.push((col_idx, val));
            }
        }
        if !this_pred_hit {
            return;
        }
    }

    for (col_idx, val) in row_hits {
        if opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }
        stats.value_matches += 1;
        let len = val.len();
        sink(SearchEvent::Match {
            path: path.to_path_buf(),
            archive_path: archive_path.to_vec(),
            table: Some(table.to_owned()),
            kind: MatchKind::Value {
                row: row_num,
                column: col_name(col_idx).to_owned(),
                field_path: None,
                value: val,
                spans: vec![MatchSpan { start: 0, end: len }],
            },
        });
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_text_value_hits(
    path: &Path,
    archive_path: &[String],
    table: &str,
    column: &str,
    values: Vec<Option<String>>,
    matcher: &Matcher,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) {
    for (row_idx, item) in values.into_iter().enumerate() {
        if (row_idx & 1023) == 0 && cancel.load(Ordering::Relaxed) {
            break;
        }
        if opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }
        let Some(val) = item else {
            continue;
        };
        let spans = matcher.find_spans(&val);
        if !spans.is_empty() {
            stats.value_matches += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                archive_path: archive_path.to_vec(),
                table: Some(table.to_owned()),
                kind: MatchKind::Value {
                    row: row_idx as u64,
                    column: column.to_owned(),
                    field_path: None,
                    value: val,
                    spans,
                },
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_metadata_entries(
    path: &Path,
    archive_path: &[String],
    table: Option<&str>,
    entries: &[(String, String)],
    matcher: &Matcher,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) {
    for (key, value) in entries {
        if cancel.load(Ordering::Relaxed)
            || opts
                .max_count
                .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }
        let key_spans = matcher.find_spans(key);
        let spans = matcher.find_spans(value);
        if !key_spans.is_empty() || !spans.is_empty() {
            stats.metadata_matches += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                archive_path: archive_path.to_vec(),
                table: table.map(str::to_owned),
                kind: MatchKind::Metadata {
                    key: key.clone(),
                    value: value.clone(),
                    key_spans,
                    spans,
                },
            });
        }
    }
}

fn emit_compound_vlen_warning(
    path: &Path,
    archive_path: &[String],
    table: &str,
    cols: &[&str],
    sink: &mut dyn FnMut(SearchEvent),
) {
    sink(SearchEvent::Warning {
        path: path.to_path_buf(),
        archive_path: archive_path.to_vec(),
        code: Some(WarningCode::UnsupportedFormat),
        message: format!(
            "skipped HDF5 compound variable-length member(s) in {table}: {} (embedded vlen decoding is not supported)",
            cols.join(", ")
        ),
    });
}

fn emit_matrix_cap_warning(
    path: &Path,
    archive_path: &[String],
    table: &str,
    elements: u64,
    sink: &mut dyn FnMut(SearchEvent),
) {
    sink(SearchEvent::Warning {
        path: path.to_path_buf(),
        archive_path: archive_path.to_vec(),
        code: None,
        message: format!(
            "skipped matrix dataset `{table}` ({elements} elements exceeds {MAX_MATRIX_ELEMENTS} safety limit)"
        ),
    });
}

fn match_cell_predicate(pred: &FieldPredicate, cell: &ColumnCellValue) -> Option<String> {
    match cell {
        ColumnCellValue::Text(s) => pred.matches_text_cell(s).then(|| s.clone()),
        ColumnCellValue::Int(v) => pred.matches_i64(*v).then(|| v.to_string()),
        ColumnCellValue::UInt(v) => pred.matches_u64(*v).then(|| v.to_string()),
        ColumnCellValue::Float32(v) => (v.is_finite()
            && pred.value_f64().is_some_and(|t| *v == t as f32))
        .then(|| v.to_string()),
        ColumnCellValue::Float(v) => {
            (v.is_finite() && pred.value_f64() == Some(*v)).then(|| v.to_string())
        }
        ColumnCellValue::Missing => None,
    }
}

fn read_df_column_cells(col: &DataFrameColumn) -> Result<Vec<ColumnCellValue>, DripError> {
    match &col.source {
        DataFrameColSource::Scalar(ds) => {
            let datatype = ds.datatype().map_err(|e| DripError::Hdf5(e.to_string()))?;
            read_standalone_cells(ds, &datatype)
        }
        DataFrameColSource::Categorical { categories, codes } => {
            let cat_strs = read_dataset_text_values(categories, true)?;
            let code_vals = read_codes_i64(codes)?;
            Ok(code_vals
                .into_iter()
                .map(|code| {
                    if code < 0 {
                        ColumnCellValue::Missing
                    } else if let Some(Some(label)) =
                        usize::try_from(code).ok().and_then(|i| cat_strs.get(i))
                    {
                        ColumnCellValue::Text(label.clone())
                    } else {
                        ColumnCellValue::Missing
                    }
                })
                .collect())
        }
    }
}

fn limit_or_cancel(opts: &FileSearchOptions, stats: &FileStats, cancel: &AtomicBool) -> bool {
    cancel.load(Ordering::Relaxed)
        || opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
}

/// Preview the first rows of tabular datasets (AnnData DataFrames, 1D Compound, 1D scalar) in an HDF5 file.
pub(crate) fn head_hdf5_cancellable(
    path: &Path,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    head_hdf5_path(path, opts, cancel)
}

pub(crate) fn head_hdf5_path(
    fs_path: &Path,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    if cancel.load(Ordering::Relaxed) {
        return Ok(Vec::new());
    }
    let file = File::open(fs_path).map_err(|e| DripError::Hdf5(e.to_string()))?;
    head_hdf5_file(&file, opts, cancel)
}

pub(crate) fn head_hdf5_bytes(
    bytes: Vec<u8>,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    if cancel.load(Ordering::Relaxed) {
        return Ok(Vec::new());
    }
    let file = File::from_bytes(bytes).map_err(|e| DripError::Hdf5(e.to_string()))?;
    head_hdf5_file(&file, opts, cancel)
}

fn format_hdf5_head_cell(cell: &ColumnCellValue) -> Option<String> {
    match cell {
        ColumnCellValue::Text(s) => Some(s.clone()),
        ColumnCellValue::Int(v) => Some(v.to_string()),
        ColumnCellValue::UInt(v) => Some(v.to_string()),
        ColumnCellValue::Float32(v) => v.is_finite().then(|| v.to_string()),
        ColumnCellValue::Float(v) => v.is_finite().then(|| v.to_string()),
        ColumnCellValue::Missing => None,
    }
}

fn head_hdf5_file(
    file: &File,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    let mut discovered = DiscoveredHdf5::default();
    let root = file.root();
    discover_group(&root, "", 0, cancel, &mut discovered)?;

    let mut out = Vec::new();

    for df in &discovered.dataframes {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        if !opts.table_filter.matches_named(&df.table) || df.columns.is_empty() {
            continue;
        }
        let col_refs: Vec<&str> = df.columns.iter().map(|c| c.name.as_str()).collect();
        let (selected, columns_truncated) =
            crate::head::select_head_columns(&col_refs, None, &opts.col_filter, opts.max_columns);
        if selected.is_empty() && columns_truncated.is_none() {
            continue;
        }

        let total_rows = df.columns.first().and_then(|c| match &c.source {
            DataFrameColSource::Scalar(ds) => ds.shape().ok().and_then(|s| s.first().copied()),
            DataFrameColSource::Categorical { codes, .. } => {
                codes.shape().ok().and_then(|s| s.first().copied())
            }
        });

        let mut col_data: Vec<(String, Vec<ColumnCellValue>)> = Vec::with_capacity(selected.len());
        let mut max_len = 0usize;
        for &col_idx in &selected {
            let col = &df.columns[col_idx];
            let shape_ok = match &col.source {
                DataFrameColSource::Scalar(ds) => ds
                    .shape()
                    .ok()
                    .is_some_and(|s| shape_element_count(&s) <= MAX_MATRIX_ELEMENTS),
                DataFrameColSource::Categorical { categories, codes } => {
                    categories
                        .shape()
                        .ok()
                        .is_some_and(|s| shape_element_count(&s) <= MAX_MATRIX_ELEMENTS)
                        && codes
                            .shape()
                            .ok()
                            .is_some_and(|s| shape_element_count(&s) <= MAX_MATRIX_ELEMENTS)
                }
            };
            let vals = if shape_ok && opts.rows > 0 {
                read_df_column_cells(col).unwrap_or_default()
            } else {
                Vec::new()
            };
            max_len = max_len.max(vals.len());
            col_data.push((col.name.clone(), vals));
        }

        let columns: Vec<String> = col_data.iter().map(|(n, _)| n.clone()).collect();
        let take = opts.rows.min(max_len);
        let mut rows = Vec::with_capacity(take);
        for row_idx in 0..take {
            let row = col_data
                .iter()
                .map(|(_, vals)| vals.get(row_idx).and_then(format_hdf5_head_cell))
                .collect();
            rows.push(row);
        }
        let has_more_rows = total_rows.map_or(max_len > opts.rows, |t| (rows.len() as u64) < t);

        out.push(crate::head::HeadTable {
            name: Some(df.table.clone()),
            object_type: Some("group".to_owned()),
            total_rows,
            columns,
            columns_truncated,
            rows,
            has_more_rows,
        });
    }

    for st in &discovered.standalones {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        if !opts.table_filter.matches_named(&st.table) || st.shape.len() != 1 {
            continue;
        }
        let total = st.shape[0];
        if total > MAX_MATRIX_ELEMENTS {
            continue;
        }

        if let Datatype::Compound(ct) = &st.datatype {
            let record_size = ct.size().get() as usize;
            let members = ct.members();
            if record_size == 0 || members.is_empty() {
                continue;
            }
            let member_names: Vec<Cow<'_, str>> = members
                .iter()
                .map(|m| String::from_utf8_lossy(m.name().as_bytes()))
                .collect();
            let member_refs: Vec<&str> = member_names.iter().map(Cow::as_ref).collect();
            let (selected, columns_truncated) = crate::head::select_head_columns(
                &member_refs,
                None,
                &opts.col_filter,
                opts.max_columns,
            );
            if selected.is_empty() && columns_truncated.is_none() {
                continue;
            }
            let columns: Vec<String> = selected
                .iter()
                .map(|&i| member_names[i].clone().into_owned())
                .collect();
            let mut rows = Vec::new();
            if opts.rows > 0
                && !selected.is_empty()
                && let Ok(raw) = st.dataset.read_raw()
            {
                for record in raw.chunks_exact(record_size).take(opts.rows) {
                    let row = selected
                        .iter()
                        .map(|&m_idx| {
                            let cell = decode_compound_member_cell(record, &members[m_idx]);
                            format_hdf5_head_cell(&cell)
                        })
                        .collect();
                    rows.push(row);
                }
            }
            let has_more_rows = (rows.len() as u64) < total;
            out.push(crate::head::HeadTable {
                name: Some(st.table.clone()),
                object_type: Some("dataset".to_owned()),
                total_rows: Some(total),
                columns,
                columns_truncated,
                rows,
                has_more_rows,
            });
        } else if opts.col_filter.matches_flat(SCALAR_VALUE_COLUMN) {
            let mut rows = Vec::new();
            if opts.rows > 0
                && let Ok(cells) = read_standalone_cells(&st.dataset, &st.datatype)
            {
                for cell in cells.iter().take(opts.rows) {
                    rows.push(vec![format_hdf5_head_cell(cell)]);
                }
            }
            let has_more_rows = (rows.len() as u64) < total;
            out.push(crate::head::HeadTable {
                name: Some(st.table.clone()),
                object_type: Some("dataset".to_owned()),
                total_rows: Some(total),
                columns: vec![SCALAR_VALUE_COLUMN.to_owned()],
                columns_truncated: None,
                rows,
                has_more_rows,
            });
        }
    }

    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matcher::MatcherOptions;

    #[test]
    fn match_cell_predicate_preserves_f32_and_i64_precision() {
        let f32_pred = FieldPredicate::parse("x:1.5", MatcherOptions::default()).unwrap();
        assert_eq!(
            match_cell_predicate(&f32_pred, &ColumnCellValue::Float32(1.5)),
            Some("1.5".to_owned())
        );

        let f32_01 = FieldPredicate::parse("x:0.1", MatcherOptions::default()).unwrap();
        assert_eq!(
            match_cell_predicate(&f32_01, &ColumnCellValue::Float32(0.1_f32)),
            Some("0.1".to_owned())
        );

        let id_pred =
            FieldPredicate::parse("id:9007199254740992", MatcherOptions::default()).unwrap();
        assert_eq!(
            match_cell_predicate(&id_pred, &ColumnCellValue::Int(9_007_199_254_740_992)),
            Some("9007199254740992".to_owned())
        );
        assert_eq!(
            match_cell_predicate(&id_pred, &ColumnCellValue::Int(9_007_199_254_740_993)),
            None
        );
    }
}
