use std::collections::HashSet;
use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowDictionaryKeyType, Decimal128Type, Decimal256Type, Float32Type, Float64Type, Int8Type,
    Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type, UInt32Type, UInt64Type,
};
use arrow_array::{Array, DictionaryArray, RecordBatch};
use arrow_schema::{DataType, Schema};

use crate::matcher::{ColumnFilter, FieldPredicate};
use crate::model::{MatchKind, MatchSpan, SearchEvent};

use super::{
    ArrowScanOptions, DictKeyIndex, format_full_column_path, is_nested_container, join_field_path,
    scalar_text_at,
};

// --- Typed `column:value` (`--where`) predicate matching ---

/// Return `true` if `top_name` or any reachable nested leaf under `dt` satisfies `pred`.
pub fn predicate_matches_field(pred: &FieldPredicate, top_name: &str, dt: &DataType) -> bool {
    let filter = ColumnFilter::default();
    let mut truncated = false;
    WherePlan::build_root(
        dt,
        top_name,
        &filter,
        pred,
        ArrowScanOptions::new(false, false, usize::MAX),
        &mut truncated,
    )
    .is_some()
}

/// Select top-level Arrow column indices needed to evaluate all `predicates` (`AND` semantics).
///
/// Returns `None` if ANY predicate has zero matching compatible columns in `schema`
/// (enabling instant footer-only file skipping).
pub fn select_where_column_indices(
    schema: &Schema,
    predicates: &[FieldPredicate],
    column_filter: &[String],
) -> Option<Vec<usize>> {
    let filter = ColumnFilter::new(column_filter, &[]).unwrap_or_default();
    let mut truncated = false;
    select_where_column_indices_filtered(
        schema,
        predicates,
        &filter,
        ArrowScanOptions::new(false, false, usize::MAX),
        &mut truncated,
    )
}

pub(crate) fn select_where_column_indices_filtered(
    schema: &Schema,
    predicates: &[FieldPredicate],
    col_filter: &ColumnFilter,
    scan: ArrowScanOptions,
    depth_truncated: &mut bool,
) -> Option<Vec<usize>> {
    if predicates.is_empty() {
        return Some(Vec::new());
    }

    let mut needed = vec![false; schema.fields().len()];
    for pred in predicates {
        let mut pred_matched_any = false;
        for (idx, field) in schema.fields().iter().enumerate() {
            if WherePlan::build_root(
                field.data_type(),
                field.name(),
                col_filter,
                pred,
                scan,
                depth_truncated,
            )
            .is_some()
            {
                needed[idx] = true;
                pred_matched_any = true;
            }
        }
        if !pred_matched_any {
            return None;
        }
    }

    Some(
        needed
            .into_iter()
            .enumerate()
            .filter_map(|(idx, keep)| keep.then_some(idx))
            .collect(),
    )
}

#[derive(Clone)]
struct WhereHit {
    row_in_batch: usize,
    column: String,
    field_path: Option<String>,
    value: String,
}

pub(crate) enum WherePlan {
    Leaf {
        field_path: Option<String>,
    },
    Struct(Vec<(usize, WherePlan)>),
    List(Box<WherePlan>),
    LargeList(Box<WherePlan>),
    FixedSizeList(Box<WherePlan>),
    ListView(Box<WherePlan>),
    LargeListView(Box<WherePlan>),
    Map {
        key: Option<Box<WherePlan>>,
        value: Option<Box<WherePlan>>,
    },
}

impl WherePlan {
    pub(crate) fn build_root(
        dt: &DataType,
        top_column: &str,
        col_filter: &ColumnFilter,
        pred: &FieldPredicate,
        scan: ArrowScanOptions,
        depth_truncated: &mut bool,
    ) -> Option<Self> {
        let top_allowed = col_filter.matches_path(top_column);
        if !is_nested_container(dt) {
            if !top_allowed {
                return None;
            }
            return (pred.matches_column(top_column)
                && pred.is_compatible_scalar_type_with_binary(dt, scan.binary_as_utf8))
            .then_some(Self::Leaf { field_path: None });
        }
        if !col_filter.may_match_container(top_column) {
            return None;
        }
        Self::build(
            dt,
            top_column,
            "",
            col_filter,
            top_allowed,
            pred,
            scan,
            0,
            depth_truncated,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn build(
        dt: &DataType,
        top_column: &str,
        prefix: &str,
        col_filter: &ColumnFilter,
        inherited: bool,
        pred: &FieldPredicate,
        scan: ArrowScanOptions,
        depth: usize,
        depth_truncated: &mut bool,
    ) -> Option<Self> {
        let full_path = format_full_column_path(top_column, (!prefix.is_empty()).then_some(prefix));
        if inherited
            && pred.matches_column(&full_path)
            && pred.is_compatible_scalar_type_with_binary(dt, scan.binary_as_utf8)
        {
            return Some(Self::Leaf {
                field_path: (!prefix.is_empty()).then(|| prefix.to_owned()),
            });
        }
        match dt {
            DataType::Struct(fields) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let children: Vec<(usize, WherePlan)> = fields
                    .iter()
                    .enumerate()
                    .filter_map(|(idx, f)| {
                        let child_path = join_field_path(prefix, f.name());
                        let full = format_full_column_path(top_column, Some(&child_path));
                        let child_allowed = inherited || col_filter.matches_path(&full);
                        Self::build(
                            f.data_type(),
                            top_column,
                            &child_path,
                            col_filter,
                            child_allowed,
                            pred,
                            scan,
                            depth + 1,
                            depth_truncated,
                        )
                        .map(|p| (idx, p))
                    })
                    .collect();
                (!children.is_empty()).then_some(Self::Struct(children))
            }
            DataType::List(f) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let child_path = join_field_path(prefix, "[]");
                let full = format_full_column_path(top_column, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full);
                Self::build(
                    f.data_type(),
                    top_column,
                    &child_path,
                    col_filter,
                    child_allowed,
                    pred,
                    scan,
                    depth + 1,
                    depth_truncated,
                )
                .map(|p| Self::List(Box::new(p)))
            }
            DataType::LargeList(f) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let child_path = join_field_path(prefix, "[]");
                let full = format_full_column_path(top_column, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full);
                Self::build(
                    f.data_type(),
                    top_column,
                    &child_path,
                    col_filter,
                    child_allowed,
                    pred,
                    scan,
                    depth + 1,
                    depth_truncated,
                )
                .map(|p| Self::LargeList(Box::new(p)))
            }
            DataType::FixedSizeList(f, _) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let child_path = join_field_path(prefix, "[]");
                let full = format_full_column_path(top_column, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full);
                Self::build(
                    f.data_type(),
                    top_column,
                    &child_path,
                    col_filter,
                    child_allowed,
                    pred,
                    scan,
                    depth + 1,
                    depth_truncated,
                )
                .map(|p| Self::FixedSizeList(Box::new(p)))
            }
            DataType::ListView(f) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let child_path = join_field_path(prefix, "[]");
                let full = format_full_column_path(top_column, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full);
                Self::build(
                    f.data_type(),
                    top_column,
                    &child_path,
                    col_filter,
                    child_allowed,
                    pred,
                    scan,
                    depth + 1,
                    depth_truncated,
                )
                .map(|p| Self::ListView(Box::new(p)))
            }
            DataType::LargeListView(f) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let child_path = join_field_path(prefix, "[]");
                let full = format_full_column_path(top_column, Some(&child_path));
                let child_allowed = inherited || col_filter.matches_path(&full);
                Self::build(
                    f.data_type(),
                    top_column,
                    &child_path,
                    col_filter,
                    child_allowed,
                    pred,
                    scan,
                    depth + 1,
                    depth_truncated,
                )
                .map(|p| Self::LargeListView(Box::new(p)))
            }
            DataType::Map(entries_field, _) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let DataType::Struct(fields) = entries_field.data_type() else {
                    return None;
                };
                let key = fields.first().and_then(|f| {
                    let key_path = join_field_path(prefix, "[].key");
                    let full = format_full_column_path(top_column, Some(&key_path));
                    let key_allowed = inherited || col_filter.matches_path(&full);
                    Self::build(
                        f.data_type(),
                        top_column,
                        &key_path,
                        col_filter,
                        key_allowed,
                        pred,
                        scan,
                        depth + 1,
                        depth_truncated,
                    )
                    .map(Box::new)
                });
                let value = fields.get(1).and_then(|f| {
                    let val_path = join_field_path(prefix, "[].value");
                    let full = format_full_column_path(top_column, Some(&val_path));
                    let val_allowed = inherited || col_filter.matches_path(&full);
                    Self::build(
                        f.data_type(),
                        top_column,
                        &val_path,
                        col_filter,
                        val_allowed,
                        pred,
                        scan,
                        depth + 1,
                        depth_truncated,
                    )
                    .map(Box::new)
                });
                (key.is_some() || value.is_some()).then_some(Self::Map { key, value })
            }
            _ => None,
        }
    }
}

/// Search `batch` using typed `column:value` predicates (`AND` semantics across multiple predicates).
pub fn search_record_batch_where(
    path: &Path,
    batch: &RecordBatch,
    row_offset: u64,
    predicates: &[FieldPredicate],
    column_filter: &[String],
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let filter = ColumnFilter::new(column_filter, &[]).unwrap_or_default();
    let mut truncated = false;
    search_record_batch_where_filtered(
        path,
        None,
        batch,
        row_offset,
        predicates,
        &filter,
        ArrowScanOptions::new(false, false, usize::MAX),
        &mut truncated,
        remaining,
        sink,
    )
}

pub(crate) struct BatchWherePlan {
    pred_plans: Vec<Vec<(usize, String, WherePlan)>>,
    binary_as_utf8: bool,
}

impl BatchWherePlan {
    pub(crate) fn build(
        schema: &Schema,
        predicates: &[FieldPredicate],
        col_filter: &ColumnFilter,
        scan: ArrowScanOptions,
        depth_truncated: &mut bool,
    ) -> Self {
        let mut pred_plans = Vec::with_capacity(predicates.len());
        for pred in predicates {
            let mut cols = Vec::new();
            for (col_idx, field) in schema.fields().iter().enumerate() {
                if let Some(plan) = WherePlan::build_root(
                    field.data_type(),
                    field.name(),
                    col_filter,
                    pred,
                    scan,
                    depth_truncated,
                ) {
                    cols.push((col_idx, field.name().clone(), plan));
                }
            }
            pred_plans.push(cols);
        }
        Self {
            pred_plans,
            binary_as_utf8: scan.binary_as_utf8,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn search_record_batch_where_filtered(
    path: &Path,
    table: Option<&str>,
    batch: &RecordBatch,
    row_offset: u64,
    predicates: &[FieldPredicate],
    col_filter: &ColumnFilter,
    scan: ArrowScanOptions,
    depth_truncated: &mut bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    if predicates.is_empty() || remaining == Some(0) {
        return 0;
    }
    let schema = batch.schema();
    let plan = BatchWherePlan::build(
        schema.as_ref(),
        predicates,
        col_filter,
        scan,
        depth_truncated,
    );
    search_record_batch_where_with_plan(
        path, table, batch, row_offset, predicates, &plan, remaining, sink,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn search_record_batch_where_with_plan(
    path: &Path,
    table: Option<&str>,
    batch: &RecordBatch,
    row_offset: u64,
    predicates: &[FieldPredicate],
    batch_plan: &BatchWherePlan,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    if predicates.is_empty() || remaining == Some(0) {
        return 0;
    }

    if predicates.len() == 1 {
        let mut emitted = 0u64;
        let pred = &predicates[0];
        for (col_idx, col_name, plan) in &batch_plan.pred_plans[0] {
            if let Some(limit) = remaining
                && emitted >= limit
            {
                break;
            }
            scan_where_column(
                col_name,
                batch.column(*col_idx).as_ref(),
                plan,
                pred,
                batch_plan.binary_as_utf8,
                &mut |row_in_batch, field_path, val| {
                    if let Some(limit) = remaining
                        && emitted >= limit
                    {
                        return false;
                    }
                    emitted += 1;
                    let len = val.len();
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
                        archive_path: Vec::new(),
                        table: table.map(str::to_owned),
                        kind: MatchKind::Value {
                            row: row_offset + row_in_batch as u64,
                            column: col_name.clone(),
                            field_path,
                            value: val,
                            spans: vec![MatchSpan { start: 0, end: len }],
                        },
                    });
                    true
                },
            );
        }
        return emitted;
    }

    // Multiple `--where` clauses: all predicates must match on the same row.
    let mut per_pred_hits: Vec<Vec<WhereHit>> = Vec::with_capacity(predicates.len());
    let mut common_rows: Option<HashSet<usize>> = None;

    for (pred, col_plans) in predicates.iter().zip(&batch_plan.pred_plans) {
        let mut hits = Vec::new();
        let mut rows_set = HashSet::new();
        for (col_idx, col_name, plan) in col_plans {
            scan_where_column(
                col_name,
                batch.column(*col_idx).as_ref(),
                plan,
                pred,
                batch_plan.binary_as_utf8,
                &mut |row_in_batch, field_path, val| {
                    if let Some(allowed) = &common_rows
                        && !allowed.contains(&row_in_batch)
                    {
                        return true;
                    }
                    rows_set.insert(row_in_batch);
                    hits.push(WhereHit {
                        row_in_batch,
                        column: col_name.clone(),
                        field_path,
                        value: val,
                    });
                    true
                },
            );
        }
        if rows_set.is_empty() {
            return 0;
        }
        common_rows = Some(match common_rows {
            None => rows_set,
            Some(prev) => prev.intersection(&rows_set).copied().collect(),
        });
        if common_rows.as_ref().is_some_and(HashSet::is_empty) {
            return 0;
        }
        per_pred_hits.push(hits);
    }

    let surviving = common_rows.unwrap_or_default();
    let mut combined: Vec<WhereHit> = per_pred_hits
        .into_iter()
        .flatten()
        .filter(|h| surviving.contains(&h.row_in_batch))
        .collect();
    combined.sort_by_key(|h| h.row_in_batch);

    let mut emitted = 0u64;
    for hit in combined {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        emitted += 1;
        let len = hit.value.len();
        sink(SearchEvent::Match {
            path: path.to_path_buf(),
            archive_path: Vec::new(),
            table: table.map(str::to_owned),
            kind: MatchKind::Value {
                row: row_offset + hit.row_in_batch as u64,
                column: hit.column,
                field_path: hit.field_path,
                value: hit.value,
                spans: vec![MatchSpan { start: 0, end: len }],
            },
        });
    }
    emitted
}

fn scan_where_column(
    _top_column: &str,
    array: &dyn Array,
    plan: &WherePlan,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
    on_hit: &mut dyn FnMut(usize, Option<String>, String) -> bool,
) {
    if let WherePlan::Leaf { field_path } = plan {
        scan_where_scalar_array(array, field_path.as_deref(), pred, binary_as_utf8, on_hit);
        return;
    }
    for row_idx in 0..array.len() {
        if !visit_where_nested(row_idx, array, row_idx, plan, pred, binary_as_utf8, on_hit) {
            break;
        }
    }
}

fn visit_where_nested(
    row_in_batch: usize,
    array: &dyn Array,
    idx: usize,
    plan: &WherePlan,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
    on_hit: &mut dyn FnMut(usize, Option<String>, String) -> bool,
) -> bool {
    if !array.is_valid(idx) {
        return true;
    }
    match plan {
        WherePlan::Leaf { field_path } => {
            if let Some(val) = match_where_scalar_at(array, idx, pred, binary_as_utf8) {
                return on_hit(row_in_batch, field_path.clone(), val);
            }
            true
        }
        WherePlan::Struct(children) => {
            let struct_arr = array.as_struct();
            for (child_idx, child_plan) in children {
                if !visit_where_nested(
                    row_in_batch,
                    struct_arr.column(*child_idx).as_ref(),
                    idx,
                    child_plan,
                    pred,
                    binary_as_utf8,
                    on_hit,
                ) {
                    return false;
                }
            }
            true
        }
        WherePlan::List(inner) => {
            let list_arr = array.as_list::<i32>();
            let offsets = list_arr.offsets();
            visit_where_slice(
                row_in_batch,
                list_arr.values().as_ref(),
                offsets[idx] as usize,
                offsets[idx + 1] as usize,
                inner,
                pred,
                binary_as_utf8,
                on_hit,
            )
        }
        WherePlan::LargeList(inner) => {
            let list_arr = array.as_list::<i64>();
            let offsets = list_arr.offsets();
            visit_where_slice(
                row_in_batch,
                list_arr.values().as_ref(),
                offsets[idx] as usize,
                offsets[idx + 1] as usize,
                inner,
                pred,
                binary_as_utf8,
                on_hit,
            )
        }
        WherePlan::FixedSizeList(inner) => {
            let list_arr = array.as_fixed_size_list();
            let len = list_arr.value_length() as usize;
            let start = idx * len;
            visit_where_slice(
                row_in_batch,
                list_arr.values().as_ref(),
                start,
                start + len,
                inner,
                pred,
                binary_as_utf8,
                on_hit,
            )
        }
        WherePlan::ListView(inner) => {
            let list_arr = array.as_list_view::<i32>();
            let start = list_arr.offsets()[idx] as usize;
            let size = list_arr.sizes()[idx] as usize;
            visit_where_slice(
                row_in_batch,
                list_arr.values().as_ref(),
                start,
                start + size,
                inner,
                pred,
                binary_as_utf8,
                on_hit,
            )
        }
        WherePlan::LargeListView(inner) => {
            let list_arr = array.as_list_view::<i64>();
            let start = list_arr.offsets()[idx] as usize;
            let size = list_arr.sizes()[idx] as usize;
            visit_where_slice(
                row_in_batch,
                list_arr.values().as_ref(),
                start,
                start + size,
                inner,
                pred,
                binary_as_utf8,
                on_hit,
            )
        }
        WherePlan::Map { key, value } => {
            let map_arr = array.as_map();
            let offsets = map_arr.offsets();
            let start = offsets[idx] as usize;
            let end = offsets[idx + 1] as usize;
            if let Some(kp) = key
                && !visit_where_slice(
                    row_in_batch,
                    map_arr.keys().as_ref(),
                    start,
                    end,
                    kp,
                    pred,
                    binary_as_utf8,
                    on_hit,
                )
            {
                return false;
            }
            if let Some(vp) = value
                && !visit_where_slice(
                    row_in_batch,
                    map_arr.values().as_ref(),
                    start,
                    end,
                    vp,
                    pred,
                    binary_as_utf8,
                    on_hit,
                )
            {
                return false;
            }
            true
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn visit_where_slice(
    row_in_batch: usize,
    values: &dyn Array,
    start: usize,
    end: usize,
    plan: &WherePlan,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
    on_hit: &mut dyn FnMut(usize, Option<String>, String) -> bool,
) -> bool {
    for elem_idx in start..end {
        if !visit_where_nested(
            row_in_batch,
            values,
            elem_idx,
            plan,
            pred,
            binary_as_utf8,
            on_hit,
        ) {
            return false;
        }
    }
    true
}

fn scan_where_scalar_array(
    array: &dyn Array,
    field_path: Option<&str>,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
    on_hit: &mut dyn FnMut(usize, Option<String>, String) -> bool,
) {
    let owned_fp = field_path.map(str::to_owned);
    match array.data_type() {
        DataType::Utf8 => {
            let arr = array.as_string::<i32>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    let s = arr.value(i);
                    if pred.matches_str(s) && !on_hit(i, owned_fp.clone(), s.to_owned()) {
                        break;
                    }
                }
            }
        }
        DataType::LargeUtf8 => {
            let arr = array.as_string::<i64>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    let s = arr.value(i);
                    if pred.matches_str(s) && !on_hit(i, owned_fp.clone(), s.to_owned()) {
                        break;
                    }
                }
            }
        }
        DataType::Utf8View => {
            let arr = array.as_string_view();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    let s = arr.value(i);
                    if pred.matches_str(s) && !on_hit(i, owned_fp.clone(), s.to_owned()) {
                        break;
                    }
                }
            }
        }
        DataType::Binary if binary_as_utf8 => {
            let arr = array.as_binary::<i32>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && let Ok(s) = std::str::from_utf8(arr.value(i))
                    && pred.matches_str(s)
                    && !on_hit(i, owned_fp.clone(), s.to_owned())
                {
                    break;
                }
            }
        }
        DataType::LargeBinary if binary_as_utf8 => {
            let arr = array.as_binary::<i64>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && let Ok(s) = std::str::from_utf8(arr.value(i))
                    && pred.matches_str(s)
                    && !on_hit(i, owned_fp.clone(), s.to_owned())
                {
                    break;
                }
            }
        }
        DataType::BinaryView if binary_as_utf8 => {
            let arr = array.as_binary_view();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && let Ok(s) = std::str::from_utf8(arr.value(i))
                    && pred.matches_str(s)
                    && !on_hit(i, owned_fp.clone(), s.to_owned())
                {
                    break;
                }
            }
        }
        DataType::FixedSizeBinary(_) if binary_as_utf8 => {
            let arr = array.as_fixed_size_binary();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && let Ok(s) = std::str::from_utf8(arr.value(i))
                    && pred.matches_str(s)
                    && !on_hit(i, owned_fp.clone(), s.to_owned())
                {
                    break;
                }
            }
        }
        DataType::Dictionary(key_type, _) => match key_type.as_ref() {
            DataType::Int8 => scan_where_dict(
                array.as_dictionary::<Int8Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::Int16 => scan_where_dict(
                array.as_dictionary::<Int16Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::Int32 => scan_where_dict(
                array.as_dictionary::<Int32Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::Int64 => scan_where_dict(
                array.as_dictionary::<Int64Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::UInt8 => scan_where_dict(
                array.as_dictionary::<UInt8Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::UInt16 => scan_where_dict(
                array.as_dictionary::<UInt16Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::UInt32 => scan_where_dict(
                array.as_dictionary::<UInt32Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            DataType::UInt64 => scan_where_dict(
                array.as_dictionary::<UInt64Type>(),
                owned_fp,
                pred,
                binary_as_utf8,
                on_hit,
            ),
            _ => {}
        },
        DataType::Int8 => {
            let Some(target) = pred.value_i64().and_then(|v| i8::try_from(v).ok()) else {
                return;
            };
            let arr = array.as_primitive::<Int8Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && arr.value(i) == target
                    && !on_hit(i, owned_fp.clone(), target.to_string())
                {
                    break;
                }
            }
        }
        DataType::Int16 => {
            let Some(target) = pred.value_i64().and_then(|v| i16::try_from(v).ok()) else {
                return;
            };
            let arr = array.as_primitive::<Int16Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && arr.value(i) == target
                    && !on_hit(i, owned_fp.clone(), target.to_string())
                {
                    break;
                }
            }
        }
        DataType::Int32 => {
            let Some(target) = pred.value_i64().and_then(|v| i32::try_from(v).ok()) else {
                return;
            };
            let arr = array.as_primitive::<Int32Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && arr.value(i) == target
                    && !on_hit(i, owned_fp.clone(), target.to_string())
                {
                    break;
                }
            }
        }
        DataType::Int64 => {
            let Some(target) = pred.value_i64() else {
                return;
            };
            let arr = array.as_primitive::<Int64Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && arr.value(i) == target
                    && !on_hit(i, owned_fp.clone(), target.to_string())
                {
                    break;
                }
            }
        }
        DataType::UInt8 => {
            let Some(target) = pred.value_u64().and_then(|v| u8::try_from(v).ok()) else {
                return;
            };
            let arr = array.as_primitive::<UInt8Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && arr.value(i) == target
                    && !on_hit(i, owned_fp.clone(), target.to_string())
                {
                    break;
                }
            }
        }
        DataType::UInt16 => {
            let Some(target) = pred.value_u64().and_then(|v| u16::try_from(v).ok()) else {
                return;
            };
            let arr = array.as_primitive::<UInt16Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && arr.value(i) == target
                    && !on_hit(i, owned_fp.clone(), target.to_string())
                {
                    break;
                }
            }
        }
        DataType::UInt32 => {
            let Some(target) = pred.value_u64().and_then(|v| u32::try_from(v).ok()) else {
                return;
            };
            let arr = array.as_primitive::<UInt32Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && arr.value(i) == target
                    && !on_hit(i, owned_fp.clone(), target.to_string())
                {
                    break;
                }
            }
        }
        DataType::UInt64 => {
            let Some(target) = pred.value_u64() else {
                return;
            };
            let arr = array.as_primitive::<UInt64Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && arr.value(i) == target
                    && !on_hit(i, owned_fp.clone(), target.to_string())
                {
                    break;
                }
            }
        }
        DataType::Float32 => {
            let Some(target) = pred.value_f64().map(|v| v as f32).filter(|t| t.is_finite()) else {
                return;
            };
            let arr = array.as_primitive::<Float32Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && arr.value(i) == target
                    && !on_hit(i, owned_fp.clone(), arr.value(i).to_string())
                {
                    break;
                }
            }
        }
        DataType::Float64 => {
            let Some(target) = pred.value_f64() else {
                return;
            };
            let arr = array.as_primitive::<Float64Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && arr.value(i) == target
                    && !on_hit(i, owned_fp.clone(), arr.value(i).to_string())
                {
                    break;
                }
            }
        }
        DataType::Decimal128(_, _) => {
            let arr = array.as_primitive::<Decimal128Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    let s = arr.value_as_string(i);
                    if pred.matches_text_cell(&s) && !on_hit(i, owned_fp.clone(), s) {
                        break;
                    }
                }
            }
        }
        DataType::Decimal256(_, _) => {
            let arr = array.as_primitive::<Decimal256Type>();
            for i in 0..arr.len() {
                if arr.is_valid(i) {
                    let s = arr.value_as_string(i);
                    if pred.matches_text_cell(&s) && !on_hit(i, owned_fp.clone(), s) {
                        break;
                    }
                }
            }
        }
        DataType::Boolean => {
            let Some(target) = pred.value_bool() else {
                return;
            };
            let arr = array.as_boolean();
            for i in 0..arr.len() {
                if arr.is_valid(i)
                    && arr.value(i) == target
                    && !on_hit(i, owned_fp.clone(), target.to_string())
                {
                    break;
                }
            }
        }
        _ => {}
    }
}

fn scan_where_dict<K>(
    dict: &DictionaryArray<K>,
    field_path: Option<String>,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
    on_hit: &mut dyn FnMut(usize, Option<String>, String) -> bool,
) where
    K: ArrowDictionaryKeyType,
    K::Native: DictKeyIndex,
{
    let values = dict.values();
    let hits: Vec<Option<&str>> = match values.data_type() {
        DataType::Utf8 => {
            let arr = values.as_string::<i32>();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i)
                        .then(|| arr.value(i))
                        .filter(|s| pred.matches_str(s))
                })
                .collect()
        }
        DataType::LargeUtf8 => {
            let arr = values.as_string::<i64>();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i)
                        .then(|| arr.value(i))
                        .filter(|s| pred.matches_str(s))
                })
                .collect()
        }
        DataType::Utf8View => {
            let arr = values.as_string_view();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i)
                        .then(|| arr.value(i))
                        .filter(|s| pred.matches_str(s))
                })
                .collect()
        }
        DataType::Binary if binary_as_utf8 => {
            let arr = values.as_binary::<i32>();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())
                        .flatten()
                        .filter(|s| pred.matches_str(s))
                })
                .collect()
        }
        DataType::LargeBinary if binary_as_utf8 => {
            let arr = values.as_binary::<i64>();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())
                        .flatten()
                        .filter(|s| pred.matches_str(s))
                })
                .collect()
        }
        DataType::BinaryView if binary_as_utf8 => {
            let arr = values.as_binary_view();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())
                        .flatten()
                        .filter(|s| pred.matches_str(s))
                })
                .collect()
        }
        DataType::FixedSizeBinary(_) if binary_as_utf8 => {
            let arr = values.as_fixed_size_binary();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())
                        .flatten()
                        .filter(|s| pred.matches_str(s))
                })
                .collect()
        }
        _ => return,
    };
    if hits.iter().all(Option::is_none) {
        return;
    }

    let keys = dict.keys();
    for row_idx in 0..keys.len() {
        if !keys.is_valid(row_idx) {
            continue;
        }
        let Some(dict_idx) = keys.value(row_idx).to_index() else {
            continue;
        };
        if let Some(Some(s)) = hits.get(dict_idx)
            && !on_hit(row_idx, field_path.clone(), (*s).to_owned())
        {
            break;
        }
    }
}

fn match_where_scalar_at(
    array: &dyn Array,
    idx: usize,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
) -> Option<String> {
    if !array.is_valid(idx) {
        return None;
    }
    if let Some(s) = scalar_text_at(array, idx, binary_as_utf8) {
        return pred.matches_str(s).then(|| s.to_owned());
    }
    match array.data_type() {
        DataType::Int8 => {
            let v = array.as_primitive::<Int8Type>().value(idx);
            pred.value_i64()
                .and_then(|t| i8::try_from(t).ok())
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::Int16 => {
            let v = array.as_primitive::<Int16Type>().value(idx);
            pred.value_i64()
                .and_then(|t| i16::try_from(t).ok())
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::Int32 => {
            let v = array.as_primitive::<Int32Type>().value(idx);
            pred.value_i64()
                .and_then(|t| i32::try_from(t).ok())
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::Int64 => {
            let v = array.as_primitive::<Int64Type>().value(idx);
            pred.value_i64().filter(|t| *t == v).map(|_| v.to_string())
        }
        DataType::UInt8 => {
            let v = array.as_primitive::<UInt8Type>().value(idx);
            pred.value_u64()
                .and_then(|t| u8::try_from(t).ok())
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::UInt16 => {
            let v = array.as_primitive::<UInt16Type>().value(idx);
            pred.value_u64()
                .and_then(|t| u16::try_from(t).ok())
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::UInt32 => {
            let v = array.as_primitive::<UInt32Type>().value(idx);
            pred.value_u64()
                .and_then(|t| u32::try_from(t).ok())
                .filter(|t| *t == v)
                .map(|_| v.to_string())
        }
        DataType::UInt64 => {
            let v = array.as_primitive::<UInt64Type>().value(idx);
            pred.value_u64().filter(|t| *t == v).map(|_| v.to_string())
        }
        DataType::Float32 => {
            let v = array.as_primitive::<Float32Type>().value(idx);
            pred.value_f64()
                .map(|t| t as f32)
                .filter(|t| t.is_finite() && *t == v)
                .map(|_| v.to_string())
        }
        DataType::Float64 => {
            let v = array.as_primitive::<Float64Type>().value(idx);
            pred.value_f64().filter(|t| *t == v).map(|_| v.to_string())
        }
        DataType::Decimal128(_, _) => {
            let s = array.as_primitive::<Decimal128Type>().value_as_string(idx);
            pred.matches_text_cell(&s).then_some(s)
        }
        DataType::Decimal256(_, _) => {
            let s = array.as_primitive::<Decimal256Type>().value_as_string(idx);
            pred.matches_text_cell(&s).then_some(s)
        }
        DataType::Boolean => {
            let v = array.as_boolean().value(idx);
            pred.value_bool().filter(|t| *t == v).map(|_| v.to_string())
        }
        _ => None,
    }
}
