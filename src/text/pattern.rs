use std::fmt::Write as _;
use std::path::Path;

use arrow_array::cast::AsArray;
use arrow_array::types::{
    ArrowDictionaryKeyType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, DictionaryArray, FixedSizeListArray, GenericListArray, GenericListViewArray, MapArray,
    RecordBatch, StructArray,
};
use arrow_cast::display::{ArrayFormatter, FormatOptions};
use arrow_schema::{DataType, Schema};

use crate::matcher::{ColumnFilter, Matcher};
use crate::model::{MatchKind, MatchSpan, SearchEvent};

use super::{
    ArrowScanOptions, DictKeyIndex, format_full_column_path, is_binary_type, is_nested_container,
    is_printable_scalar_type, is_searchable_text_type, join_field_path, scalar_text_at,
};

pub fn search_record_batch(
    path: &Path,
    batch: &RecordBatch,
    row_offset: u64,
    matcher: &Matcher,
    column_filter: &[String],
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    search_record_batch_with_options(
        path,
        batch,
        row_offset,
        matcher,
        column_filter,
        false,
        remaining,
        sink,
    )
}

/// Search matching columns (text-only by default, or all printable scalar types when `all_types`
/// is `true`) in `batch`, emitting [`MatchKind::Value`] events.
#[allow(clippy::too_many_arguments)]
pub fn search_record_batch_with_options(
    path: &Path,
    batch: &RecordBatch,
    row_offset: u64,
    matcher: &Matcher,
    column_filter: &[String],
    all_types: bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let filter = ColumnFilter::new(column_filter, &[]).unwrap_or_default();
    let mut truncated = false;
    search_record_batch_with_options_filtered(
        path,
        None,
        batch,
        row_offset,
        matcher,
        &filter,
        ArrowScanOptions::new(all_types, false, usize::MAX),
        &mut truncated,
        remaining,
        sink,
    )
}

enum ColumnSearchPlan {
    Text,
    FormattedScalar,
    Nested(NestedPlan),
}

struct PlannedColumn {
    col_idx: usize,
    name: String,
    plan: ColumnSearchPlan,
}

pub(crate) struct BatchSearchPlan {
    columns: Vec<PlannedColumn>,
    binary_as_utf8: bool,
}

impl BatchSearchPlan {
    pub(crate) fn build(
        schema: &Schema,
        col_filter: &ColumnFilter,
        scan: ArrowScanOptions,
        depth_truncated: &mut bool,
    ) -> Self {
        let mut columns = Vec::new();
        for (col_idx, field) in schema.fields().iter().enumerate() {
            let plan = if is_searchable_text_type(field.data_type(), scan.binary_as_utf8) {
                if !col_filter.matches_flat(field.name()) {
                    continue;
                }
                ColumnSearchPlan::Text
            } else if scan.all_types && is_printable_scalar_type(field.data_type()) {
                if !col_filter.matches_flat(field.name()) {
                    continue;
                }
                ColumnSearchPlan::FormattedScalar
            } else if is_nested_container(field.data_type())
                && col_filter.may_match_container(field.name())
                && let Some(nested) = NestedPlan::build_root(
                    field.data_type(),
                    field.name(),
                    col_filter,
                    scan,
                    depth_truncated,
                )
            {
                ColumnSearchPlan::Nested(nested)
            } else {
                continue;
            };
            columns.push(PlannedColumn {
                col_idx,
                name: field.name().clone(),
                plan,
            });
        }
        Self {
            columns,
            binary_as_utf8: scan.binary_as_utf8,
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn search_record_batch_with_options_filtered(
    path: &Path,
    table: Option<&str>,
    batch: &RecordBatch,
    row_offset: u64,
    matcher: &Matcher,
    col_filter: &ColumnFilter,
    scan: ArrowScanOptions,
    depth_truncated: &mut bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    if remaining == Some(0) {
        return 0;
    }
    let schema = batch.schema();
    let plan = BatchSearchPlan::build(schema.as_ref(), col_filter, scan, depth_truncated);
    search_record_batch_with_plan(
        path, table, batch, row_offset, matcher, &plan, remaining, sink,
    )
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn search_record_batch_with_plan(
    path: &Path,
    table: Option<&str>,
    batch: &RecordBatch,
    row_offset: u64,
    matcher: &Matcher,
    plan: &BatchSearchPlan,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    if remaining == Some(0) {
        return 0;
    }

    let mut emitted = 0u64;
    for col in &plan.columns {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        let col_remaining = remaining.map(|r| r.saturating_sub(emitted));
        let col_array = batch.column(col.col_idx).as_ref();

        match &col.plan {
            ColumnSearchPlan::Text => {
                emitted += search_text_array(
                    path,
                    table,
                    &col.name,
                    col_array,
                    row_offset,
                    matcher,
                    plan.binary_as_utf8,
                    col_remaining,
                    sink,
                );
            }
            ColumnSearchPlan::FormattedScalar => {
                emitted += search_formatted_array(
                    path,
                    table,
                    &col.name,
                    col_array,
                    row_offset,
                    matcher,
                    col_remaining,
                    sink,
                );
            }
            ColumnSearchPlan::Nested(nested) => {
                emitted += search_nested_column(
                    path,
                    table,
                    &col.name,
                    col_array,
                    nested,
                    row_offset,
                    matcher,
                    plan.binary_as_utf8,
                    col_remaining,
                    sink,
                );
            }
        }
    }

    emitted
}

#[allow(clippy::too_many_arguments)]
fn search_formatted_array(
    path: &Path,
    table: Option<&str>,
    column: &str,
    array: &dyn Array,
    row_offset: u64,
    matcher: &Matcher,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let Ok(formatter) = ArrayFormatter::try_new(array, &FormatOptions::default()) else {
        return 0;
    };
    let mut emitted = 0u64;
    let mut buf = String::with_capacity(32);
    for idx in 0..array.len() {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        if !array.is_valid(idx) {
            continue;
        }
        buf.clear();
        if write!(&mut buf, "{}", formatter.value(idx)).is_err() {
            continue;
        }
        let spans = matcher.find_spans(&buf);
        if !spans.is_empty() {
            emitted += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                archive_path: Vec::new(),
                table: table.map(str::to_owned),
                kind: MatchKind::Value {
                    row: row_offset + idx as u64,
                    column: column.to_owned(),
                    field_path: None,
                    value: buf.clone(),
                    spans,
                },
            });
        }
    }
    emitted
}

pub(crate) enum NestedPlan {
    Leaf {
        field_path: String,
    },
    Struct(Vec<(usize, NestedPlan)>),
    List(Box<NestedPlan>),
    LargeList(Box<NestedPlan>),
    FixedSizeList(Box<NestedPlan>),
    ListView(Box<NestedPlan>),
    LargeListView(Box<NestedPlan>),
    Map {
        key: Option<Box<NestedPlan>>,
        value: Option<Box<NestedPlan>>,
    },
}

impl NestedPlan {
    pub(crate) fn build_root(
        dt: &DataType,
        top_column: &str,
        col_filter: &ColumnFilter,
        scan: ArrowScanOptions,
        depth_truncated: &mut bool,
    ) -> Option<Self> {
        let top_allowed = col_filter.matches_path(top_column);
        if !is_nested_container(dt) {
            if !top_allowed {
                return None;
            }
            let leaf_ok = is_searchable_text_type(dt, scan.binary_as_utf8)
                || (scan.all_types && is_printable_scalar_type(dt));
            return leaf_ok.then(|| Self::Leaf {
                field_path: String::new(),
            });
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
        scan: ArrowScanOptions,
        depth: usize,
        depth_truncated: &mut bool,
    ) -> Option<Self> {
        let leaf_ok = is_searchable_text_type(dt, scan.binary_as_utf8)
            || (scan.all_types && is_printable_scalar_type(dt));
        if leaf_ok {
            return inherited.then(|| Self::Leaf {
                field_path: prefix.to_owned(),
            });
        }
        match dt {
            DataType::Struct(fields) => {
                if depth >= scan.max_depth {
                    *depth_truncated = true;
                    return None;
                }
                let children: Vec<(usize, NestedPlan)> = fields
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

enum BoundNestedArray<'a> {
    Leaf {
        field_path: &'a str,
        array: &'a dyn Array,
        formatter: Option<ArrayFormatter<'a>>,
    },
    Struct {
        struct_arr: &'a StructArray,
        children: Vec<BoundNestedArray<'a>>,
    },
    List {
        list_arr: &'a GenericListArray<i32>,
        inner: Box<BoundNestedArray<'a>>,
    },
    LargeList {
        list_arr: &'a GenericListArray<i64>,
        inner: Box<BoundNestedArray<'a>>,
    },
    FixedSizeList {
        list_arr: &'a FixedSizeListArray,
        inner: Box<BoundNestedArray<'a>>,
    },
    ListView {
        list_arr: &'a GenericListViewArray<i32>,
        inner: Box<BoundNestedArray<'a>>,
    },
    LargeListView {
        list_arr: &'a GenericListViewArray<i64>,
        inner: Box<BoundNestedArray<'a>>,
    },
    Map {
        map_arr: &'a MapArray,
        key: Option<Box<BoundNestedArray<'a>>>,
        value: Option<Box<BoundNestedArray<'a>>>,
    },
}

impl<'a> BoundNestedArray<'a> {
    fn bind(array: &'a dyn Array, plan: &'a NestedPlan, binary_as_utf8: bool) -> Self {
        match plan {
            NestedPlan::Leaf { field_path } => {
                let formatter = if is_searchable_text_type(array.data_type(), binary_as_utf8)
                    || is_binary_type(array.data_type())
                {
                    None
                } else {
                    ArrayFormatter::try_new(array, &FormatOptions::default()).ok()
                };
                Self::Leaf {
                    field_path: field_path.as_str(),
                    array,
                    formatter,
                }
            }
            NestedPlan::Struct(children) => {
                let struct_arr = array.as_struct();
                let bound_children = children
                    .iter()
                    .map(|(child_idx, child_plan)| {
                        Self::bind(
                            struct_arr.column(*child_idx).as_ref(),
                            child_plan,
                            binary_as_utf8,
                        )
                    })
                    .collect();
                Self::Struct {
                    struct_arr,
                    children: bound_children,
                }
            }
            NestedPlan::List(inner) => {
                let list_arr = array.as_list::<i32>();
                Self::List {
                    list_arr,
                    inner: Box::new(Self::bind(
                        list_arr.values().as_ref(),
                        inner,
                        binary_as_utf8,
                    )),
                }
            }
            NestedPlan::LargeList(inner) => {
                let list_arr = array.as_list::<i64>();
                Self::LargeList {
                    list_arr,
                    inner: Box::new(Self::bind(
                        list_arr.values().as_ref(),
                        inner,
                        binary_as_utf8,
                    )),
                }
            }
            NestedPlan::FixedSizeList(inner) => {
                let list_arr = array.as_fixed_size_list();
                Self::FixedSizeList {
                    list_arr,
                    inner: Box::new(Self::bind(
                        list_arr.values().as_ref(),
                        inner,
                        binary_as_utf8,
                    )),
                }
            }
            NestedPlan::ListView(inner) => {
                let list_arr = array.as_list_view::<i32>();
                Self::ListView {
                    list_arr,
                    inner: Box::new(Self::bind(
                        list_arr.values().as_ref(),
                        inner,
                        binary_as_utf8,
                    )),
                }
            }
            NestedPlan::LargeListView(inner) => {
                let list_arr = array.as_list_view::<i64>();
                Self::LargeListView {
                    list_arr,
                    inner: Box::new(Self::bind(
                        list_arr.values().as_ref(),
                        inner,
                        binary_as_utf8,
                    )),
                }
            }
            NestedPlan::Map { key, value } => {
                let map_arr = array.as_map();
                Self::Map {
                    map_arr,
                    key: key.as_deref().map(|kp| {
                        Box::new(Self::bind(map_arr.keys().as_ref(), kp, binary_as_utf8))
                    }),
                    value: value.as_deref().map(|vp| {
                        Box::new(Self::bind(map_arr.values().as_ref(), vp, binary_as_utf8))
                    }),
                }
            }
        }
    }

    fn is_valid(&self, idx: usize) -> bool {
        match self {
            Self::Leaf { array, .. } => array.is_valid(idx),
            Self::Struct { struct_arr, .. } => struct_arr.is_valid(idx),
            Self::List { list_arr, .. } => list_arr.is_valid(idx),
            Self::LargeList { list_arr, .. } => list_arr.is_valid(idx),
            Self::FixedSizeList { list_arr, .. } => list_arr.is_valid(idx),
            Self::ListView { list_arr, .. } => list_arr.is_valid(idx),
            Self::LargeListView { list_arr, .. } => list_arr.is_valid(idx),
            Self::Map { map_arr, .. } => map_arr.is_valid(idx),
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn search_nested_column(
    path: &Path,
    table: Option<&str>,
    top_column: &str,
    array: &dyn Array,
    plan: &NestedPlan,
    row_offset: u64,
    matcher: &Matcher,
    binary_as_utf8: bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let bound = BoundNestedArray::bind(array, plan, binary_as_utf8);
    let mut buf = String::with_capacity(32);
    let mut emitted = 0u64;
    for row_idx in 0..array.len() {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        let step_remaining = remaining.map(|limit| limit.saturating_sub(emitted));
        emitted += visit_nested_value(
            path,
            table,
            top_column,
            row_offset + row_idx as u64,
            &bound,
            row_idx,
            matcher,
            binary_as_utf8,
            &mut buf,
            step_remaining,
            sink,
        );
    }
    emitted
}

#[allow(clippy::too_many_arguments)]
fn visit_nested_value(
    path: &Path,
    table: Option<&str>,
    top_column: &str,
    row: u64,
    bound: &BoundNestedArray<'_>,
    idx: usize,
    matcher: &Matcher,
    binary_as_utf8: bool,
    buf: &mut String,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    if remaining == Some(0) || !bound.is_valid(idx) {
        return 0;
    }

    match bound {
        BoundNestedArray::Leaf {
            field_path,
            array,
            formatter,
        } => {
            let val: &str = if let Some(s) = scalar_text_at(*array, idx, binary_as_utf8) {
                s
            } else if let Some(fmt) = formatter {
                buf.clear();
                if write!(buf, "{}", fmt.value(idx)).is_err() {
                    return 0;
                }
                buf.as_str()
            } else {
                return 0;
            };
            let spans = matcher.find_spans(val);
            if spans.is_empty() {
                return 0;
            }
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                archive_path: Vec::new(),
                table: table.map(str::to_owned),
                kind: MatchKind::Value {
                    row,
                    column: top_column.to_owned(),
                    field_path: (!field_path.is_empty()).then(|| (*field_path).to_owned()),
                    value: val.to_owned(),
                    spans,
                },
            });
            1
        }
        BoundNestedArray::Struct { children, .. } => {
            let mut emitted = 0u64;
            for child in children {
                if let Some(limit) = remaining
                    && emitted >= limit
                {
                    break;
                }
                emitted += visit_nested_value(
                    path,
                    table,
                    top_column,
                    row,
                    child,
                    idx,
                    matcher,
                    binary_as_utf8,
                    buf,
                    remaining.map(|limit| limit.saturating_sub(emitted)),
                    sink,
                );
            }
            emitted
        }
        BoundNestedArray::List { list_arr, inner } => {
            let offsets = list_arr.offsets();
            let start = offsets[idx] as usize;
            let end = offsets[idx + 1] as usize;
            visit_child_slice(
                path,
                table,
                top_column,
                row,
                inner,
                start,
                end,
                matcher,
                binary_as_utf8,
                buf,
                remaining,
                sink,
            )
        }
        BoundNestedArray::LargeList { list_arr, inner } => {
            let offsets = list_arr.offsets();
            let start = offsets[idx] as usize;
            let end = offsets[idx + 1] as usize;
            visit_child_slice(
                path,
                table,
                top_column,
                row,
                inner,
                start,
                end,
                matcher,
                binary_as_utf8,
                buf,
                remaining,
                sink,
            )
        }
        BoundNestedArray::FixedSizeList { list_arr, inner } => {
            let len = list_arr.value_length() as usize;
            let start = idx * len;
            let end = start + len;
            visit_child_slice(
                path,
                table,
                top_column,
                row,
                inner,
                start,
                end,
                matcher,
                binary_as_utf8,
                buf,
                remaining,
                sink,
            )
        }
        BoundNestedArray::ListView { list_arr, inner } => {
            let start = list_arr.offsets()[idx] as usize;
            let size = list_arr.sizes()[idx] as usize;
            visit_child_slice(
                path,
                table,
                top_column,
                row,
                inner,
                start,
                start + size,
                matcher,
                binary_as_utf8,
                buf,
                remaining,
                sink,
            )
        }
        BoundNestedArray::LargeListView { list_arr, inner } => {
            let start = list_arr.offsets()[idx] as usize;
            let size = list_arr.sizes()[idx] as usize;
            visit_child_slice(
                path,
                table,
                top_column,
                row,
                inner,
                start,
                start + size,
                matcher,
                binary_as_utf8,
                buf,
                remaining,
                sink,
            )
        }
        BoundNestedArray::Map {
            map_arr,
            key,
            value,
        } => {
            let offsets = map_arr.offsets();
            let start = offsets[idx] as usize;
            let end = offsets[idx + 1] as usize;
            let mut emitted = 0u64;
            if let Some(key_bound) = key {
                emitted += visit_child_slice(
                    path,
                    table,
                    top_column,
                    row,
                    key_bound,
                    start,
                    end,
                    matcher,
                    binary_as_utf8,
                    buf,
                    remaining,
                    sink,
                );
            }
            if let Some(val_bound) = value {
                emitted += visit_child_slice(
                    path,
                    table,
                    top_column,
                    row,
                    val_bound,
                    start,
                    end,
                    matcher,
                    binary_as_utf8,
                    buf,
                    remaining.map(|limit| limit.saturating_sub(emitted)),
                    sink,
                );
            }
            emitted
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn visit_child_slice(
    path: &Path,
    table: Option<&str>,
    top_column: &str,
    row: u64,
    bound: &BoundNestedArray<'_>,
    start: usize,
    end: usize,
    matcher: &Matcher,
    binary_as_utf8: bool,
    buf: &mut String,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    let mut emitted = 0u64;
    for elem_idx in start..end {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        emitted += visit_nested_value(
            path,
            table,
            top_column,
            row,
            bound,
            elem_idx,
            matcher,
            binary_as_utf8,
            buf,
            remaining.map(|limit| limit.saturating_sub(emitted)),
            sink,
        );
    }
    emitted
}

#[allow(clippy::too_many_arguments)]
fn search_text_array(
    path: &Path,
    table: Option<&str>,
    column: &str,
    array: &dyn Array,
    row_offset: u64,
    matcher: &Matcher,
    binary_as_utf8: bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64 {
    match array.data_type() {
        DataType::Utf8 => {
            let arr = array.as_string::<i32>();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| arr.is_valid(i).then(|| arr.value(i)),
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::LargeUtf8 => {
            let arr = array.as_string::<i64>();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| arr.is_valid(i).then(|| arr.value(i)),
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::Utf8View => {
            let arr = array.as_string_view();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| arr.is_valid(i).then(|| arr.value(i)),
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::Binary if binary_as_utf8 => {
            let arr = array.as_binary::<i32>();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())?
                },
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::LargeBinary if binary_as_utf8 => {
            let arr = array.as_binary::<i64>();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())?
                },
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::BinaryView if binary_as_utf8 => {
            let arr = array.as_binary_view();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())?
                },
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::FixedSizeBinary(_) if binary_as_utf8 => {
            let arr = array.as_fixed_size_binary();
            scan_string_values(
                path,
                table,
                column,
                arr.len(),
                |i| {
                    arr.is_valid(i)
                        .then(|| std::str::from_utf8(arr.value(i)).ok())?
                },
                row_offset,
                matcher,
                remaining,
                sink,
            )
        }
        DataType::Dictionary(key_type, _) => match key_type.as_ref() {
            DataType::Int8 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<Int8Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::Int16 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<Int16Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::Int32 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<Int32Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::Int64 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<Int64Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::UInt8 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<UInt8Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::UInt16 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<UInt16Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::UInt32 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<UInt32Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            DataType::UInt64 => scan_dictionary(
                path,
                table,
                column,
                array.as_dictionary::<UInt64Type>(),
                row_offset,
                matcher,
                binary_as_utf8,
                remaining,
                sink,
            ),
            _ => 0,
        },
        _ => 0,
    }
}

#[allow(clippy::too_many_arguments)]
fn scan_string_values<'a, F>(
    path: &Path,
    table: Option<&str>,
    column: &str,
    len: usize,
    value_at: F,
    row_offset: u64,
    matcher: &Matcher,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64
where
    F: Fn(usize) -> Option<&'a str>,
{
    let mut emitted = 0u64;
    for idx in 0..len {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        let Some(val) = value_at(idx) else {
            continue;
        };
        let spans = matcher.find_spans(val);
        if !spans.is_empty() {
            emitted += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                archive_path: Vec::new(),
                table: table.map(str::to_owned),
                kind: MatchKind::Value {
                    row: row_offset + idx as u64,
                    column: column.to_owned(),
                    field_path: None,
                    value: val.to_owned(),
                    spans,
                },
            });
        }
    }
    emitted
}

/// Match the regex once per unique dictionary entry, then scan keys.
#[allow(clippy::too_many_arguments)]
fn scan_dictionary<K>(
    path: &Path,
    table: Option<&str>,
    column: &str,
    dict: &DictionaryArray<K>,
    row_offset: u64,
    matcher: &Matcher,
    binary_as_utf8: bool,
    remaining: Option<u64>,
    sink: &mut dyn FnMut(SearchEvent),
) -> u64
where
    K: ArrowDictionaryKeyType,
    K::Native: DictKeyIndex,
{
    let values = dict.values();
    let dict_hits = match_dictionary_values(values.as_ref(), matcher, binary_as_utf8);
    if dict_hits.iter().all(|entry| entry.is_none()) {
        return 0;
    }

    let keys = dict.keys();
    let mut emitted = 0u64;
    for row_idx in 0..keys.len() {
        if let Some(limit) = remaining
            && emitted >= limit
        {
            break;
        }
        if !keys.is_valid(row_idx) {
            continue;
        }
        let Some(dict_idx) = keys.value(row_idx).to_index() else {
            continue;
        };
        let Some(Some((val, spans))) = dict_hits.get(dict_idx) else {
            continue;
        };
        emitted += 1;
        sink(SearchEvent::Match {
            path: path.to_path_buf(),
            archive_path: Vec::new(),
            table: table.map(str::to_owned),
            kind: MatchKind::Value {
                row: row_offset + row_idx as u64,
                column: column.to_owned(),
                field_path: None,
                value: (*val).to_owned(),
                spans: spans.clone(),
            },
        });
    }
    emitted
}

fn match_dictionary_values<'a>(
    values: &'a dyn Array,
    matcher: &Matcher,
    binary_as_utf8: bool,
) -> Vec<Option<(&'a str, Vec<MatchSpan>)>> {
    match values.data_type() {
        DataType::Utf8 => {
            let arr = values.as_string::<i32>();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i).then(|| {
                        let s = arr.value(i);
                        let spans = matcher.find_spans(s);
                        (!spans.is_empty()).then_some((s, spans))
                    })?
                })
                .collect()
        }
        DataType::LargeUtf8 => {
            let arr = values.as_string::<i64>();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i).then(|| {
                        let s = arr.value(i);
                        let spans = matcher.find_spans(s);
                        (!spans.is_empty()).then_some((s, spans))
                    })?
                })
                .collect()
        }
        DataType::Utf8View => {
            let arr = values.as_string_view();
            (0..arr.len())
                .map(|i| {
                    arr.is_valid(i).then(|| {
                        let s = arr.value(i);
                        let spans = matcher.find_spans(s);
                        (!spans.is_empty()).then_some((s, spans))
                    })?
                })
                .collect()
        }
        DataType::Binary if binary_as_utf8 => {
            let arr = values.as_binary::<i32>();
            (0..arr.len())
                .map(|i| {
                    if !arr.is_valid(i) {
                        return None;
                    }
                    let s = std::str::from_utf8(arr.value(i)).ok()?;
                    let spans = matcher.find_spans(s);
                    (!spans.is_empty()).then_some((s, spans))
                })
                .collect()
        }
        DataType::LargeBinary if binary_as_utf8 => {
            let arr = values.as_binary::<i64>();
            (0..arr.len())
                .map(|i| {
                    if !arr.is_valid(i) {
                        return None;
                    }
                    let s = std::str::from_utf8(arr.value(i)).ok()?;
                    let spans = matcher.find_spans(s);
                    (!spans.is_empty()).then_some((s, spans))
                })
                .collect()
        }
        DataType::BinaryView if binary_as_utf8 => {
            let arr = values.as_binary_view();
            (0..arr.len())
                .map(|i| {
                    if !arr.is_valid(i) {
                        return None;
                    }
                    let s = std::str::from_utf8(arr.value(i)).ok()?;
                    let spans = matcher.find_spans(s);
                    (!spans.is_empty()).then_some((s, spans))
                })
                .collect()
        }
        DataType::FixedSizeBinary(_) if binary_as_utf8 => {
            let arr = values.as_fixed_size_binary();
            (0..arr.len())
                .map(|i| {
                    if !arr.is_valid(i) {
                        return None;
                    }
                    let s = std::str::from_utf8(arr.value(i)).ok()?;
                    let spans = matcher.find_spans(s);
                    (!spans.is_empty()).then_some((s, spans))
                })
                .collect()
        }
        _ => Vec::new(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    use arrow_array::builder::{
        BooleanBuilder, Date32Builder, Float64Builder, Int64Builder, ListBuilder, MapBuilder,
        StringBuilder, StructBuilder,
    };
    use arrow_array::{BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
    use arrow_schema::Field;

    fn build_nested_batch(offset: i64) -> RecordBatch {
        let mut sb = StructBuilder::new(
            vec![
                Field::new("id", DataType::Int64, true),
                Field::new("ratio", DataType::Float64, true),
                Field::new("ok", DataType::Boolean, true),
                Field::new("day", DataType::Date32, true),
                Field::new("tag", DataType::Utf8, true),
            ],
            vec![
                Box::new(Int64Builder::new()),
                Box::new(Float64Builder::new()),
                Box::new(BooleanBuilder::new()),
                Box::new(Date32Builder::new()),
                Box::new(StringBuilder::new()),
            ],
        );
        sb.field_builder::<Int64Builder>(0)
            .unwrap()
            .append_value(42 + offset);
        sb.field_builder::<Float64Builder>(1)
            .unwrap()
            .append_value(3.25);
        sb.field_builder::<BooleanBuilder>(2)
            .unwrap()
            .append_value(true);
        sb.field_builder::<Date32Builder>(3)
            .unwrap()
            .append_value(19_000);
        sb.field_builder::<StringBuilder>(4)
            .unwrap()
            .append_value("alpha");
        sb.append(true);
        sb.field_builder::<Int64Builder>(0).unwrap().append_null();
        sb.field_builder::<Float64Builder>(1).unwrap().append_null();
        sb.field_builder::<BooleanBuilder>(2).unwrap().append_null();
        sb.field_builder::<Date32Builder>(3).unwrap().append_null();
        sb.field_builder::<StringBuilder>(4).unwrap().append_null();
        sb.append(false);
        let struct_arr = Arc::new(sb.finish());

        let mut lb = ListBuilder::new(Int64Builder::new());
        lb.values().append_value(100 + offset);
        lb.values().append_null();
        lb.append(true);
        lb.append(false);
        let list_arr = Arc::new(lb.finish());

        let mut mb = MapBuilder::new(None, StringBuilder::new(), Int64Builder::new());
        mb.keys().append_value("score");
        mb.values().append_value(77 + offset);
        mb.append(true).unwrap();
        mb.append(false).unwrap();
        let map_arr = Arc::new(mb.finish());

        let schema = Arc::new(Schema::new(vec![
            Field::new("meta", struct_arr.data_type().clone(), true),
            Field::new("nums", list_arr.data_type().clone(), true),
            Field::new("attrs", map_arr.data_type().clone(), true),
            Field::new("flat_int", DataType::Int64, true),
            Field::new("flat_float", DataType::Float64, true),
            Field::new("flat_bool", DataType::Boolean, true),
            Field::new("flat_str", DataType::Utf8, true),
        ]));

        RecordBatch::try_new(
            schema,
            vec![
                struct_arr,
                list_arr,
                map_arr,
                Arc::new(Int64Array::from(vec![Some(42), None])),
                Arc::new(Float64Array::from(vec![Some(3.25), None])),
                Arc::new(BooleanArray::from(vec![Some(true), None])),
                Arc::new(StringArray::from(vec![Some("alpha"), None])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn batch_search_plan_matches_per_batch_nested_all_types() {
        let b1 = build_nested_batch(0);
        let b2 = build_nested_batch(1);
        let col_filter = ColumnFilter::default();
        let scan = ArrowScanOptions::new(true, false, 64);
        let matcher = Matcher::new(
            "42|3\\.25|true|2022-|alpha|100|101|77|78",
            crate::MatcherOptions::default(),
        )
        .unwrap();
        let mut trunc1 = false;
        let mut trunc2 = false;
        let plan = BatchSearchPlan::build(b1.schema().as_ref(), &col_filter, scan, &mut trunc1);

        let mut hoisted = Vec::new();
        let mut unhoisted = Vec::new();
        let mut n_hoisted = 0;
        let mut n_unhoisted = 0;
        for (i, b) in [b1, b2].iter().enumerate() {
            let offset = (i as u64) * 2;
            n_hoisted += search_record_batch_with_plan(
                Path::new("t.parquet"),
                None,
                b,
                offset,
                &matcher,
                &plan,
                None,
                &mut |ev| hoisted.push(format!("{ev:?}")),
            );
            n_unhoisted += search_record_batch_with_options_filtered(
                Path::new("t.parquet"),
                None,
                b,
                offset,
                &matcher,
                &col_filter,
                scan,
                &mut trunc2,
                None,
                &mut |ev| unhoisted.push(format!("{ev:?}")),
            );
        }

        assert_eq!(trunc1, trunc2);
        assert_eq!(n_hoisted, n_unhoisted);
        assert_eq!(hoisted, unhoisted);
        assert!(
            n_hoisted >= 10,
            "expected nested + flat all-types matches, got {n_hoisted}"
        );
    }
}
