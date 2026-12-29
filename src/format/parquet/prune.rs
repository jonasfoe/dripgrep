use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use arrow_schema::DataType;
use parquet::arrow::ProjectionMask;
use parquet::arrow::arrow_reader::ArrowReaderMetadata;
use parquet::basic::{Encoding, PageType, SortOrder, Type as PhysicalType};
use parquet::bloom_filter::Sbbf;
use parquet::column::page::{Page, PageReader};
use parquet::file::metadata::ColumnChunkMetaData;
use parquet::file::reader::ChunkReader;
use parquet::file::serialized_reader::SerializedPageReader;
use parquet::file::statistics::Statistics;

use crate::matcher::{FieldPredicate, Matcher, SearchQuery};
use crate::text::{is_binary_type, is_text_type};

use super::{ParquetLeafPlan, SharedChunkReader};

fn next_lex_prefix(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut out = prefix.to_vec();
    for idx in (0..out.len()).rev() {
        if out[idx] < u8::MAX {
            out[idx] += 1;
            out.truncate(idx + 1);
            return Some(out);
        }
    }
    None
}

fn is_column_all_null(col_meta: &ColumnChunkMetaData) -> bool {
    let n = col_meta.num_values();
    n > 0
        && col_meta
            .statistics()
            .and_then(Statistics::null_count_opt)
            .is_some_and(|nulls| nulls == n as u64)
}

fn stats_prune_where_leaf(
    col_meta: &ColumnChunkMetaData,
    dt: &DataType,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
) -> bool {
    let Some(stats) = col_meta.statistics() else {
        return false;
    };
    let deprecated = stats.is_min_max_deprecated();
    let unsigned_order = col_meta.column_descr().sort_order() == SortOrder::UNSIGNED;

    match (dt, stats) {
        (DataType::Int8 | DataType::Int16 | DataType::Int32, Statistics::Int32(vs)) => {
            let (Some(target), Some(&min), Some(&max)) =
                (pred.value_i64(), vs.min_opt(), vs.max_opt())
            else {
                return false;
            };
            target < i64::from(min) || target > i64::from(max)
        }
        (DataType::Int64, Statistics::Int64(vs)) => {
            let (Some(target), Some(&min), Some(&max)) =
                (pred.value_i64(), vs.min_opt(), vs.max_opt())
            else {
                return false;
            };
            target < min || target > max
        }
        (DataType::UInt8 | DataType::UInt16 | DataType::UInt32, Statistics::Int32(vs))
            if !deprecated && unsigned_order =>
        {
            let (Some(target), Some(&min), Some(&max)) =
                (pred.value_u64(), vs.min_opt(), vs.max_opt())
            else {
                return false;
            };
            let min_u = u64::from(min as u32);
            let max_u = u64::from(max as u32);
            min_u <= max_u && (target < min_u || target > max_u)
        }
        (DataType::UInt64, Statistics::Int64(vs)) if !deprecated && unsigned_order => {
            let (Some(target), Some(&min), Some(&max)) =
                (pred.value_u64(), vs.min_opt(), vs.max_opt())
            else {
                return false;
            };
            let min_u = min as u64;
            let max_u = max as u64;
            min_u <= max_u && (target < min_u || target > max_u)
        }
        (DataType::Float32, Statistics::Float(vs)) if !deprecated => {
            let (Some(target), Some(&min), Some(&max)) =
                (pred.value_f64(), vs.min_opt(), vs.max_opt())
            else {
                return false;
            };
            let t = target as f32;
            t.is_finite() && min.is_finite() && max.is_finite() && (t < min || t > max)
        }
        (DataType::Float64, Statistics::Double(vs)) if !deprecated => {
            let (Some(target), Some(&min), Some(&max)) =
                (pred.value_f64(), vs.min_opt(), vs.max_opt())
            else {
                return false;
            };
            target.is_finite()
                && min.is_finite()
                && max.is_finite()
                && (target < min || target > max)
        }
        (DataType::Boolean, Statistics::Boolean(vs)) => {
            let (Some(target), Some(&min), Some(&max)) =
                (pred.value_bool(), vs.min_opt(), vs.max_opt())
            else {
                return false;
            };
            (!target && min) || (target && !max)
        }
        (_, Statistics::ByteArray(vs))
            if !deprecated
                && unsigned_order
                && (is_text_type(dt) || (binary_as_utf8 && is_binary_type(dt))) =>
        {
            let (Some(min), Some(max)) = (vs.min_opt(), vs.max_opt()) else {
                return false;
            };
            if let Some(exact) = pred.exact_case_sensitive_str() {
                let target = exact.as_bytes();
                return target < min.data() || target > max.data();
            }
            if let Some(prefix) = pred.case_sensitive_prefix() {
                let p = prefix.as_bytes();
                if max.data() < p {
                    return true;
                }
                if let Some(hi) = next_lex_prefix(p)
                    && min.data() >= hi.as_slice()
                {
                    return true;
                }
            }
            false
        }
        _ => false,
    }
}

fn bloom_prune_where_leaf<R: ChunkReader + 'static>(
    reader: &SharedChunkReader<R>,
    col_meta: &ColumnChunkMetaData,
    dt: &DataType,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
) -> bool {
    if col_meta.bloom_filter_offset().is_none() {
        return false;
    }

    // Reject impossible fixed-length byte target widths without even fetching the Bloom filter.
    if matches!(dt, DataType::FixedSizeBinary(_))
        && binary_as_utf8
        && let Some(exact) = pred.exact_case_sensitive_str()
    {
        let expected_len = col_meta.column_descr().type_length();
        if expected_len >= 0 && exact.len() != expected_len as usize {
            return true;
        }
    }

    let Ok(Some(sbbf)) = Sbbf::read_from_column_chunk(col_meta, reader) else {
        return false;
    };

    match (dt, col_meta.column_descr().physical_type()) {
        (DataType::Int8 | DataType::Int16 | DataType::Int32, PhysicalType::INT32) => pred
            .value_i64()
            .and_then(|v| i32::try_from(v).ok())
            .is_some_and(|v| !sbbf.check(&v)),
        (DataType::Int64, PhysicalType::INT64) => {
            pred.value_i64().is_some_and(|v| !sbbf.check(&v))
        }
        (DataType::UInt8 | DataType::UInt16 | DataType::UInt32, PhysicalType::INT32) => pred
            .value_u64()
            .and_then(|v| u32::try_from(v).ok())
            .is_some_and(|v| !sbbf.check(&(v as i32))),
        (DataType::UInt64, PhysicalType::INT64) => {
            pred.value_u64().is_some_and(|v| !sbbf.check(&(v as i64)))
        }
        (DataType::Float32, PhysicalType::FLOAT) => pred
            .value_f64()
            .map(|v| v as f32)
            .filter(|v| v.is_finite())
            .is_some_and(|v| {
                if v == 0.0 {
                    !sbbf.check(&0.0_f32) && !sbbf.check(&(-0.0_f32))
                } else {
                    !sbbf.check(&v)
                }
            }),
        (DataType::Float64, PhysicalType::DOUBLE) => pred
            .value_f64()
            .filter(|v| v.is_finite())
            .is_some_and(|v| {
                if v == 0.0 {
                    !sbbf.check(&0.0_f64) && !sbbf.check(&(-0.0_f64))
                } else {
                    !sbbf.check(&v)
                }
            }),
        (_, PhysicalType::BYTE_ARRAY | PhysicalType::FIXED_LEN_BYTE_ARRAY)
            if is_text_type(dt) || (binary_as_utf8 && is_binary_type(dt)) =>
        {
            pred.exact_case_sensitive_str()
                .is_some_and(|exact| !sbbf.check(exact.as_bytes()))
        }
        _ => false,
    }
}

fn is_all_dictionary_encoded(col_meta: &ColumnChunkMetaData) -> bool {
    if col_meta.dictionary_page_offset().is_none() {
        return false;
    }
    if let Some(mask) = col_meta.page_encoding_stats_mask() {
        return mask.is_only(Encoding::PLAIN_DICTIONARY)
            || mask.is_only(Encoding::RLE_DICTIONARY);
    }
    if let Some(stats) = col_meta.page_encoding_stats() {
        let mut saw_data_page = false;
        for s in stats {
            if matches!(s.page_type, PageType::DATA_PAGE | PageType::DATA_PAGE_V2) {
                saw_data_page = true;
                if !matches!(
                    s.encoding,
                    Encoding::PLAIN_DICTIONARY | Encoding::RLE_DICTIONARY
                ) {
                    return false;
                }
            }
        }
        return saw_data_page;
    }
    false
}

fn dictionary_can_prune_leaf<R: ChunkReader + 'static>(
    reader: &SharedChunkReader<R>,
    col_meta: &ColumnChunkMetaData,
    num_rows: usize,
    dt: &DataType,
    binary_as_utf8: bool,
    matches_str: impl Fn(&str) -> bool,
) -> bool {
    let is_binary_leaf = binary_as_utf8 && is_binary_type(dt);
    if !is_text_type(dt) && !is_binary_leaf {
        return false;
    }
    let phys = col_meta.column_descr().physical_type();
    if phys != PhysicalType::BYTE_ARRAY
        && !(is_binary_leaf && phys == PhysicalType::FIXED_LEN_BYTE_ARRAY)
    {
        return false;
    }
    if !is_all_dictionary_encoded(col_meta) {
        return false;
    }

    let Ok(mut page_reader) =
        SerializedPageReader::new(Arc::clone(&reader.0), col_meta, num_rows, None)
    else {
        return false;
    };
    let Ok(Some(Page::DictionaryPage {
        buf,
        num_values,
        encoding,
        ..
    })) = page_reader.get_next_page()
    else {
        return false;
    };
    if !matches!(encoding, Encoding::PLAIN | Encoding::PLAIN_DICTIONARY) {
        return false;
    }

    let Ok(count) = usize::try_from(num_values) else {
        return false;
    };
    let raw = buf.as_ref();
    let elem_len = col_meta.column_descr().type_length();
    dictionary_bytes_can_prune(phys, raw, count, elem_len, is_binary_leaf, matches_str)
}

fn dictionary_bytes_can_prune(
    phys: PhysicalType,
    raw: &[u8],
    count: usize,
    elem_len: i32,
    is_binary_leaf: bool,
    matches_str: impl Fn(&str) -> bool,
) -> bool {
    match phys {
        PhysicalType::BYTE_ARRAY => {
            let mut pos = 0usize;
            for _ in 0..count {
                let Some(len_end) = pos.checked_add(4) else {
                    return false;
                };
                let Some(len_bytes) = raw.get(pos..len_end) else {
                    return false;
                };
                let Ok(len) = usize::try_from(u32::from_le_bytes(len_bytes.try_into().unwrap()))
                else {
                    return false;
                };
                pos = len_end;
                let Some(item_end) = pos.checked_add(len) else {
                    return false;
                };
                let Some(item) = raw.get(pos..item_end) else {
                    return false;
                };
                pos = item_end;
                match std::str::from_utf8(item) {
                    Ok(s) => {
                        if matches_str(s) {
                            return false;
                        }
                    }
                    Err(_) if is_binary_leaf => {}
                    Err(_) => return false,
                }
            }
            true
        }
        PhysicalType::FIXED_LEN_BYTE_ARRAY => {
            let Ok(width) = usize::try_from(elem_len) else {
                return false;
            };
            if width == 0 {
                return false;
            }
            let Some(total) = count.checked_mul(width) else {
                return false;
            };
            if raw.len() < total {
                return false;
            }
            for item in raw[..total].chunks_exact(width) {
                match std::str::from_utf8(item) {
                    Ok(s) => {
                        if matches_str(s) {
                            return false;
                        }
                    }
                    Err(_) if is_binary_leaf => {}
                    Err(_) => return false,
                }
            }
            true
        }
        _ => false,
    }
}

fn should_prune_leaf_for_pattern<R: ChunkReader + 'static>(
    reader: &SharedChunkReader<R>,
    col_meta: &ColumnChunkMetaData,
    num_rows: usize,
    arrow_type: Option<&DataType>,
    matcher: &Matcher,
    binary_as_utf8: bool,
) -> bool {
    if is_column_all_null(col_meta) {
        return true;
    }
    arrow_type.is_some_and(|dt| {
        dictionary_can_prune_leaf(reader, col_meta, num_rows, dt, binary_as_utf8, |s| {
            matcher.is_match(s)
        })
    })
}

fn should_prune_leaf_for_where<R: ChunkReader + 'static>(
    reader: &SharedChunkReader<R>,
    col_meta: &ColumnChunkMetaData,
    num_rows: usize,
    arrow_type: Option<&DataType>,
    pred: &FieldPredicate,
    binary_as_utf8: bool,
) -> bool {
    if is_column_all_null(col_meta) {
        return true;
    }
    let Some(dt) = arrow_type else {
        return false;
    };
    if stats_prune_where_leaf(col_meta, dt, pred, binary_as_utf8) {
        return true;
    }
    if bloom_prune_where_leaf(reader, col_meta, dt, pred, binary_as_utf8) {
        return true;
    }
    dictionary_can_prune_leaf(reader, col_meta, num_rows, dt, binary_as_utf8, |s| {
        pred.matches_str(s)
    })
}

pub(super) fn prune_parquet_row_groups<R: ChunkReader + 'static>(
    reader: &SharedChunkReader<R>,
    reader_meta: &ArrowReaderMetadata,
    leaf_plan: &ParquetLeafPlan,
    query: &SearchQuery,
    binary_as_utf8: bool,
    cancel: &AtomicBool,
) -> Vec<(usize, u64, ProjectionMask)> {
    let pq_meta = reader_meta.metadata();
    let pq_schema = reader_meta.parquet_schema();
    let mut kept = Vec::with_capacity(pq_meta.num_row_groups());
    let mut row_offset = 0u64;

    for (rg_idx, rg) in pq_meta.row_groups().iter().enumerate() {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        let Ok(rg_rows_u64) = u64::try_from(rg.num_rows()) else {
            let base_proj = match leaf_plan {
                ParquetLeafPlan::Pattern {
                    base_projection, ..
                }
                | ParquetLeafPlan::Where {
                    base_projection, ..
                } => base_projection.clone(),
            };
            kept.push((rg_idx, row_offset, base_proj));
            continue;
        };
        let rg_rows_usize = usize::try_from(rg.num_rows()).ok();

        match (query, leaf_plan) {
            (
                SearchQuery::Pattern(matcher),
                ParquetLeafPlan::Pattern {
                    base_projection,
                    leaves,
                    leaf_aligned,
                },
            ) => {
                if !*leaf_aligned || leaves.is_empty() {
                    kept.push((rg_idx, row_offset, base_projection.clone()));
                } else {
                    let mut surviving = Vec::with_capacity(leaves.len());
                    for leaf in leaves {
                        let col_meta = rg.column(leaf.leaf_idx);
                        if !rg_rows_usize.is_some_and(|n| {
                            should_prune_leaf_for_pattern(
                                reader,
                                col_meta,
                                n,
                                leaf.arrow_type.as_ref(),
                                matcher,
                                binary_as_utf8,
                            )
                        }) {
                            surviving.push(leaf.leaf_idx);
                        }
                    }
                    if !surviving.is_empty() {
                        let proj = if surviving.len() == leaves.len() {
                            base_projection.clone()
                        } else {
                            ProjectionMask::leaves(pq_schema, surviving)
                        };
                        kept.push((rg_idx, row_offset, proj));
                    }
                }
            }
            (
                SearchQuery::Where(preds),
                ParquetLeafPlan::Where {
                    base_projection,
                    per_pred_leaves,
                },
            ) => {
                let mut skip_rg = false;
                if per_pred_leaves.len() == preds.len() {
                    for (pred, pred_leaves) in preds.iter().zip(per_pred_leaves.iter()) {
                        if pred_leaves.is_empty() {
                            continue;
                        }
                        let all_pruned = pred_leaves.iter().all(|leaf| {
                            let col_meta = rg.column(leaf.leaf_idx);
                            rg_rows_usize.is_some_and(|n| {
                                should_prune_leaf_for_where(
                                    reader,
                                    col_meta,
                                    n,
                                    leaf.arrow_type.as_ref(),
                                    pred,
                                    binary_as_utf8,
                                )
                            })
                        });
                        if all_pruned {
                            skip_rg = true;
                            break;
                        }
                    }
                }
                if !skip_rg {
                    kept.push((rg_idx, row_offset, base_projection.clone()));
                }
            }
            _ => unreachable!(),
        }

        row_offset = row_offset.saturating_add(rg_rows_u64);
    }

    kept
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dictionary_bytes_can_prune_handles_corrupt_lengths_and_overflow() {
        // Huge u32::MAX length must return false without panicking or wrapping
        let mut corrupt = Vec::new();
        corrupt.extend_from_slice(&u32::MAX.to_le_bytes());
        corrupt.extend_from_slice(b"abc");
        assert!(!dictionary_bytes_can_prune(
            PhysicalType::BYTE_ARRAY,
            &corrupt,
            1,
            0,
            false,
            |_| false,
        ));

        // Truncated length header must return false
        assert!(!dictionary_bytes_can_prune(
            PhysicalType::BYTE_ARRAY,
            &[1, 2],
            1,
            0,
            false,
            |_| false,
        ));

        // Valid entry that doesn't match allows pruning
        let mut valid = Vec::new();
        valid.extend_from_slice(&3u32.to_le_bytes());
        valid.extend_from_slice(b"foo");
        assert!(dictionary_bytes_can_prune(
            PhysicalType::BYTE_ARRAY,
            &valid,
            1,
            0,
            false,
            |s| s == "bar",
        ));

        // Negative or zero FIXED_LEN_BYTE_ARRAY width must return false
        assert!(!dictionary_bytes_can_prune(
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            b"abcd",
            1,
            -1,
            false,
            |_| false,
        ));
        assert!(!dictionary_bytes_can_prune(
            PhysicalType::FIXED_LEN_BYTE_ARRAY,
            b"abcd",
            1,
            0,
            false,
            |_| false,
        ));
    }
}
