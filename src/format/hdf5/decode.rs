use hdf5_pure::{
    CompoundMember, DType, Dataset, Datatype, DatatypeByteOrder, EnumMember, StringPadding,
    VariableLengthType,
};

use crate::error::DripError;

pub(super) const MAX_MATRIX_ELEMENTS: u64 = 1_000_000;
pub(super) const SCALAR_VALUE_COLUMN: &str = "value";

#[derive(Clone)]
pub(super) enum ColumnCellValue {
    Text(String),
    Int(i64),
    UInt(u64),
    Float32(f32),
    Float(f64),
    Missing,
}

pub(super) enum StandaloneData {
    Strings(Vec<Option<String>>),
    Ints(Vec<i64>),
    UInts(Vec<u64>),
    Floats32(Vec<f32>),
    Floats(Vec<f64>),
}

pub(super) fn read_standalone_cells(
    ds: &Dataset,
    dtype: &DType,
) -> Result<Vec<ColumnCellValue>, DripError> {
    match read_typed_data(ds, dtype, true)? {
        StandaloneData::Strings(vals) => Ok(vals
            .into_iter()
            .map(|o| o.map_or(ColumnCellValue::Missing, ColumnCellValue::Text))
            .collect()),
        StandaloneData::Ints(vals) => Ok(vals.into_iter().map(ColumnCellValue::Int).collect()),
        StandaloneData::UInts(vals) => Ok(vals.into_iter().map(ColumnCellValue::UInt).collect()),
        StandaloneData::Floats32(vals) => {
            Ok(vals.into_iter().map(ColumnCellValue::Float32).collect())
        }
        StandaloneData::Floats(vals) => Ok(vals.into_iter().map(ColumnCellValue::Float).collect()),
    }
}

pub(super) fn read_dataset_text_values(
    ds: &Dataset,
    include_numeric: bool,
) -> Result<Vec<Option<String>>, DripError> {
    let dtype = ds.dtype().map_err(|e| DripError::Hdf5(e.to_string()))?;
    match read_typed_data(ds, &dtype, include_numeric)? {
        StandaloneData::Strings(vals) => Ok(vals),
        StandaloneData::Ints(vals) => Ok(vals.into_iter().map(|v| Some(v.to_string())).collect()),
        StandaloneData::UInts(vals) => Ok(vals.into_iter().map(|v| Some(v.to_string())).collect()),
        StandaloneData::Floats32(vals) => Ok(vals
            .into_iter()
            .map(|v| v.is_finite().then(|| v.to_string()))
            .collect()),
        StandaloneData::Floats(vals) => Ok(vals
            .into_iter()
            .map(|v| v.is_finite().then(|| v.to_string()))
            .collect()),
    }
}

fn read_typed_data(
    ds: &Dataset,
    dtype: &DType,
    include_numeric: bool,
) -> Result<StandaloneData, DripError> {
    let map_err = |e: hdf5_pure::Error| DripError::Hdf5(e.to_string());
    match dtype {
        DType::String | DType::VariableLengthString => Ok(StandaloneData::Strings(
            ds.read_string()
                .map_err(map_err)?
                .into_iter()
                .map(Some)
                .collect(),
        )),
        DType::Enum(variants) => {
            let dt = ds.datatype().map_err(map_err)?;
            let raw = ds.read_raw().map_err(map_err)?;
            let vals = decode_enum_dataset(&raw, &dt, variants);
            Ok(StandaloneData::Strings(vals))
        }
        DType::I8 if include_numeric => Ok(StandaloneData::Ints(
            ds.read_i8()
                .map_err(map_err)?
                .into_iter()
                .map(i64::from)
                .collect(),
        )),
        DType::I16 if include_numeric => Ok(StandaloneData::Ints(
            ds.read_i16()
                .map_err(map_err)?
                .into_iter()
                .map(i64::from)
                .collect(),
        )),
        DType::I32 if include_numeric => Ok(StandaloneData::Ints(
            ds.read_i32()
                .map_err(map_err)?
                .into_iter()
                .map(i64::from)
                .collect(),
        )),
        DType::I64 if include_numeric => Ok(StandaloneData::Ints(ds.read_i64().map_err(map_err)?)),
        DType::U8 if include_numeric => Ok(StandaloneData::UInts(
            ds.read_u8()
                .map_err(map_err)?
                .into_iter()
                .map(u64::from)
                .collect(),
        )),
        DType::U16 if include_numeric => Ok(StandaloneData::UInts(
            ds.read_u16()
                .map_err(map_err)?
                .into_iter()
                .map(u64::from)
                .collect(),
        )),
        DType::U32 if include_numeric => Ok(StandaloneData::UInts(
            ds.read_u32()
                .map_err(map_err)?
                .into_iter()
                .map(u64::from)
                .collect(),
        )),
        DType::U64 if include_numeric => Ok(StandaloneData::UInts(ds.read_u64().map_err(map_err)?)),
        DType::F32 if include_numeric => {
            Ok(StandaloneData::Floats32(ds.read_f32().map_err(map_err)?))
        }
        DType::F64 if include_numeric => {
            Ok(StandaloneData::Floats(ds.read_f64().map_err(map_err)?))
        }
        _ => Ok(StandaloneData::Strings(Vec::new())),
    }
}

pub(super) fn read_codes_i64(ds: &Dataset) -> Result<Vec<i64>, DripError> {
    let dtype = ds.dtype().map_err(|e| DripError::Hdf5(e.to_string()))?;
    let map_err = |e: hdf5_pure::Error| DripError::Hdf5(e.to_string());
    match dtype {
        DType::I8 => Ok(ds
            .read_i8()
            .map_err(map_err)?
            .into_iter()
            .map(i64::from)
            .collect()),
        DType::I16 => Ok(ds
            .read_i16()
            .map_err(map_err)?
            .into_iter()
            .map(i64::from)
            .collect()),
        DType::I32 => Ok(ds
            .read_i32()
            .map_err(map_err)?
            .into_iter()
            .map(i64::from)
            .collect()),
        DType::I64 => ds.read_i64().map_err(map_err),
        DType::U8 => Ok(ds
            .read_u8()
            .map_err(map_err)?
            .into_iter()
            .map(i64::from)
            .collect()),
        DType::U16 => Ok(ds
            .read_u16()
            .map_err(map_err)?
            .into_iter()
            .map(i64::from)
            .collect()),
        DType::U32 => Ok(ds
            .read_u32()
            .map_err(map_err)?
            .into_iter()
            .map(i64::from)
            .collect()),
        DType::U64 => Ok(ds
            .read_u64()
            .map_err(map_err)?
            .into_iter()
            .map(|v| i64::try_from(v).unwrap_or(-1))
            .collect()),
        _ => Ok(Vec::new()),
    }
}

fn decode_enum_dataset(raw: &[u8], dt: &Datatype, variants: &[String]) -> Vec<Option<String>> {
    let Datatype::Enumeration {
        size,
        base_type,
        members,
    } = dt
    else {
        return Vec::new();
    };
    let elem_size = *size as usize;
    if elem_size == 0 {
        return Vec::new();
    }
    let _ = variants;
    raw.chunks_exact(elem_size)
        .map(|chunk| decode_enum_bytes(chunk, base_type, members))
        .collect()
}

pub(super) fn decode_compound_member_text(
    record: &[u8],
    member: &CompoundMember,
    include_numeric: bool,
) -> Option<String> {
    let offset = usize::try_from(member.byte_offset).ok()?;
    let slice = record.get(offset..)?;
    match &member.datatype {
        Datatype::String { size, padding, .. } => {
            let bytes = slice.get(..*size as usize)?;
            Some(decode_fixed_string(bytes, padding))
        }
        Datatype::Enumeration {
            size,
            base_type,
            members,
        } => {
            let bytes = slice.get(..*size as usize)?;
            decode_enum_bytes(bytes, base_type, members)
        }
        Datatype::FixedPoint(fp) if include_numeric => {
            let len = fp.size().get() as usize;
            let bytes = slice.get(..len)?;
            decode_fixed_point_cell(bytes, fp.layout().signed(), fp.byte_order()).map(|c| match c {
                ColumnCellValue::Int(v) => v.to_string(),
                ColumnCellValue::UInt(v) => v.to_string(),
                _ => String::new(),
            })
        }
        Datatype::FloatingPoint(fp) if include_numeric => {
            let len = fp.size().get() as usize;
            let bytes = slice.get(..len)?;
            match decode_float_cell(bytes, fp.byte_order())? {
                ColumnCellValue::Float32(f) => f.is_finite().then(|| f.to_string()),
                ColumnCellValue::Float(f) => f.is_finite().then(|| f.to_string()),
                _ => None,
            }
        }
        _ => None,
    }
}

pub(super) fn decode_compound_member_cell(
    record: &[u8],
    member: &CompoundMember,
) -> ColumnCellValue {
    let Ok(offset) = usize::try_from(member.byte_offset) else {
        return ColumnCellValue::Missing;
    };
    let Some(slice) = record.get(offset..) else {
        return ColumnCellValue::Missing;
    };
    match &member.datatype {
        Datatype::String { size, padding, .. } => slice
            .get(..*size as usize)
            .map_or(ColumnCellValue::Missing, |bytes| {
                ColumnCellValue::Text(decode_fixed_string(bytes, padding))
            }),
        Datatype::Enumeration {
            size,
            base_type,
            members,
        } => slice
            .get(..*size as usize)
            .and_then(|bytes| decode_enum_bytes(bytes, base_type, members))
            .map_or(ColumnCellValue::Missing, ColumnCellValue::Text),
        Datatype::FixedPoint(fp) => {
            let len = fp.size().get() as usize;
            slice
                .get(..len)
                .and_then(|b| decode_fixed_point_cell(b, fp.layout().signed(), fp.byte_order()))
                .unwrap_or(ColumnCellValue::Missing)
        }
        Datatype::FloatingPoint(fp) => {
            let len = fp.size().get() as usize;
            slice
                .get(..len)
                .and_then(|b| decode_float_cell(b, fp.byte_order()))
                .filter(|c| match c {
                    ColumnCellValue::Float32(f) => f.is_finite(),
                    ColumnCellValue::Float(f) => f.is_finite(),
                    _ => false,
                })
                .unwrap_or(ColumnCellValue::Missing)
        }
        _ => ColumnCellValue::Missing,
    }
}

fn decode_fixed_string(bytes: &[u8], padding: &StringPadding) -> String {
    let trimmed = match padding {
        StringPadding::NullTerminate => {
            let end = bytes.iter().position(|&b| b == 0).unwrap_or(bytes.len());
            &bytes[..end]
        }
        StringPadding::NullPad => {
            let end = bytes.iter().rposition(|&b| b != 0).map_or(0, |idx| idx + 1);
            &bytes[..end]
        }
        StringPadding::SpacePad => {
            let end = bytes
                .iter()
                .rposition(|&b| b != b' ' && b != 0)
                .map_or(0, |idx| idx + 1);
            &bytes[..end]
        }
    };
    String::from_utf8_lossy(trimmed).into_owned()
}

fn decode_enum_bytes(
    bytes: &[u8],
    _base_type: &Datatype,
    members: &[EnumMember],
) -> Option<String> {
    members
        .iter()
        .find(|m| m.value.as_slice() == bytes)
        .map(|m| m.name.clone())
}

fn decode_fixed_point_cell(
    bytes: &[u8],
    signed: bool,
    byte_order: DatatypeByteOrder,
) -> Option<ColumnCellValue> {
    let le = match byte_order {
        DatatypeByteOrder::LittleEndian => true,
        DatatypeByteOrder::BigEndian => false,
        DatatypeByteOrder::Vax => return None,
    };
    match (signed, bytes.len()) {
        (true, 1) => Some(ColumnCellValue::Int(i64::from(bytes[0] as i8))),
        (true, 2) => {
            let arr: [u8; 2] = bytes.try_into().ok()?;
            let v = if le {
                i16::from_le_bytes(arr)
            } else {
                i16::from_be_bytes(arr)
            };
            Some(ColumnCellValue::Int(i64::from(v)))
        }
        (true, 4) => {
            let arr: [u8; 4] = bytes.try_into().ok()?;
            let v = if le {
                i32::from_le_bytes(arr)
            } else {
                i32::from_be_bytes(arr)
            };
            Some(ColumnCellValue::Int(i64::from(v)))
        }
        (true, 8) => {
            let arr: [u8; 8] = bytes.try_into().ok()?;
            let v = if le {
                i64::from_le_bytes(arr)
            } else {
                i64::from_be_bytes(arr)
            };
            Some(ColumnCellValue::Int(v))
        }
        (false, 1) => Some(ColumnCellValue::UInt(u64::from(bytes[0]))),
        (false, 2) => {
            let arr: [u8; 2] = bytes.try_into().ok()?;
            let v = if le {
                u16::from_le_bytes(arr)
            } else {
                u16::from_be_bytes(arr)
            };
            Some(ColumnCellValue::UInt(u64::from(v)))
        }
        (false, 4) => {
            let arr: [u8; 4] = bytes.try_into().ok()?;
            let v = if le {
                u32::from_le_bytes(arr)
            } else {
                u32::from_be_bytes(arr)
            };
            Some(ColumnCellValue::UInt(u64::from(v)))
        }
        (false, 8) => {
            let arr: [u8; 8] = bytes.try_into().ok()?;
            let v = if le {
                u64::from_le_bytes(arr)
            } else {
                u64::from_be_bytes(arr)
            };
            Some(ColumnCellValue::UInt(v))
        }
        _ => None,
    }
}

fn decode_float_cell(bytes: &[u8], byte_order: DatatypeByteOrder) -> Option<ColumnCellValue> {
    let le = match byte_order {
        DatatypeByteOrder::LittleEndian => true,
        DatatypeByteOrder::BigEndian => false,
        DatatypeByteOrder::Vax => return None,
    };
    match bytes.len() {
        4 => {
            let arr: [u8; 4] = bytes.try_into().ok()?;
            let v = if le {
                f32::from_le_bytes(arr)
            } else {
                f32::from_be_bytes(arr)
            };
            Some(ColumnCellValue::Float32(v))
        }
        8 => {
            let arr: [u8; 8] = bytes.try_into().ok()?;
            let v = if le {
                f64::from_le_bytes(arr)
            } else {
                f64::from_be_bytes(arr)
            };
            Some(ColumnCellValue::Float(v))
        }
        _ => None,
    }
}

pub(super) fn is_text_like_dtype(dtype: &DType) -> bool {
    matches!(
        dtype,
        DType::String | DType::VariableLengthString | DType::Enum(_)
    )
}

pub(super) fn is_text_like_datatype(dt: &Datatype) -> bool {
    matches!(
        dt,
        Datatype::String { .. }
            | Datatype::Enumeration { .. }
            | Datatype::VariableLength(VariableLengthType::String(_))
    )
}

pub(super) fn format_dtype(dtype: &DType, shape: &[u64]) -> String {
    let base = match dtype {
        DType::F32 => "float32",
        DType::F64 => "float64",
        DType::I8 => "int8",
        DType::I16 => "int16",
        DType::I32 => "int32",
        DType::I64 => "int64",
        DType::U8 => "uint8",
        DType::U16 => "uint16",
        DType::U32 => "uint32",
        DType::U64 => "uint64",
        DType::String | DType::VariableLengthString => "string",
        DType::ObjectReference => "ref",
        DType::Compound(_) => "compound",
        DType::Enum(_) => "enum",
        DType::Array(_, _) => "array",
        DType::Other(_) => "other",
        _ => "other",
    };
    if shape.len() >= 2 {
        let dims: Vec<String> = shape.iter().map(u64::to_string).collect();
        format!("{base}[{}]", dims.join("x"))
    } else {
        base.to_owned()
    }
}

pub(super) fn format_datatype(dt: &Datatype) -> String {
    match dt {
        Datatype::FixedPoint(fp) => {
            let sign = if fp.layout().signed() { "int" } else { "uint" };
            format!("{sign}{}", u64::from(fp.size().get()) * 8)
        }
        Datatype::FloatingPoint(fp) => format!("float{}", u64::from(fp.size().get()) * 8),
        Datatype::String { .. } | Datatype::VariableLength(VariableLengthType::String(_)) => {
            "string".to_owned()
        }
        Datatype::Enumeration { .. } => "enum".to_owned(),
        Datatype::Compound { .. } => "compound".to_owned(),
        Datatype::Array { .. } | Datatype::VariableLength(VariableLengthType::Sequence { .. }) => {
            "array".to_owned()
        }
        _ => "other".to_owned(),
    }
}

pub(super) fn shape_element_count(shape: &[u64]) -> u64 {
    if shape.is_empty() {
        1
    } else {
        shape.iter().fold(1u64, |acc, &d| acc.saturating_mul(d))
    }
}
