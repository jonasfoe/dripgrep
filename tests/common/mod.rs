#![allow(dead_code, unused_imports)]

pub use std::collections::HashMap;
pub use std::fs::{self, File};
pub use std::io::{BufRead, BufReader};
pub use std::ops::ControlFlow;
pub use std::path::{Path, PathBuf};
pub use std::process::{Command, Stdio};
pub use std::sync::Arc;
pub use std::sync::atomic::AtomicBool;

pub use arrow_array::types::Int32Type;
pub use arrow_array::{
    ArrayRef, DictionaryArray, Float64Array, Int64Array, LargeStringArray, RecordBatch,
    StringArray, StringViewArray,
};
pub use arrow_ipc::writer::{FileWriter, StreamWriter};
pub use arrow_schema::{DataType, Field, Schema};
pub use parquet::arrow::ArrowWriter;
pub use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
pub use serde_json::Value;
pub use tempfile::tempdir;

pub use dripgrep::credentials::PasswordConfig;
pub use dripgrep::format::SearchScope;
pub use dripgrep::matcher::MatcherOptions;
pub use dripgrep::model::{Format, MatchKind, SearchEvent, WarningCode};
pub use dripgrep::output::{OutputFormat, Printer};
pub use dripgrep::{SearchConfig, search_paths, search_paths_cancellable};

pub fn build_fixture_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("score", DataType::Float64, false),
        Field::new("email", DataType::Utf8, true),
        Field::new("notes", DataType::LargeUtf8, true),
        Field::new("tag_view", DataType::Utf8View, true),
        Field::new(
            "country_dict",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            true,
        ),
    ]));

    let id: ArrayRef = Arc::new(Int64Array::from(vec![101, 102, 103, 104]));
    let score: ArrayRef = Arc::new(Float64Array::from(vec![1.5, 2.5, 3.5, 4.5]));
    let email: ArrayRef = Arc::new(StringArray::from(vec![
        Some("alice@example.org"),
        None,
        Some("bob+email@berlin.de"),
        Some("carol@paris.fr"),
    ]));
    let notes: ArrayRef = Arc::new(LargeStringArray::from(vec![
        Some("Loves 101 dalmatians"),
        Some("Alpha-42 note"),
        None,
        Some("Plain text"),
    ]));
    let tag_view: ArrayRef = Arc::new(StringViewArray::from(vec![
        Some("vip"),
        Some("germany-west"),
        Some("regular"),
        None,
    ]));
    let dict_arr: DictionaryArray<Int32Type> =
        vec![Some("France"), Some("Germany"), Some("France"), None]
            .into_iter()
            .collect();
    let country_dict: ArrayRef = Arc::new(dict_arr);

    RecordBatch::try_new(
        schema,
        vec![id, score, email, notes, tag_view, country_dict],
    )
    .expect("valid fixture batch")
}

pub fn write_parquet(path: &Path, batch: &RecordBatch) {
    let file = File::create(path).expect("create parquet file");
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).expect("parquet writer");
    writer.write(batch).expect("write batch");
    writer.close().expect("close parquet");
}

pub fn write_arrow_file(path: &Path, batch: &RecordBatch) {
    let file = File::create(path).expect("create arrow file");
    let mut writer = FileWriter::try_new(file, &batch.schema()).expect("arrow file writer");
    writer.write(batch).expect("write arrow batch");
    writer.finish().expect("finish arrow file");
}

pub fn write_arrow_stream(path: &Path, batch: &RecordBatch) {
    let file = File::create(path).expect("create arrow stream");
    let mut writer = StreamWriter::try_new(file, &batch.schema()).expect("arrow stream writer");
    writer.write(batch).expect("write arrow stream batch");
    writer.finish().expect("finish arrow stream");
}

pub fn collect_events(config: &SearchConfig) -> Vec<SearchEvent> {
    let mut events = Vec::new();
    search_paths(config, &mut |ev| events.push(ev)).expect("search succeeds");
    events
}

pub fn write_multi_row_group_parquet(path: &Path, groups: usize) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("city", DataType::Utf8, false),
    ]));

    let file = File::create(path).expect("create multi-rg parquet");
    let mut writer = ArrowWriter::try_new(file, schema.clone(), None).expect("parquet writer");

    for g in 0..groups {
        let base = (g * 4) as i64;
        let ids: ArrayRef = Arc::new(Int64Array::from(vec![base, base + 1, base + 2, base + 3]));
        let cities: ArrayRef = Arc::new(StringArray::from(vec![
            format!("berlin-rg{g}-0"),
            format!("paris-rg{g}-1"),
            format!("berlin-rg{g}-2"),
            format!("madrid-rg{g}-3"),
        ]));
        let batch = RecordBatch::try_new(schema.clone(), vec![ids, cities]).unwrap();
        writer.write(&batch).unwrap();
        writer.flush().unwrap();
    }
    writer.close().unwrap();

    let check = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap();
    assert_eq!(check.metadata().num_row_groups(), groups);
}

pub fn write_gz(path: &Path, chunks: &[&[u8]]) {
    use flate2::Compression;
    use flate2::write::GzEncoder;
    use std::io::Write;

    let mut file = File::create(path).expect("create gz file");
    for chunk in chunks {
        let mut encoder = GzEncoder::new(&mut file, Compression::default());
        encoder.write_all(chunk).expect("write gz chunk");
        encoder.finish().expect("finish gz member");
    }
}

pub fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &b in data {
        crc ^= u32::from(b);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

pub fn build_stored_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut central = Vec::new();

    for (name, data) in entries {
        let name_bytes = name.as_bytes();
        let crc = crc32_ieee(data);
        let size = u32::try_from(data.len()).unwrap();
        let name_len = u16::try_from(name_bytes.len()).unwrap();
        let local_offset = u32::try_from(out.len()).unwrap();

        // Local file header
        out.extend_from_slice(&0x0403_4b50u32.to_le_bytes());
        out.extend_from_slice(&20u16.to_le_bytes()); // version needed
        out.extend_from_slice(&0u16.to_le_bytes()); // flags
        out.extend_from_slice(&0u16.to_le_bytes()); // method = store
        out.extend_from_slice(&0u16.to_le_bytes()); // mod time
        out.extend_from_slice(&0u16.to_le_bytes()); // mod date
        out.extend_from_slice(&crc.to_le_bytes());
        out.extend_from_slice(&size.to_le_bytes());
        out.extend_from_slice(&size.to_le_bytes());
        out.extend_from_slice(&name_len.to_le_bytes());
        out.extend_from_slice(&0u16.to_le_bytes()); // extra len
        out.extend_from_slice(name_bytes);
        out.extend_from_slice(data);

        // Central directory header
        central.extend_from_slice(&0x0201_4b50u32.to_le_bytes());
        central.extend_from_slice(&20u16.to_le_bytes()); // version made by
        central.extend_from_slice(&20u16.to_le_bytes()); // version needed
        central.extend_from_slice(&0u16.to_le_bytes()); // flags
        central.extend_from_slice(&0u16.to_le_bytes()); // method = store
        central.extend_from_slice(&0u16.to_le_bytes()); // mod time
        central.extend_from_slice(&0u16.to_le_bytes()); // mod date
        central.extend_from_slice(&crc.to_le_bytes());
        central.extend_from_slice(&size.to_le_bytes());
        central.extend_from_slice(&size.to_le_bytes());
        central.extend_from_slice(&name_len.to_le_bytes());
        central.extend_from_slice(&0u16.to_le_bytes()); // extra len
        central.extend_from_slice(&0u16.to_le_bytes()); // comment len
        central.extend_from_slice(&0u16.to_le_bytes()); // disk number
        central.extend_from_slice(&0u16.to_le_bytes()); // internal attrs
        central.extend_from_slice(&0u32.to_le_bytes()); // external attrs
        central.extend_from_slice(&local_offset.to_le_bytes());
        central.extend_from_slice(name_bytes);
    }

    let cd_offset = u32::try_from(out.len()).unwrap();
    let cd_size = u32::try_from(central.len()).unwrap();
    let count = u16::try_from(entries.len()).unwrap();
    out.extend_from_slice(&central);

    // End of central directory
    out.extend_from_slice(&0x0605_4b50u32.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&count.to_le_bytes());
    out.extend_from_slice(&cd_size.to_le_bytes());
    out.extend_from_slice(&cd_offset.to_le_bytes());
    out.extend_from_slice(&0u16.to_le_bytes());

    out
}

pub fn build_minimal_xlsx_bytes() -> Vec<u8> {
    let content_types = br#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
  <Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
  <Override PartName="/xl/worksheets/sheet2.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
</Types>"#;

    let rels = br#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>"#;

    let workbook = br#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets>
    <sheet name="Users" sheetId="1" r:id="rId1"/>
    <sheet name="Orders" sheetId="2" r:id="rId2"/>
  </sheets>
</workbook>"#;

    let workbook_rels = br#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
  <Relationship Id="rId2" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet2.xml"/>
</Relationships>"#;

    let sheet1 = br#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>
    <row r="1">
      <c r="A1" t="inlineStr"><is><t>id</t></is></c>
      <c r="B1" t="inlineStr"><is><t>email</t></is></c>
      <c r="C1" t="inlineStr"><is><t>active</t></is></c>
    </row>
    <row r="2">
      <c r="A2"><v>36</v></c>
      <c r="B2" t="inlineStr"><is><t>hannah@berlin.de</t></is></c>
      <c r="C2" t="b"><v>1</v></c>
    </row>
    <row r="3">
      <c r="A3"><v>38</v></c>
      <c r="B3" t="inlineStr"><is><t>niklas@paris.fr</t></is></c>
      <c r="C3" t="b"><v>0</v></c>
    </row>
  </sheetData>
</worksheet>"#;

    let sheet2 = br#"<?xml version="1.0" encoding="UTF-8" standalone="yes"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>
    <row r="1">
      <c r="A1" t="inlineStr"><is><t>user_id</t></is></c>
      <c r="B1" t="inlineStr"><is><t>status</t></is></c>
    </row>
    <row r="2">
      <c r="A2"><v>36</v></c>
      <c r="B2" t="inlineStr"><is><t>failed</t></is></c>
    </row>
    <row r="3">
      <c r="A3"><v>36</v></c>
      <c r="B3" t="inlineStr"><is><t>ok</t></is></c>
    </row>
  </sheetData>
</worksheet>"#;

    build_stored_zip(&[
        ("[Content_Types].xml", content_types),
        ("_rels/.rels", rels),
        ("xl/workbook.xml", workbook),
        ("xl/_rels/workbook.xml.rels", workbook_rels),
        ("xl/worksheets/sheet1.xml", sheet1),
        ("xl/worksheets/sheet2.xml", sheet2),
    ])
}

pub fn write_minimal_xlsx(path: &Path) {
    fs::write(path, build_minimal_xlsx_bytes()).unwrap();
}

pub fn build_two_rg_parquet_bytes() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new(
        "email",
        DataType::Utf8,
        false,
    )]));
    let b1 = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec!["alice@example.org"]))],
    )
    .unwrap();
    let b2 = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec!["bob+email@berlin.de"]))],
    )
    .unwrap();

    let mut buf = Vec::new();
    let mut writer = ArrowWriter::try_new(&mut buf, schema, None).unwrap();
    writer.write(&b1).unwrap();
    writer.flush().unwrap();
    writer.write(&b2).unwrap();
    writer.close().unwrap();
    buf
}

pub fn build_sqlite_bytes() -> Vec<u8> {
    let dir = tempdir().unwrap();
    let path = dir.path().join("sample.sqlite");
    let conn = rusqlite::Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE users (id INTEGER, email TEXT);
         INSERT INTO users VALUES (1, 'sqlite@berlin.de');",
    )
    .unwrap();
    drop(conn);
    fs::read(&path).unwrap()
}

#[cfg(feature = "duckdb")]
pub fn build_duckdb_bytes() -> Vec<u8> {
    let dir = tempdir().unwrap();
    let path = dir.path().join("sample.duckdb");
    let conn = duckdb::Connection::open(&path).unwrap();
    conn.execute_batch(
        "CREATE TABLE users (id INTEGER, email VARCHAR);
         INSERT INTO users VALUES (2, 'duck@berlin.de');",
    )
    .unwrap();
    drop(conn);
    fs::read(&path).unwrap()
}

pub fn add_tar_bytes(builder: &mut tar::Builder<Vec<u8>>, name: &str, data: &[u8]) {
    let mut header = tar::Header::new_gnu();
    header.set_size(data.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    builder.append_data(&mut header, name, data).unwrap();
}

pub fn build_zip_with_options(entries: &[(&str, &[u8], zip::write::SimpleFileOptions)]) -> Vec<u8> {
    let mut cursor = std::io::Cursor::new(Vec::new());
    {
        let mut writer = zip::ZipWriter::new(&mut cursor);
        for (name, data, opts) in entries {
            writer.start_file(*name, *opts).unwrap();
            std::io::Write::write_all(&mut writer, data).unwrap();
        }
        writer.finish().unwrap();
    }
    cursor.into_inner()
}

pub fn sorted_match_signatures(
    events: &[SearchEvent],
) -> Vec<(PathBuf, Vec<String>, Option<String>, &'static str)> {
    let mut out: Vec<_> = events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                path,
                archive_path,
                table,
                kind,
                ..
            } => {
                let k = match kind {
                    MatchKind::Table { .. } => "table",
                    MatchKind::Schema { .. } => "schema",
                    MatchKind::Value { .. } => "value",
                    MatchKind::Metadata { .. } => "metadata",
                };
                Some((path.clone(), archive_path.clone(), table.clone(), k))
            }
            _ => None,
        })
        .collect();
    out.sort();
    out
}
