#![allow(unused_imports)]

mod common;

use std::io::Write;

use common::*;
use dripgrep::head::{HeadConfig, HeadEvent, head_paths};
use flate2::Compression;
use flate2::write::GzEncoder;

fn build_head_parquet_with_nested(path: &Path) {
    use arrow_array::builder::{ListBuilder, StringBuilder, StructBuilder};
    use arrow_schema::Fields;

    let mut struct_builder = StructBuilder::from_fields(
        Fields::from(vec![Field::new("city", DataType::Utf8, true)]),
        2,
    );
    struct_builder
        .field_builder::<StringBuilder>(0)
        .unwrap()
        .append_value("Berlin");
    struct_builder.append(true);
    struct_builder
        .field_builder::<StringBuilder>(0)
        .unwrap()
        .append_value("Paris");
    struct_builder.append(true);

    let mut list_builder = ListBuilder::new(StringBuilder::new());
    list_builder.values().append_value("a");
    list_builder.values().append_value("b");
    list_builder.append(true);
    list_builder.values().append_value("c");
    list_builder.append(true);

    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "addr",
            DataType::Struct(Fields::from(vec![Field::new("city", DataType::Utf8, true)])),
            true,
        ),
        Field::new(
            "tags",
            DataType::List(Arc::new(Field::new("item", DataType::Utf8, true))),
            true,
        ),
        Field::new("raw", DataType::Binary, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(struct_builder.finish()),
            Arc::new(list_builder.finish()),
            Arc::new(arrow_array::BinaryArray::from_opt_vec(vec![
                Some(b"hello".as_slice()),
                None,
            ])),
        ],
    )
    .expect("valid nested parquet batch");
    write_parquet(path, &batch);
}

fn build_hdf5_head_fixture(path: &Path) {
    use hdf5_pure::{AttrValue, CompoundTypeBuilder, FileBuilder};

    let mut fb = FileBuilder::new();
    fb.create_group_with("obs", |obs| {
        obs.set_attr("encoding-type", AttrValue::String("dataframe".to_owned()));
        obs.set_attr(
            "column-order",
            AttrValue::StringArray(vec!["sample".to_owned(), "cell_type".to_owned()]),
        );
        obs.create_dataset("_index")
            .with_vlen_strings(&["c1", "c2", "c3"]);
        obs.create_dataset("sample")
            .with_vlen_strings(&["s1", "s2", "s3"]);
        obs.create_group_with("cell_type", |ct| {
            ct.set_attr("encoding-type", AttrValue::String("categorical".to_owned()));
            ct.create_dataset("categories")
                .with_vlen_strings(&["T", "B"]);
            ct.create_dataset("codes").with_data(&[0i8, 1, -1]);
            Ok(())
        })?;
        Ok(())
    })
    .unwrap();

    // Dense 2D matrix should be skipped by --head
    fb.create_dataset("X")
        .with_data(&[1.0f32, 2.0, 3.0, 4.0])
        .with_shape(&[2, 2]);

    // 1D compound dataset should preview as a table
    let mut rec_bytes = Vec::new();
    for (id, label) in [(10i64, b"alpha\0\0\0"), (20i64, b"beta\0\0\0\0")] {
        rec_bytes.extend_from_slice(&id.to_le_bytes());
        rec_bytes.extend_from_slice(label);
    }
    let compound_dt = CompoundTypeBuilder::new()
        .i64_field("id")
        .field(
            "label",
            hdf5_pure::Datatype::String(hdf5_pure::StringType::new(
                std::num::NonZeroU32::new(8).unwrap(),
                hdf5_pure::StringPadding::NullPad,
                hdf5_pure::CharacterSet::Utf8,
            )),
        )
        .build()
        .unwrap();
    fb.create_dataset("events").with_compound_data(
        hdf5_pure::Datatype::Compound(compound_dt),
        rec_bytes,
        2,
    );

    // 1D scalar dataset should preview as single-column "value" table
    fb.create_dataset("labels")
        .with_vlen_strings(&["l1", "l2", "l3"]);

    fs::write(path, fb.finish().unwrap()).unwrap();
}

#[test]
fn head_all_formats_filters_and_archives() {
    let dir = tempdir().expect("tempdir");

    // 1. CSV + CSV.gz + TSV
    let csv_path = dir.path().join("items.csv");
    fs::write(
        &csv_path,
        "\u{FEFF}id,name,note\n1,alpha,hello\n2,beta,\"\"\n3,gamma,world\n",
    )
    .unwrap();
    let csv_gz_path = dir.path().join("items.csv.gz");
    {
        let mut gz = GzEncoder::new(File::create(&csv_gz_path).unwrap(), Compression::default());
        gz.write_all(b"k,v\na,1\nb,2\nc,3\n").unwrap();
        gz.finish().unwrap();
    }
    let tsv_path = dir.path().join("pairs.tsv");
    fs::write(&tsv_path, "left\tright\nfoo\tbar\nbaz\tqux\n").unwrap();

    // 2. Parquet (multi-row-group + nested/binary)
    let pq_multi = dir.path().join("multi.parquet");
    write_multi_row_group_parquet(&pq_multi, 3); // 12 rows total
    let pq_nested = dir.path().join("nested.parquet");
    build_head_parquet_with_nested(&pq_nested);

    // 3. Arrow IPC
    let arrow_path = dir.path().join("users.arrow");
    write_arrow_file(&arrow_path, &build_fixture_batch());

    // 4. JSONL & JSON
    let jsonl_path = dir.path().join("events.jsonl");
    fs::write(
        &jsonl_path,
        "{\"id\":1,\"meta\":{\"ok\":true},\"note\":null}\n{\"id\":2,\"meta\":{\"ok\":false},\"note\":\"hi\"}\n",
    )
    .unwrap();
    let json_path = dir.path().join("records.json");
    fs::write(
        &json_path,
        "[{\"id\":10,\"tag\":\"x\"},{\"id\":20,\"tag\":\"y\"},{\"id\":30,\"tag\":\"z\"}]",
    )
    .unwrap();

    // 5. SQLite (NULL vs "", BLOB)
    let sqlite_path = dir.path().join("app.sqlite");
    {
        let conn = rusqlite::Connection::open(&sqlite_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE users (id INTEGER, name TEXT, payload BLOB);
             INSERT INTO users VALUES (1, '', X'6869'), (2, NULL, X'FFFE'), (3, 'carol', X'6F6B');
             CREATE TABLE logs (lvl TEXT, msg TEXT);
             INSERT INTO logs VALUES ('INFO', 'started');",
        )
        .unwrap();
    }

    // 6. DuckDB (optional feature)
    #[cfg(feature = "duckdb")]
    let duckdb_path = {
        let p = dir.path().join("analytics.duckdb");
        let conn = duckdb::Connection::open(&p).unwrap();
        conn.execute_batch(
            "CREATE TABLE orders (order_id INTEGER, tags VARCHAR[], meta STRUCT(city VARCHAR), raw BLOB);
             INSERT INTO orders VALUES
               (1, ['a','b'], {'city':'Berlin'}, '\\x68\\x69'::BLOB),
               (2, ['c'], {'city':'Paris'}, NULL),
               (3, [], {'city':'Rome'}, '\\xFF\\xFE'::BLOB);
             CREATE TABLE dim (k INTEGER, v VARCHAR);
             INSERT INTO dim VALUES (1, 'one');",
        )
        .unwrap();
        p
    };

    // 7. XLSX
    let xlsx_path = dir.path().join("book.xlsx");
    write_minimal_xlsx(&xlsx_path);

    // 8. HDF5
    let h5_path = dir.path().join("sample.h5ad");
    build_hdf5_head_fixture(&h5_path);

    // 9. ZIP archive (stored CSV + Parquet)
    let zip_path = dir.path().join("bundle.zip");
    {
        let mut zw = zip::ZipWriter::new(File::create(&zip_path).unwrap());
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        zw.start_file("inner/a.csv", opts).unwrap();
        zw.write_all(b"x,y\n10,20\n30,40\n").unwrap();
        zw.start_file("inner/nested.parquet", opts).unwrap();
        zw.write_all(&fs::read(&pq_multi).unwrap()).unwrap();
        zw.finish().unwrap();
    }

    // 10. TAR archive (CSV)
    let tar_path = dir.path().join("bundle.tar");
    {
        let mut tw = tar::Builder::new(File::create(&tar_path).unwrap());
        let data = b"col1,col2\ntar_a,1\ntar_b,2\n";
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        tw.append_data(&mut header, "data/from_tar.csv", &data[..])
            .unwrap();
        tw.finish().unwrap();
    }

    let collect_head = |mut cfg: HeadConfig| -> Vec<HeadEvent> {
        let mut events = Vec::new();
        head_paths(&cfg, &mut |ev| events.push(ev)).expect("head succeeds");
        let _ = &mut cfg;
        events
    };

    // Verify CSV + BOM stripped + CSV.gz + TSV
    let mut cfg = HeadConfig::new(vec![csv_path.clone(), csv_gz_path, tsv_path]);
    cfg.rows = 2;
    let evs = collect_head(cfg);
    assert_eq!(evs.len(), 3);
    let csv_ev = evs
        .iter()
        .find_map(|e| match e {
            HeadEvent::Head(h) if h.path == csv_path => Some(h),
            _ => None,
        })
        .unwrap();
    assert_eq!(csv_ev.tables[0].columns, vec!["id", "name", "note"]);
    assert_eq!(csv_ev.tables[0].rows.len(), 2);
    assert!(csv_ev.tables[0].has_more_rows);

    // Verify Parquet multi-rg total_rows & column projection
    let mut pq_cfg = HeadConfig::new(vec![pq_multi]);
    pq_cfg.rows = 3;
    pq_cfg.columns = vec!["city".to_owned()];
    let pq_evs = collect_head(pq_cfg);
    let HeadEvent::Head(pq_h) = &pq_evs[0] else {
        panic!("expected parquet head");
    };
    assert_eq!(pq_h.tables[0].total_rows, Some(12));
    assert_eq!(pq_h.tables[0].columns, vec!["city"]);
    assert_eq!(pq_h.tables[0].rows.len(), 3);
    assert!(pq_h.tables[0].has_more_rows);

    // Verify Parquet nested + binary_as_utf8
    let mut n_cfg = HeadConfig::new(vec![pq_nested.clone()]);
    n_cfg.binary_as_utf8 = false;
    let HeadEvent::Head(n_h) = &collect_head(n_cfg)[0] else {
        panic!("expected nested parquet");
    };
    assert_eq!(n_h.tables[0].rows[0][3].as_deref(), Some("<binary 5 B>"));
    assert!(
        n_h.tables[0].rows[0][1]
            .as_deref()
            .is_some_and(|s| s.contains("Berlin"))
    );
    let mut n_utf8 = HeadConfig::new(vec![pq_nested]);
    n_utf8.binary_as_utf8 = true;
    let HeadEvent::Head(nu_h) = &collect_head(n_utf8)[0] else {
        panic!("expected nested parquet utf8");
    };
    assert_eq!(nu_h.tables[0].rows[0][3].as_deref(), Some("hello"));

    // Verify Arrow IPC
    let a_evs = collect_head(HeadConfig::new(vec![arrow_path]));
    let HeadEvent::Head(a_h) = &a_evs[0] else {
        panic!("expected arrow head");
    };
    assert_eq!(a_h.tables[0].rows.len(), 4);
    assert_eq!(a_h.tables[0].rows[1][2], None); // email null

    // Verify JSONL & opt-in JSON
    let jl_evs = collect_head(HeadConfig::new(vec![jsonl_path]));
    let HeadEvent::Head(jl_h) = &jl_evs[0] else {
        panic!("expected jsonl head");
    };
    assert_eq!(jl_h.tables[0].columns, vec!["id", "meta", "note"]);
    assert_eq!(jl_h.tables[0].rows[0][1].as_deref(), Some("{\"ok\":true}"));
    assert_eq!(jl_h.tables[0].rows[0][2], None);

    let mut j_cfg = HeadConfig::new(vec![json_path]);
    j_cfg.walk.include_types = vec![Format::Json];
    j_cfg.rows = 2;
    let j_evs = collect_head(j_cfg);
    let HeadEvent::Head(j_h) = &j_evs[0] else {
        panic!("expected json head");
    };
    assert_eq!(j_h.tables[0].total_rows, Some(3));
    assert_eq!(j_h.tables[0].rows.len(), 2);
    assert!(j_h.tables[0].has_more_rows);

    // Verify SQLite: NULL vs "", BLOB, --table
    let mut sq_cfg = HeadConfig::new(vec![sqlite_path.clone()]);
    sq_cfg.tables = vec!["USER*".to_owned()];
    sq_cfg.rows = 2;
    sq_cfg.binary_as_utf8 = true;
    let sq_evs = collect_head(sq_cfg);
    let HeadEvent::Head(sq_h) = &sq_evs[0] else {
        panic!("expected sqlite head");
    };
    assert_eq!(sq_h.tables.len(), 1);
    assert_eq!(sq_h.tables[0].name.as_deref(), Some("users"));
    assert_eq!(sq_h.tables[0].rows[0][1].as_deref(), Some(""));
    assert_eq!(sq_h.tables[0].rows[0][2].as_deref(), Some("hi"));
    assert_eq!(sq_h.tables[0].rows[1][1], None);
    assert_eq!(sq_h.tables[0].rows[1][2].as_deref(), Some("<binary 2 B>"));
    assert!(sq_h.tables[0].has_more_rows);

    // Verify DuckDB
    #[cfg(feature = "duckdb")]
    {
        let mut d_cfg = HeadConfig::new(vec![duckdb_path]);
        d_cfg.tables = vec!["orders".to_owned()];
        d_cfg.rows = 2;
        d_cfg.binary_as_utf8 = true;
        let d_evs = collect_head(d_cfg);
        let HeadEvent::Head(d_h) = &d_evs[0] else {
            panic!("expected duckdb head");
        };
        assert_eq!(d_h.tables.len(), 1);
        assert_eq!(d_h.tables[0].name.as_deref(), Some("orders"));
        assert_eq!(d_h.tables[0].rows.len(), 2);
        assert_eq!(d_h.tables[0].rows[0][3].as_deref(), Some("hi"));
        assert!(d_h.tables[0].has_more_rows);
    }

    // Verify XLSX
    let x_evs = collect_head(HeadConfig::new(vec![xlsx_path]));
    let HeadEvent::Head(x_h) = &x_evs[0] else {
        panic!("expected xlsx head");
    };
    assert!(!x_h.tables.is_empty());
    assert_eq!(x_h.tables[0].object_type.as_deref(), Some("sheet"));

    // Verify HDF5 (obs DataFrame + events Compound + labels 1D scalar; dense 2D X skipped)
    let h5_evs = collect_head(HeadConfig::new(vec![h5_path]));
    let HeadEvent::Head(h5_h) = &h5_evs[0] else {
        panic!("expected hdf5 head");
    };
    let table_names: Vec<&str> = h5_h
        .tables
        .iter()
        .filter_map(|t| t.name.as_deref())
        .collect();
    assert!(table_names.contains(&"obs"));
    assert!(table_names.contains(&"events"));
    assert!(table_names.contains(&"labels"));
    assert!(!table_names.contains(&"X"));
    let obs = h5_h
        .tables
        .iter()
        .find(|t| t.name.as_deref() == Some("obs"))
        .unwrap();
    assert_eq!(obs.total_rows, Some(3));
    let ct_col = obs.columns.iter().position(|c| c == "cell_type").unwrap();
    assert_eq!(obs.rows[0][ct_col].as_deref(), Some("T"));
    assert_eq!(obs.rows[2][ct_col], None); // code -1 -> NULL

    // Verify ZIP & TAR archives
    let arch_evs = collect_head(HeadConfig::new(vec![zip_path, tar_path]));
    let members: Vec<(&str, &str)> = arch_evs
        .iter()
        .filter_map(|e| match e {
            HeadEvent::Head(h) => Some((
                h.format.id(),
                h.archive_path.first().map(String::as_str).unwrap_or(""),
            )),
            _ => None,
        })
        .collect();
    assert!(members.contains(&("csv", "inner/a.csv")));
    assert!(members.contains(&("parquet", "inner/nested.parquet")));
    assert!(members.contains(&("csv", "data/from_tar.csv")));
}

#[test]
fn head_cli_modes_and_exit_codes() {
    let dir = tempdir().expect("tempdir");
    let csv_path = dir.path().join("sample.csv");
    fs::write(&csv_path, "id,name\n1,alice\n2,bob\n3,carol\n").unwrap();
    let empty_dir = dir.path().join("empty");
    fs::create_dir(&empty_dir).unwrap();

    let bin = env!("CARGO_BIN_EXE_dripgrep");

    // 1. --heading (TTY aligned)
    let out_h = Command::new(bin)
        .args(["--head", "--heading", "-m", "2"])
        .arg(&csv_path)
        .output()
        .unwrap();
    assert_eq!(out_h.status.code(), Some(0));
    let stdout_h = String::from_utf8(out_h.stdout).unwrap();
    assert!(stdout_h.contains("[csv, first 2+ rows]"));
    assert!(stdout_h.contains("alice"));
    assert!(!stdout_h.contains("carol"));

    // 2. --no-heading (piped TSV)
    let out_tsv = Command::new(bin)
        .args(["--head", "--no-heading", "-m", "2"])
        .arg(&csv_path)
        .output()
        .unwrap();
    assert_eq!(out_tsv.status.code(), Some(0));
    let stdout_tsv = String::from_utf8(out_tsv.stdout).unwrap();
    assert!(stdout_tsv.contains("# "));
    assert!(stdout_tsv.contains("id\tname\n1\talice\n2\tbob\n"));

    // 3. --json (NDJSON preserving null vs "")
    let sqlite_path = dir.path().join("nulls.sqlite");
    {
        let conn = rusqlite::Connection::open(&sqlite_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE t (a TEXT, b TEXT);
             INSERT INTO t VALUES ('', NULL);",
        )
        .unwrap();
    }
    let out_j = Command::new(bin)
        .args(["--head", "--json", "--table", "t"])
        .arg(&sqlite_path)
        .output()
        .unwrap();
    assert_eq!(out_j.status.code(), Some(0));
    let val: Value = serde_json::from_slice(&out_j.stdout).unwrap();
    assert_eq!(val["type"], "head");
    assert_eq!(val["tables"][0]["rows"][0][0], "");
    assert_eq!(val["tables"][0]["rows"][0][1], Value::Null);

    // 4. Empty directory -> exit 1
    let out_empty = Command::new(bin)
        .args(["--head"])
        .arg(&empty_dir)
        .output()
        .unwrap();
    assert_eq!(out_empty.status.code(), Some(1));

    // 5. Invalid --table glob -> exit 2
    let out_bad = Command::new(bin)
        .args(["--head", "--table", "[unclosed"])
        .arg(&csv_path)
        .output()
        .unwrap();
    assert_eq!(out_bad.status.code(), Some(2));

    // 6. --table works universally across search, where, and --catalog (skipping flat files)
    let out_search_tbl = Command::new(bin)
        .args(["--table", "t", "--json", ".*"])
        .arg(&csv_path)
        .arg(&sqlite_path)
        .output()
        .unwrap();
    assert_eq!(out_search_tbl.status.code(), Some(0));
    let search_matches: Vec<Value> = String::from_utf8(out_search_tbl.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|v| v["type"] == "match")
        .collect();
    assert!(!search_matches.is_empty());
    assert!(search_matches.iter().all(|v| {
        v["path"]
            .as_str()
            .is_some_and(|p| p.ends_with("nulls.sqlite"))
    }));

    let out_cat_tbl = Command::new(bin)
        .args(["--catalog", "--table", "t", "--json"])
        .arg(&csv_path)
        .arg(&sqlite_path)
        .output()
        .unwrap();
    assert_eq!(out_cat_tbl.status.code(), Some(0));
    let cat_out = String::from_utf8(out_cat_tbl.stdout).unwrap();
    assert!(cat_out.contains("nulls.sqlite"));
    assert!(!cat_out.contains("sample.csv"));

    let out_where_tbl = Command::new(bin)
        .args(["--where", "a:", "--table", "t", "--json"])
        .arg(&csv_path)
        .arg(&sqlite_path)
        .output()
        .unwrap();
    assert_eq!(out_where_tbl.status.code(), Some(0));
    let where_matches: Vec<Value> = String::from_utf8(out_where_tbl.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str::<Value>(l).unwrap())
        .filter(|v| v["type"] == "match")
        .collect();
    assert!(!where_matches.is_empty());
    assert!(where_matches.iter().all(|v| {
        v["path"]
            .as_str()
            .is_some_and(|p| p.ends_with("nulls.sqlite"))
    }));

    // 7. -m 0 on 1-line JSONL and Arrow IPC reports rows=[] and has_more_rows=true
    let one_jsonl = dir.path().join("one.jsonl");
    fs::write(&one_jsonl, "{\"id\":1}\n").unwrap();
    let one_arrow = dir.path().join("one.arrow");
    write_arrow_file(&one_arrow, &build_fixture_batch());

    for path in [&one_jsonl, &one_arrow] {
        let out_zero = Command::new(bin)
            .args(["--head", "--json", "-m", "0"])
            .arg(path)
            .output()
            .unwrap();
        assert_eq!(out_zero.status.code(), Some(0));
        let v: Value = serde_json::from_slice(&out_zero.stdout).unwrap();
        assert_eq!(v["tables"][0]["rows"], Value::Array(vec![]));
        assert_eq!(v["tables"][0]["has_more_rows"], true);
    }
}
