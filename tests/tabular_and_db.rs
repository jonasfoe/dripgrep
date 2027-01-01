#![allow(unused_imports)]

mod common;
use common::*;

#[test]
fn delimited_csv_tsv_plain_and_gzip_features_and_where() {
    let dir = tempdir().unwrap();

    // CSV with UTF-8 BOM, quoted newline, escaped quote, and ragged row
    let csv_path = dir.path().join("users.csv");
    fs::write(
        &csv_path,
        "\u{FEFF}user_id,email,notes\n\
         1000,alice@example.org,\"line1\nquoted-berlin\"\n\
         1000.0,bob@paris.fr,\"He said \"\"hello\"\"\",extra_rag\n\
         2000,carol@berlin.de,plain\n",
    )
    .unwrap();

    // Multi-member .tsv.gz (simulating BGZF/concatenated gzip streams)
    let tsv_gz_path = dir.path().join("events.tsv.gz");
    write_gz(
        &tsv_gz_path,
        &[
            b"event_id\tuser_id_foreign\tstatus\n",
            b"1\t1000\tfailed\n2\t1000\tok\n",
        ],
    );

    // Search for berlin across CSV and TSV.gz
    let cfg = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    let events = collect_events(&cfg);
    assert!(events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Begin { path, format: Format::Csv, .. } if path == &csv_path
    )));
    assert!(events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Begin { path, format: Format::Tsv, .. } if path == &tsv_gz_path
    )));
    let value_hits: Vec<(PathBuf, u64, String)> = events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                path,
                kind: MatchKind::Value { row, column, .. },
                ..
            } => Some((path.clone(), *row, column.clone())),
            _ => None,
        })
        .collect();
    assert!(value_hits.contains(&(csv_path.clone(), 0, "notes".to_owned())));
    assert!(value_hits.contains(&(csv_path.clone(), 2, "email".to_owned())));

    // Ragged column scanned when no `-c` filter is set
    let ragged_cfg = SearchConfig::new("extra_rag", vec![csv_path.clone()]);
    let ragged_events = collect_events(&ragged_cfg);
    assert!(ragged_events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Value { row: 1, column, .. },
            ..
        } if column == "column_3"
    )));

    // `--schema-only` strips UTF-8 BOM from first header and skips row scan
    let mut schema_cfg = SearchConfig::new("^user_id$", vec![csv_path.clone()]);
    schema_cfg.scope = SearchScope::schema_only();
    let schema_events = collect_events(&schema_cfg);
    assert!(schema_events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Schema { column, .. },
            ..
        } if column == "user_id"
    )));
    assert!(schema_events.iter().any(|ev| matches!(
        ev,
        SearchEvent::End { stats, .. } if stats.rows_scanned == 0
    )));

    // `--where user_id*:1000` matches integer string "1000" AND R/float "1000.0" AND tsv.gz `user_id_foreign`
    let where_cfg = SearchConfig::new_where(
        vec!["user_id*:1000".to_owned()],
        vec![dir.path().to_path_buf()],
    );
    let where_events = collect_events(&where_cfg);
    let where_hits: Vec<(PathBuf, u64, String, String)> = where_events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                path,
                kind:
                    MatchKind::Value {
                        row, column, value, ..
                    },
                ..
            } => Some((path.clone(), *row, column.clone(), value.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(where_hits.len(), 4);
    assert!(where_hits.contains(&(csv_path.clone(), 0, "user_id".to_owned(), "1000".to_owned())));
    assert!(where_hits.contains(&(
        csv_path.clone(),
        1,
        "user_id".to_owned(),
        "1000.0".to_owned()
    )));
    assert!(where_hits.contains(&(
        tsv_gz_path.clone(),
        0,
        "user_id_foreign".to_owned(),
        "1000".to_owned()
    )));
    assert!(where_hits.contains(&(
        tsv_gz_path.clone(),
        1,
        "user_id_foreign".to_owned(),
        "1000".to_owned()
    )));

    // Multi-clause --where AND + schema-header file skipping (rows_scanned == 0 when missing header)
    let and_cfg = SearchConfig::new_where(
        vec!["user_id*:1000".to_owned(), "status:failed".to_owned()],
        vec![dir.path().to_path_buf()],
    );
    let and_events = collect_events(&and_cfg);
    // csv lacks `status` -> skipped with rows_scanned == 0
    assert!(and_events.iter().any(|ev| matches!(
        ev,
        SearchEvent::End { path, stats, .. } if path == &csv_path && stats.rows_scanned == 0
    )));
    // tsv.gz row 0 matches both predicates
    let and_matches: Vec<(u64, String)> = and_events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind: MatchKind::Value { row, column, .. },
                ..
            } => Some((*row, column.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        and_matches,
        vec![(0, "user_id_foreign".to_owned()), (0, "status".to_owned())]
    );
}

#[test]
fn jsonl_and_ndjson_gzip_nested_where_and_corrupt_handling() {
    let dir = tempdir().unwrap();

    let jsonl_path = dir.path().join("records.jsonl");
    fs::write(
        &jsonl_path,
        "{\"id\":1000,\"meta\":{\"city\":\"Berlin\"},\"tags\":[\"alpha\",\"beta\"]}\n\
         \n\
         {\"id\":1000,\"meta\":{\"city\":\"Paris\",\"active\":true},\"note\":\"match-me\"}\n",
    )
    .unwrap();

    let ndjson_gz_path = dir.path().join("events.ndjson.gz");
    write_gz(
        &ndjson_gz_path,
        &[b"{\"user_id\":1000,\"ok\":true,\"city\":\"berlin-gz\"}\n"],
    );

    // Plain `.json` and `.json.gz` must be skipped by dripgrep
    let plain_json = dir.path().join("package.json");
    fs::write(&plain_json, "{\"name\":\"berlin\",\"version\":\"1.0.0\"}").unwrap();
    let json_gz = dir.path().join("config.json.gz");
    write_gz(&json_gz, &[b"{\"city\":\"berlin\"}"]);

    // Pattern search hits nested struct `meta.city`, array `tags[]`, and ndjson.gz, skipping .json
    let cfg = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    let mut ci_cfg = cfg;
    ci_cfg.matcher.ignore_case = true;
    let events = collect_events(&ci_cfg);
    assert!(events.iter().all(|ev| match ev {
        SearchEvent::Begin { path, .. } => path != &plain_json && path != &json_gz,
        _ => true,
    }));
    assert!(events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            path,
            kind: MatchKind::Value { row: 0, column, field_path, value, .. },
            ..
        } if path == &jsonl_path && column == "meta" && field_path.as_deref() == Some("city") && value == "Berlin"
    )));
    assert!(events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            path,
            kind: MatchKind::Value { row: 0, column, value, .. },
            ..
        } if path == &ndjson_gz_path && column == "city" && value == "berlin-gz"
    )));

    // Schema match on nested key in JSONL (`meta.city`)
    let mut schema_cfg = SearchConfig::new("^city$", vec![jsonl_path.clone()]);
    schema_cfg.scope = SearchScope::schema_only();
    let schema_events = collect_events(&schema_cfg);
    assert!(schema_events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Schema { column, field_path, .. },
            ..
        } if column == "meta" && field_path.as_deref() == Some("city")
    )));

    // Multi-predicate `--where` (`*id:1000` AND `meta.active:true` / `ok:true`)
    let where_cfg = SearchConfig::new_where(
        vec!["*id:1000".to_owned(), "*active:true".to_owned()],
        vec![jsonl_path],
    );
    let where_events = collect_events(&where_cfg);
    let where_rows: Vec<(u64, String, Option<String>)> = where_events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind:
                    MatchKind::Value {
                        row,
                        column,
                        field_path,
                        ..
                    },
                ..
            } => Some((*row, column.clone(), field_path.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        where_rows,
        vec![
            (1, "id".to_owned(), None),
            (1, "meta".to_owned(), Some("active".to_owned())),
        ]
    );

    // Corrupt JSONL emits non-fatal Warning without aborting
    let corrupt_jsonl = dir.path().join("broken.jsonl");
    fs::write(&corrupt_jsonl, "{not valid json\n").unwrap();
    let summary = search_paths(&ci_cfg, &mut |_| {}).unwrap();
    assert_eq!(summary.warnings, 1);
}

#[test]
fn sqlite_multi_table_search_where_magic_db_and_corrupt() {
    use rusqlite::Connection;

    let dir = tempdir().unwrap();

    // 1. Multi-table `.sqlite` file with text, integers, floats, 0/1 bools, and BLOBs
    let sqlite_path = dir.path().join("app.sqlite");
    {
        let conn = Connection::open(&sqlite_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT, score REAL, active INTEGER, avatar BLOB);
             INSERT INTO users VALUES (36, 'hannah@berlin.de', 9.5, 1, X'6265726C696E');
             INSERT INTO users VALUES (38, 'niklas@berlin.de', 4.25, 0, NULL);
             CREATE TABLE events (event_id INTEGER PRIMARY KEY, user_id_foreign INTEGER, status TEXT);
             INSERT INTO events VALUES (1, 36, 'failed');
             INSERT INTO events VALUES (2, 36, 'ok');
             INSERT INTO events VALUES (3, 99, 'failed');",
        )
        .unwrap();
    }

    // 2. `.db` with SQLite magic (detected) vs non-SQLite `.db` (skipped)
    let magic_db = dir.path().join("magic_copy.db");
    fs::copy(&sqlite_path, &magic_db).unwrap();
    let other_db = dir.path().join("not_sqlite.db");
    fs::write(&other_db, b"NOT_A_SQLITE_FILE_HEADER_123456").unwrap();

    // 3. Corrupt `.sqlite` emits non-fatal Warning without aborting
    let corrupt_sqlite = dir.path().join("broken.sqlite");
    fs::write(&corrupt_sqlite, b"not actually sqlite bytes").unwrap();

    // Default Pattern search skips BLOB/integers, searches text/schema/table metadata with table coordinates
    let cfg = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    let events = collect_events(&cfg);
    assert!(events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Begin { path, format: Format::Sqlite, .. } if path == &sqlite_path
    )));
    assert!(events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Begin { path, format: Format::Sqlite, .. } if path == &magic_db
    )));
    assert!(events.iter().all(|ev| match ev {
        SearchEvent::Begin { path, .. } => path != &other_db,
        _ => true,
    }));
    assert!(events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Warning { path, code: Some(WarningCode::Corrupt), .. } if path == &corrupt_sqlite
    )));
    // Text values match, BLOB (which spells "berlin" in hex!) is NOT matched
    let sqlite_hits: Vec<(Option<String>, u64, String)> = events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                path,
                table,
                kind: MatchKind::Value { row, column, .. },
                ..
            } if path == &sqlite_path => Some((table.clone(), *row, column.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        sqlite_hits,
        vec![
            (Some("users".to_owned()), 0, "email".to_owned()),
            (Some("users".to_owned()), 1, "email".to_owned()),
        ]
    );

    // Schema-only and tables-only find table names (`events`, `users`), while metadata-only does not
    for scope in [SearchScope::schema_only(), SearchScope::tables_only()] {
        let mut t_cfg = SearchConfig::new("^events$", vec![sqlite_path.clone()]);
        t_cfg.scope = scope;
        let t_events = collect_events(&t_cfg);
        assert!(t_events.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Table { object_type, .. },
                ..
            } if t == "events" && object_type == "table"
        )));
    }
    let mut meta_cfg = SearchConfig::new("^events$", vec![sqlite_path.clone()]);
    meta_cfg.scope = SearchScope::metadata_only();
    let meta_events = collect_events(&meta_cfg);
    assert!(
        meta_events
            .iter()
            .all(|ev| !matches!(ev, SearchEvent::Match { .. }))
    );

    // `--where` across integer, 0/1 boolean, and multi-clause AND (`user_id*:36` AND `status:failed`)
    let and_cfg = SearchConfig::new_where(
        vec!["*id*:36".to_owned(), "status:failed".to_owned()],
        vec![sqlite_path.clone()],
    );
    let and_events = collect_events(&and_cfg);
    let and_matches: Vec<(Option<String>, u64, String)> = and_events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                table,
                kind: MatchKind::Value { row, column, .. },
                ..
            } => Some((table.clone(), *row, column.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        and_matches,
        vec![
            (Some("events".to_owned()), 0, "user_id_foreign".to_owned()),
            (Some("events".to_owned()), 0, "status".to_owned()),
        ]
    );

    // SQLite 0/1 boolean match (`active:true` -> row 0 in `users`)
    let bool_cfg =
        SearchConfig::new_where(vec!["active:true".to_owned()], vec![sqlite_path.clone()]);
    let bool_events = collect_events(&bool_cfg);
    assert!(bool_events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, value, .. },
            ..
        } if t == "users" && column == "active" && value == "1"
    )));

    // Schema-header table skipping when no table has matching columns (`rows_scanned == 0`)
    let skip_cfg = SearchConfig::new_where(
        vec!["nonexistent_col:123".to_owned()],
        vec![sqlite_path.clone()],
    );
    let skip_events = collect_events(&skip_cfg);
    assert!(skip_events.iter().any(|ev| matches!(
        ev,
        SearchEvent::End { stats, .. } if stats.rows_scanned == 0
    )));

    // Live check against `../testdata/chinook/chinook.sqlite` when present
    let chinook = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("testdata")
        .join("chinook")
        .join("chinook.sqlite");
    if chinook.exists() {
        let chinook_cfg = SearchConfig::new_where(vec!["CustomerId:36".to_owned()], vec![chinook]);
        let chinook_events = collect_events(&chinook_cfg);
        let cust_rows: Vec<(String, u64)> = chinook_events
            .iter()
            .filter_map(|ev| match ev {
                SearchEvent::Match {
                    table: Some(t),
                    kind: MatchKind::Value { row, .. },
                    ..
                } => Some((t.clone(), *row)),
                _ => None,
            })
            .collect();
        assert_eq!(cust_rows[0], ("Customer".to_owned(), 35));
        assert_eq!(cust_rows.iter().filter(|(t, _)| t == "Invoice").count(), 7);
    }

    // 4. Busy/exclusive lock triggers automatic `?mode=ro&immutable=1` fallback without failing
    {
        let writer = Connection::open(&sqlite_path).unwrap();
        writer.execute_batch("BEGIN EXCLUSIVE;").unwrap();
        let locked_cfg = SearchConfig::new("berlin", vec![sqlite_path.clone()]);
        let locked_events = collect_events(&locked_cfg);
        assert!(
            locked_events
                .iter()
                .all(|ev| !matches!(ev, SearchEvent::Warning { .. }))
        );
        assert!(locked_events.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 0, column, .. },
                ..
            } if t == "users" && column == "email"
        )));
        writer.execute_batch("ROLLBACK;").unwrap();
    }
}

#[test]
fn xlsx_and_duckdb_multi_table_search_where_and_chinook_parity() {
    let chinook = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("testdata")
        .join("chinook");
    let chinook_xlsx = chinook.join("chinook.xlsx");

    if chinook_xlsx.exists() {
        let cfg = SearchConfig::new("Berlin", vec![chinook_xlsx.clone()]);
        let evs = collect_events(&cfg);
        assert!(evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Begin {
                format: Format::Xlsx,
                ..
            }
        )));
        assert!(evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 35, column, .. },
                ..
            } if t == "Customer" && column == "City"
        )));

        let where_cfg =
            SearchConfig::new_where(vec!["CustomerId:36".to_owned()], vec![chinook_xlsx]);
        let where_evs = collect_events(&where_cfg);
        let cust_rows: Vec<(String, u64)> = where_evs
            .iter()
            .filter_map(|ev| match ev {
                SearchEvent::Match {
                    table: Some(t),
                    kind: MatchKind::Value { row, .. },
                    ..
                } => Some((t.clone(), *row)),
                _ => None,
            })
            .collect();
        assert!(cust_rows.contains(&("Customer".to_owned(), 35)));
        assert_eq!(cust_rows.iter().filter(|(t, _)| t == "Invoice").count(), 7);
    }

    #[cfg(feature = "duckdb")]
    {
        let chinook_duck = chinook.join("chinook.duckdb");

        // Synthetic DuckDB + magic-byte `.db` + corrupt warning test
        let dir = tempdir().unwrap();
        let db_path = dir.path().join("sample.duckdb");
        {
            let conn = duckdb::Connection::open(&db_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE users (id INTEGER, email VARCHAR, active BOOLEAN);
                 INSERT INTO users VALUES (36, 'hannah@berlin.de', true), (38, 'niklas@berlin.de', false);
                 CREATE SCHEMA analytics;
                 CREATE TABLE analytics.events (user_id INTEGER, status VARCHAR);
                 INSERT INTO analytics.events VALUES (36, 'failed'), (36, 'ok');",
            )
            .unwrap();
        }
        let magic_db = dir.path().join("copy_magic.db");
        fs::copy(&db_path, &magic_db).unwrap();
        let corrupt_duck = dir.path().join("broken.duckdb");
        fs::write(&corrupt_duck, b"not a duckdb database").unwrap();

        let duck_cfg = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
        let duck_evs = collect_events(&duck_cfg);
        assert!(duck_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Begin { path, format: Format::DuckDb, .. } if path == &db_path
        )));
        assert!(duck_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Begin { path, format: Format::DuckDb, .. } if path == &magic_db
        )));
        assert!(duck_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning { path, code: Some(WarningCode::Corrupt), .. } if path == &corrupt_duck
        )));
        assert!(duck_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                path,
                table: Some(t),
                kind: MatchKind::Value { row: 0, column, .. },
                ..
            } if path == &db_path && t == "users" && column == "email"
        )));

        // Multi-schema + multi-predicate `--where` AND
        let and_cfg = SearchConfig::new_where(
            vec!["user_id:36".to_owned(), "status:failed".to_owned()],
            vec![db_path],
        );
        let and_evs = collect_events(&and_cfg);
        assert!(and_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 0, column, .. },
                ..
            } if t == "analytics.events" && column == "status"
        )));

        if chinook_duck.exists() {
            let chinook_cfg =
                SearchConfig::new_where(vec!["CustomerId:36".to_owned()], vec![chinook_duck]);
            let chinook_evs = collect_events(&chinook_cfg);
            let cust_rows: Vec<(String, u64)> = chinook_evs
                .iter()
                .filter_map(|ev| match ev {
                    SearchEvent::Match {
                        table: Some(t),
                        kind: MatchKind::Value { row, .. },
                        ..
                    } => Some((t.clone(), *row)),
                    _ => None,
                })
                .collect();
            assert!(cust_rows.contains(&("Customer".to_owned(), 35)));
            assert_eq!(cust_rows.iter().filter(|(t, _)| t == "Invoice").count(), 7);
        }
    }
}

#[test]
fn all_types_and_duckdb_variant_search() {
    use arrow_array::{BinaryArray, BooleanArray, StructArray};
    use parquet::file::properties::WriterProperties;

    let dir = tempdir().unwrap();

    // 1. Multi-row-group Parquet with Int64, Boolean, Binary, Utf8, and nested Struct{code: Int64}
    let pq_path = dir.path().join("multi.parquet");
    {
        let meta_fields = arrow_schema::Fields::from(vec![
            Field::new("code", DataType::Int64, false),
            Field::new("tag", DataType::Utf8, false),
        ]);
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ok", DataType::Boolean, false),
            Field::new("raw", DataType::Binary, false),
            Field::new("city", DataType::Utf8, false),
            Field::new("meta", DataType::Struct(meta_fields.clone()), false),
        ]));
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(1))
            .build();
        let file = File::create(&pq_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props)).unwrap();
        let b1 = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![101])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
                Arc::new(BinaryArray::from_vec(vec![b"secret_bin".as_slice()])) as ArrayRef,
                Arc::new(StringArray::from(vec!["Berlin"])) as ArrayRef,
                Arc::new(StructArray::new(
                    meta_fields.clone(),
                    vec![
                        Arc::new(Int64Array::from(vec![77])) as ArrayRef,
                        Arc::new(StringArray::from(vec!["x"])) as ArrayRef,
                    ],
                    None,
                )) as ArrayRef,
            ],
        )
        .unwrap();
        let b2 = RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![102])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![false])) as ArrayRef,
                Arc::new(BinaryArray::from_vec(vec![b"secret_bin".as_slice()])) as ArrayRef,
                Arc::new(StringArray::from(vec!["Paris"])) as ArrayRef,
                Arc::new(StructArray::new(
                    meta_fields,
                    vec![
                        Arc::new(Int64Array::from(vec![88])) as ArrayRef,
                        Arc::new(StringArray::from(vec!["y"])) as ArrayRef,
                    ],
                    None,
                )) as ArrayRef,
            ],
        )
        .unwrap();
        writer.write(&b1).unwrap();
        writer.write(&b2).unwrap();
        writer.close().unwrap();
    }

    // 2. Arrow IPC
    let arrow_path = dir.path().join("sample.arrow");
    {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("ok", DataType::Boolean, false),
            Field::new("label", DataType::Utf8, false),
        ]));
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![101])) as ArrayRef,
                Arc::new(BooleanArray::from(vec![true])) as ArrayRef,
                Arc::new(StringArray::from(vec!["alpha"])) as ArrayRef,
            ],
        )
        .unwrap();
        let file = File::create(&arrow_path).unwrap();
        let mut writer = FileWriter::try_new(file, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }

    // 3. SQLite with INTEGER, REAL, BLOB, TEXT
    let sqlite_path = dir.path().join("sample.sqlite");
    {
        let conn = rusqlite::Connection::open(&sqlite_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE items (id INTEGER, price REAL, raw BLOB, name TEXT);
             INSERT INTO items VALUES (101, 42.5, X'7365637265745f62696e', 'alpha');",
        )
        .unwrap();
    }

    // 4. JSONL
    let jsonl_path = dir.path().join("sample.jsonl");
    fs::write(
        &jsonl_path,
        "{\"id\":101,\"ok\":true,\"city\":\"Berlin\"}\n",
    )
    .unwrap();

    // 5. DuckDB with numeric, BLOB, VARCHAR, and DuckDB 2.0 VARIANT
    #[cfg(feature = "duckdb")]
    let duck_path = {
        let duck_path = dir.path().join("sample.duckdb");
        let conn = duckdb::Connection::open(&duck_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE metrics (id INTEGER, score DOUBLE, active BOOLEAN, raw BLOB, note VARCHAR);
             INSERT INTO metrics VALUES (101, 42.5, true, 'secret_bin'::BLOB, 'berlin');
             CREATE TABLE events (id INTEGER, payload VARIANT);
             INSERT INTO events VALUES
               (1, 'hello-world'::VARIANT),
               (2, 999888::VARIANT),
               (3, true::VARIANT),
               (4, NULL::VARIANT),
               (5, {'city': 'Berlin'}::VARIANT);",
        )
        .unwrap();
        duck_path
    };

    // Default mode (all_types = false): numbers, bools, and numeric VARIANT scalars are skipped.
    let mut cfg_num_default = SearchConfig::new("101", vec![dir.path().to_path_buf()]);
    cfg_num_default.walk.respect_gitignore = false;
    let evs_default = collect_events(&cfg_num_default);
    assert!(!evs_default.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Value { .. },
            ..
        } | SearchEvent::Warning { .. }
    )));

    #[cfg(feature = "duckdb")]
    {
        let cfg_var_num_default = SearchConfig::new("999888", vec![duck_path.clone()]);
        let evs_var_num = collect_events(&cfg_var_num_default);
        assert!(!evs_var_num.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { .. },
                ..
            } | SearchEvent::Warning { .. }
        )));

        // Default mode still searches string & complex VARIANT values (Option A).
        let cfg_var_str = SearchConfig::new("hello-world", vec![duck_path.clone()]);
        let evs_var_str = collect_events(&cfg_var_str);
        assert!(evs_var_str.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 0, column, .. },
                ..
            } if t == "events" && column == "payload"
        )));

        let cfg_var_obj = SearchConfig::new("Berlin", vec![duck_path.clone()]);
        let evs_var_obj = collect_events(&cfg_var_obj);
        assert!(evs_var_obj.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 4, column, .. },
                ..
            } if t == "events" && column == "payload"
        )));
    }

    // --all-types enabled: finds 101 across Parquet, Arrow, SQLite, JSONL, DuckDB with j=1 vs j=4 parity.
    let mut cfg_all_j1 = SearchConfig::new("101", vec![dir.path().to_path_buf()]);
    cfg_all_j1.all_types = true;
    cfg_all_j1.threads = 1;
    let mut cfg_all_j4 = cfg_all_j1.clone();
    cfg_all_j4.threads = 4;

    let evs_all_j1 = collect_events(&cfg_all_j1);
    let evs_all_j4 = collect_events(&cfg_all_j4);
    assert!(
        !evs_all_j1
            .iter()
            .any(|ev| matches!(ev, SearchEvent::Warning { .. }))
    );

    type ValueCoord = (String, Option<String>, u64, String, Option<String>);
    let value_coords = |evs: &[SearchEvent]| -> Vec<ValueCoord> {
        let mut out: Vec<_> = evs
            .iter()
            .filter_map(|ev| match ev {
                SearchEvent::Match {
                    path,
                    table,
                    kind:
                        MatchKind::Value {
                            row,
                            column,
                            field_path,
                            ..
                        },
                    ..
                } => Some((
                    path.file_name().unwrap().to_string_lossy().into_owned(),
                    table.clone(),
                    *row,
                    column.clone(),
                    field_path.clone(),
                )),
                _ => None,
            })
            .collect();
        out.sort();
        out
    };
    let coords_j1 = value_coords(&evs_all_j1);
    assert_eq!(coords_j1, value_coords(&evs_all_j4));
    assert!(coords_j1.contains(&("multi.parquet".to_owned(), None, 0, "id".to_owned(), None)));
    assert!(coords_j1.contains(&("sample.arrow".to_owned(), None, 0, "id".to_owned(), None)));
    assert!(coords_j1.contains(&(
        "sample.sqlite".to_owned(),
        Some("items".to_owned()),
        0,
        "id".to_owned(),
        None
    )));
    assert!(coords_j1.contains(&("sample.jsonl".to_owned(), None, 0, "id".to_owned(), None)));
    #[cfg(feature = "duckdb")]
    assert!(coords_j1.contains(&(
        "sample.duckdb".to_owned(),
        Some("metrics".to_owned()),
        0,
        "id".to_owned(),
        None
    )));

    // Nested Parquet non-text leaf + numeric VARIANT + booleans found with all_types = true
    let mut cfg_nested_num = SearchConfig::new("77", vec![pq_path.clone()]);
    cfg_nested_num.all_types = true;
    let evs_nested_num = collect_events(&cfg_nested_num);
    assert!(evs_nested_num.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Value { row: 0, column, field_path: Some(fp), value, .. },
            ..
        } if column == "meta" && fp == "code" && value == "77"
    )));

    #[cfg(feature = "duckdb")]
    {
        let mut cfg_var_num_all = SearchConfig::new("999888", vec![duck_path.clone()]);
        cfg_var_num_all.all_types = true;
        let evs_var_num_all = collect_events(&cfg_var_num_all);
        assert!(evs_var_num_all.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 1, column, value, .. },
                ..
            } if t == "events" && column == "payload" && value == "999888"
        )));
    }

    let mut cfg_bool = SearchConfig::new("true", vec![dir.path().to_path_buf()]);
    cfg_bool.all_types = true;
    let evs_bool = collect_events(&cfg_bool);
    assert!(evs_bool.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Value { column, .. },
            ..
        } if column == "ok"
    )));
    #[cfg(feature = "duckdb")]
    assert!(evs_bool.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { column, .. },
            ..
        } if t == "metrics" && column == "active"
    )));

    // Binary/BLOB columns must remain skipped even with --all-types
    let mut cfg_bin = SearchConfig::new("secret_bin", vec![dir.path().to_path_buf()]);
    cfg_bin.all_types = true;
    let evs_bin = collect_events(&cfg_bin);
    assert!(!evs_bin.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Value { .. },
            ..
        }
    )));

    // DuckDB --where on VARIANT must not fail on LogicalTypeId::Variant
    #[cfg(feature = "duckdb")]
    {
        let cfg_where_var =
            SearchConfig::new_where(vec!["payload:999888".to_owned()], vec![duck_path.clone()]);
        let evs_where_var = collect_events(&cfg_where_var);
        assert!(
            !evs_where_var
                .iter()
                .any(|ev| matches!(ev, SearchEvent::Warning { .. }))
        );
        assert!(evs_where_var.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 1, column, .. },
                ..
            } if t == "events" && column == "payload"
        )));
    }

    // Chinook XLSX --all-types sanity check (numeric CustomerId 36)
    let chinook_xlsx = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("testdata")
        .join("chinook")
        .join("chinook.xlsx");
    if chinook_xlsx.exists() {
        let mut cfg_xlsx = SearchConfig::new("^36$", vec![chinook_xlsx]);
        cfg_xlsx.all_types = true;
        let evs_xlsx = collect_events(&cfg_xlsx);
        assert!(evs_xlsx.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 35, column, .. },
                ..
            } if t == "Customer" && column == "CustomerId"
        )));
    }
}

#[test]
fn xlsx_synthetic_multi_sheet_search_where_all_types_and_corrupt() {
    let dir = tempdir().unwrap();
    let xlsx_path = dir.path().join("workbook.xlsx");
    write_minimal_xlsx(&xlsx_path);

    let corrupt_xlsx = dir.path().join("broken.xlsx");
    fs::write(&corrupt_xlsx, b"not a valid zip xlsx").unwrap();

    // 1. Combined pattern search finds schema sheet names, schema columns, and cell values
    let cfg = SearchConfig::new("berlin|Orders|email", vec![dir.path().to_path_buf()]);
    let evs = collect_events(&cfg);
    assert!(evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Begin { path, format: Format::Xlsx, .. } if path == &xlsx_path
    )));
    assert!(evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Warning { path, code: Some(WarningCode::Corrupt), .. } if path == &corrupt_xlsx
    )));
    assert!(evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            path,
            table: Some(t),
            kind: MatchKind::Table { object_type, .. },
            ..
        } if path == &xlsx_path && t == "Orders" && object_type == "sheet"
    )));
    assert!(evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            path,
            table: Some(t),
            kind: MatchKind::Schema { column, .. },
            ..
        } if path == &xlsx_path && t == "Users" && column == "email"
    )));
    assert!(evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            path,
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, value, .. },
            ..
        } if path == &xlsx_path && t == "Users" && column == "email" && value == "hannah@berlin.de"
    )));

    // 2. Typed `--where` predicates across multiple sheets + same-row AND
    let where_id = SearchConfig::new_where(vec!["*id:36".to_owned()], vec![xlsx_path.clone()]);
    let where_id_evs = collect_events(&where_id);
    assert!(where_id_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, .. },
            ..
        } if t == "Users" && column == "id"
    )));
    assert_eq!(
        where_id_evs
            .iter()
            .filter(|ev| matches!(
                ev,
                SearchEvent::Match {
                    table: Some(t),
                    kind: MatchKind::Value { .. },
                    ..
                } if t == "Orders"
            ))
            .count(),
        2
    );

    let where_and = SearchConfig::new_where(
        vec!["user_id:36".to_owned(), "status:failed".to_owned()],
        vec![xlsx_path.clone()],
    );
    let where_and_evs = collect_events(&where_and);
    assert_eq!(
        where_and_evs
            .iter()
            .filter(|ev| matches!(ev, SearchEvent::Match { .. }))
            .count(),
        2
    );

    // 3. Numbers and booleans skipped by default, matched with `--all-types`
    let default_num = SearchConfig::new("^36$", vec![xlsx_path.clone()]);
    assert!(!collect_events(&default_num).iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Value { .. },
            ..
        }
    )));

    let mut all_types_num = SearchConfig::new("^36$", vec![xlsx_path.clone()]);
    all_types_num.all_types = true;
    let all_num_evs = collect_events(&all_types_num);
    assert!(all_num_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, .. },
            ..
        } if t == "Users" && column == "id"
    )));

    let mut all_types_bool = SearchConfig::new("^true$", vec![xlsx_path]);
    all_types_bool.all_types = true;
    assert!(collect_events(&all_types_bool).iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, .. },
            ..
        } if t == "Users" && column == "active"
    )));
}

#[test]
fn encrypted_xlsx_agile_standard_and_default_passwords() {
    let dir = tempdir().unwrap();
    let plain = build_minimal_xlsx_bytes();

    let plain_path = dir.path().join("plain.xlsx");
    let agile_path = dir.path().join("agile.xlsx");
    let standard_path = dir.path().join("standard.xlsx");
    let velvet_path = dir.path().join("transparent.xlsx");

    fs::write(&plain_path, &plain).unwrap();
    fs::write(
        &agile_path,
        msoffice_crypto::encrypt_ooxml(&plain, "top:secret").unwrap(),
    )
    .unwrap();
    fs::write(
        &standard_path,
        msoffice_crypto::encrypt_ooxml_standard(&plain, "std2007").unwrap(),
    )
    .unwrap();
    fs::write(
        &velvet_path,
        msoffice_crypto::encrypt_ooxml(&plain, "VelvetSweatshop").unwrap(),
    )
    .unwrap();

    // 1. Without passwords: plain.xlsx matches; all 3 encrypted files emit WarningCode::Encrypted across -j 1 and -j 4
    for threads in [1usize, 4] {
        let mut cfg = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
        cfg.threads = threads;
        let mut evs = Vec::new();
        let summary = search_paths(&cfg, &mut |ev| evs.push(ev)).unwrap();
        assert_eq!(summary.files_searched, 4, "threads={threads}");
        assert_eq!(summary.total_matches, 1, "threads={threads}");
        assert_eq!(summary.warnings, 3, "threads={threads}");
        for p in [&agile_path, &standard_path, &velvet_path] {
            assert!(
                evs.iter().any(|ev| matches!(
                    ev,
                    SearchEvent::Warning {
                        path,
                        code: Some(WarningCode::Encrypted),
                        ..
                    } if path == p
                )),
                "missing encrypted warning for {p:?} threads={threads}"
            );
        }
    }

    // 2. Wrong password: emits WarningCode::Encrypted and never leaks the password
    let wrong_secret = "wrong_secret_xyz987";
    let mut wrong_cfg = SearchConfig::new("berlin", vec![agile_path.clone()]);
    wrong_cfg.passwords = PasswordConfig {
        rules: vec![format!("*.xlsx:{wrong_secret}")],
        ..Default::default()
    };
    let wrong_evs = collect_events(&wrong_cfg);
    assert!(wrong_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Warning {
            code: Some(WarningCode::Encrypted),
            message,
            ..
        } if !message.contains(wrong_secret)
    )));

    // 3. --password + --password-file + --try-default-passwords decrypts all 4 workbooks
    let pw_file_path = dir.path().join("passwords.txt");
    fs::write(
        &pw_file_path,
        "# Test password rules\n\nstandard.xlsx:std2007\n",
    )
    .unwrap();

    for threads in [1usize, 4] {
        let mut cfg = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
        cfg.threads = threads;
        cfg.passwords = PasswordConfig {
            rules: vec!["agile.xlsx:top:secret".to_owned()],
            files: vec![pw_file_path.clone()],
            try_default_passwords: true,
            read_env: false,
        };
        let mut evs = Vec::new();
        let summary = search_paths(&cfg, &mut |ev| evs.push(ev)).unwrap();
        assert_eq!(summary.warnings, 0, "threads={threads}");
        assert_eq!(summary.total_matches, 4, "threads={threads}");
    }

    // Also works with --where across encrypted workbooks
    let mut where_cfg = SearchConfig::new_where(
        vec!["user_id:36".to_owned(), "status:failed".to_owned()],
        vec![agile_path.clone()],
    );
    where_cfg.passwords = PasswordConfig {
        rules: vec!["*:top:secret".to_owned()],
        ..Default::default()
    };
    let where_evs = collect_events(&where_cfg);
    assert_eq!(
        where_evs
            .iter()
            .filter(|ev| matches!(ev, SearchEvent::Match { .. }))
            .count(),
        2
    );

    // 4. CLI picks up DRIPGREP_PASSWORD_FILE and DRIPGREP_PASSWORDS cleanly without leaking secrets
    let out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--json", "--try-default-passwords", "berlin"])
        .arg(dir.path())
        .env("DRIPGREP_PASSWORD_FILE", &pw_file_path)
        .env(
            "DRIPGREP_PASSWORDS",
            "# env comment\nagile.xlsx:top:secret\n",
        )
        .output()
        .expect("run dripgrep with password env vars");
    assert!(out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(!stdout.contains("top:secret"));
    assert!(!stdout.contains("std2007"));
    assert!(!stderr.contains("top:secret"));
    assert!(!stderr.contains("std2007"));
    let match_count = stdout
        .lines()
        .filter(|l| l.contains("\"type\":\"match\""))
        .count();
    assert_eq!(match_count, 4, "stdout={stdout}");
}

#[cfg(feature = "duckdb")]
#[test]
fn encrypted_duckdb_password_supply() {
    let dir = tempdir().unwrap();
    let enc_path = dir.path().join("secret_enc.duckdb");
    {
        let conn = duckdb::Connection::open_in_memory().unwrap();
        let escaped = enc_path.to_string_lossy().replace('\'', "''");
        conn.execute_batch(&format!(
            "SET force_mbedtls_unsafe = 'true';
             ATTACH '{escaped}' AS enc (ENCRYPTION_KEY 'duck:secret');
             CREATE TABLE enc.users (id INTEGER, email VARCHAR);
             INSERT INTO enc.users VALUES (36, 'hannah@berlin.de'), (38, 'niklas@paris.fr');
             DETACH enc;"
        ))
        .unwrap();
    }

    // Check empirically whether encrypted DuckDB preserves the `"DUCK"` header magic at offset 8
    let magic_db = dir.path().join("secret_magic.db");
    fs::copy(&enc_path, &magic_db).unwrap();
    let encrypted_has_duck_magic = dripgrep::model::has_duckdb_magic(&magic_db);

    // 1. Without password -> WarningCode::Encrypted
    let no_pw_cfg = SearchConfig::new("berlin", vec![enc_path.clone()]);
    let no_pw_evs = collect_events(&no_pw_cfg);
    assert!(no_pw_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Warning {
            path,
            code: Some(WarningCode::Encrypted),
            ..
        } if path == &enc_path
    )));

    // 2. Wrong password -> WarningCode::Encrypted and secret redacted
    let wrong_pw = "wrong_duck_pw_777";
    let mut wrong_cfg = SearchConfig::new("berlin", vec![enc_path.clone()]);
    wrong_cfg.passwords = PasswordConfig {
        rules: vec![format!("*.duckdb:{wrong_pw}")],
        ..Default::default()
    };
    let wrong_evs = collect_events(&wrong_cfg);
    assert!(wrong_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Warning {
            code: Some(WarningCode::Encrypted),
            message,
            ..
        } if !message.contains(wrong_pw)
    )));

    // 3. Correct password via --password rule and --password-file across -j 1 and -j 4
    let pw_file = dir.path().join("duck_pw.txt");
    fs::write(&pw_file, "*secret*:duck:secret\n").unwrap();

    for threads in [1usize, 4] {
        let mut cfg = SearchConfig::new("berlin", vec![enc_path.clone()]);
        cfg.threads = threads;
        cfg.passwords = PasswordConfig {
            rules: vec!["*enc*.duckdb:duck:secret".to_owned()],
            ..Default::default()
        };
        let mut evs = Vec::new();
        let summary = search_paths(&cfg, &mut |ev| evs.push(ev)).unwrap();
        assert_eq!(summary.warnings, 0, "threads={threads}");
        assert_eq!(summary.total_matches, 1, "threads={threads}");
        assert!(evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 0, column, value, .. },
                ..
            } if t == "users" && column == "email" && value == "hannah@berlin.de"
        )));
    }

    // Also verify --password-file + --where
    let mut where_cfg = SearchConfig::new_where(vec!["id:36".to_owned()], vec![enc_path.clone()]);
    where_cfg.passwords = PasswordConfig {
        files: vec![pw_file],
        ..Default::default()
    };
    let where_evs = collect_events(&where_cfg);
    assert!(where_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, value, .. },
            ..
        } if t == "users" && column == "id" && value == "36"
    )));

    // If encrypted DuckDB retains `"DUCK"` header magic, `.db` sniffing finds and decrypts it too
    if encrypted_has_duck_magic {
        let mut db_cfg = SearchConfig::new("berlin", vec![magic_db.clone()]);
        db_cfg.passwords = PasswordConfig {
            rules: vec!["*.db:duck:secret".to_owned()],
            ..Default::default()
        };
        let db_summary = search_paths(&db_cfg, &mut |_| {}).unwrap();
        assert_eq!(db_summary.warnings, 0);
        assert_eq!(db_summary.total_matches, 1);
    }
}

#[test]
fn json_and_jsonl_strip_leading_utf8_bom() {
    use dripgrep::catalog::catalog_paths;
    use dripgrep::head::{HeadConfig, head_paths};

    let dir = tempdir().unwrap();
    let bom_json = dir.path().join("bom.json");
    let bom_jsonl = dir.path().join("bom.jsonl");

    let mut json_bytes = b"\xEF\xBB\xBF".to_vec();
    json_bytes.extend_from_slice(br#"[{"id":1,"city":"berlin"},{"id":2,"city":"paris"}]"#);
    fs::write(&bom_json, json_bytes).unwrap();

    let mut jsonl_bytes = b"\xEF\xBB\xBF".to_vec();
    jsonl_bytes
        .extend_from_slice(b"{\"id\":1,\"city\":\"berlin\"}\n{\"id\":2,\"city\":\"paris\"}\n");
    fs::write(&bom_jsonl, jsonl_bytes).unwrap();

    for path in [&bom_json, &bom_jsonl] {
        // Search
        let mut s_evs = Vec::new();
        let s_sum = search_paths(
            &SearchConfig::new("berlin", vec![path.clone()]),
            &mut |ev| s_evs.push(ev),
        )
        .unwrap();
        assert_eq!(
            s_sum.warnings, 0,
            "unexpected warnings for {path:?}: {s_evs:?}"
        );
        assert_eq!(s_sum.total_matches, 1, "expected 1 match for {path:?}");

        // --where
        let mut w_evs = Vec::new();
        let w_sum = search_paths(
            &SearchConfig::new_where(vec!["id:2".to_owned()], vec![path.clone()]),
            &mut |ev| w_evs.push(ev),
        )
        .unwrap();
        assert_eq!(
            w_sum.warnings, 0,
            "unexpected where warnings for {path:?}: {w_evs:?}"
        );
        assert_eq!(w_sum.total_matches, 1);

        // --catalog
        let mut c_evs = Vec::new();
        let c_sum = catalog_paths(&SearchConfig::new("", vec![path.clone()]), &mut |ev| {
            c_evs.push(ev)
        })
        .unwrap();
        assert_eq!(
            c_sum.warnings, 0,
            "unexpected catalog warnings for {path:?}: {c_evs:?}"
        );
        assert_eq!(c_sum.files_cataloged, 1);

        // --head
        let mut h_evs = Vec::new();
        let h_sum = head_paths(&HeadConfig::new(vec![path.clone()]), &mut |ev| {
            h_evs.push(ev)
        })
        .unwrap();
        assert_eq!(
            h_sum.warnings, 0,
            "unexpected head warnings for {path:?}: {h_evs:?}"
        );
        assert_eq!(h_sum.files_sampled, 1);
    }
}

#[test]
fn duckdb_corrupt_file_in_encrypted_path_is_not_classified_encrypted() {
    let dir = tempdir().unwrap();
    let enc_dir = dir.path().join("encrypted_dir");
    fs::create_dir_all(&enc_dir).unwrap();
    let bad_db = enc_dir.join("bad_encrypt.duckdb");
    fs::write(&bad_db, b"this is definitely not a duckdb file").unwrap();

    let evs = collect_events(&SearchConfig::new("hello", vec![bad_db.clone()]));
    assert!(
        evs.iter()
            .any(|ev| matches!(ev, SearchEvent::Warning { path, .. } if path == &bad_db)),
        "expected warning for corrupt duckdb file: {evs:?}"
    );
    assert!(
        !evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning {
                code: Some(WarningCode::Encrypted),
                ..
            }
        )),
        "path containing 'encrypt' must not misclassify corrupt duckdb as Encrypted: {evs:?}"
    );
}

#[test]
fn sqlite_broken_virtual_table_warns_and_continues_in_search_and_catalog() {
    use dripgrep::catalog::{CatalogEvent, catalog_paths};

    let dir = tempdir().unwrap();
    let db_path = dir.path().join("partial_vt.sqlite");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE good_table (id INTEGER PRIMARY KEY, note TEXT);
             INSERT INTO good_table VALUES (1, 'berlin-ok');
             PRAGMA writable_schema = ON;
             INSERT INTO sqlite_master (type, name, tbl_name, rootpage, sql)
             VALUES ('table', 'bad_vt', 'bad_vt', 0, 'CREATE VIRTUAL TABLE bad_vt USING nonexistent_mod()');
             PRAGMA writable_schema = OFF;",
        )
        .unwrap();
    }

    // 1. Search warns on `bad_vt` but still finds match in `good_table`
    let evs = collect_events(&SearchConfig::new("berlin-ok", vec![db_path.clone()]));
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning { message, .. } if message.contains("bad_vt")
        )),
        "expected warning for bad_vt during search: {evs:?}"
    );
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { table: Some(t), kind: MatchKind::Value { .. }, .. } if t == "good_table"
        )),
        "expected match in good_table despite bad_vt: {evs:?}"
    );

    // 2. Catalog warns on `bad_vt` but still catalogs `good_table`
    let mut cat_evs = Vec::new();
    catalog_paths(&SearchConfig::new("", vec![db_path]), &mut |ev| {
        cat_evs.push(ev)
    })
    .unwrap();
    assert!(
        cat_evs.iter().any(|ev| matches!(
            ev,
            CatalogEvent::Warning { message, .. } if message.contains("bad_vt")
        )),
        "expected warning for bad_vt during catalog: {cat_evs:?}"
    );
    let entry = cat_evs
        .iter()
        .find_map(|ev| match ev {
            CatalogEvent::Catalog(e) => Some(e),
            _ => None,
        })
        .expect("expected catalog entry for sqlite db with broken virtual table");
    assert!(
        entry
            .tables
            .iter()
            .any(|t| t.name.as_deref() == Some("good_table") && !t.columns.is_empty()),
        "expected good_table columns in catalog: {entry:?}"
    );
}

#[test]
fn xlsx_schema_only_streams_sparse_and_offset_header_row() {
    use dripgrep::catalog::{CatalogEvent, catalog_paths};
    use std::io::Write;

    let dir = tempdir().unwrap();
    let xlsx_path = dir.path().join("sparse_header.xlsx");
    {
        let f = File::create(&xlsx_path).unwrap();
        let mut zip = zip::ZipWriter::new(f);
        let opts = zip::write::SimpleFileOptions::default();

        zip.start_file("[Content_Types].xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">
  <Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>
  <Default Extension="xml" ContentType="application/xml"/>
  <Override PartName="/xl/workbook.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet.main+xml"/>
  <Override PartName="/xl/worksheets/sheet1.xml" ContentType="application/vnd.openxmlformats-officedocument.spreadsheetml.worksheet+xml"/>
</Types>"#,
        )
        .unwrap();

        zip.start_file("_rels/.rels", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/officeDocument" Target="xl/workbook.xml"/>
</Relationships>"#,
        )
        .unwrap();

        zip.start_file("xl/workbook.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<workbook xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main" xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">
  <sheets>
    <sheet name="Sparse" sheetId="1" r:id="rId1"/>
  </sheets>
</workbook>"#,
        )
        .unwrap();

        zip.start_file("xl/_rels/workbook.xml.rels", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
  <Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet" Target="worksheets/sheet1.xml"/>
</Relationships>"#,
        )
        .unwrap();

        // Leading empty rows 1-2, sparse header row 3 (B3="alpha", D3="beta"), data row 4.
        zip.start_file("xl/worksheets/sheet1.xml", opts).unwrap();
        zip.write_all(
            br#"<?xml version="1.0" encoding="UTF-8"?>
<worksheet xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main">
  <sheetData>
    <row r="3">
      <c r="B3" t="inlineStr"><is><t>alpha</t></is></c>
      <c r="D3" t="inlineStr"><is><t>beta</t></is></c>
    </row>
    <row r="4">
      <c r="B4" t="inlineStr"><is><t>row_val</t></is></c>
      <c r="D4" t="inlineStr"><is><t>should_not_match_schema_only</t></is></c>
    </row>
  </sheetData>
</worksheet>"#,
        )
        .unwrap();
        zip.finish().unwrap();
    }

    // Full search schema matches
    let full_evs = collect_events(&SearchConfig::new(
        "alpha|beta|column_",
        vec![xlsx_path.clone()],
    ));
    let full_cols: Vec<String> = full_evs
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind: MatchKind::Schema { column, .. },
                ..
            } => Some(column.clone()),
            _ => None,
        })
        .collect();

    // --schema-only matches via streaming row-0 reader
    let mut schema_cfg = SearchConfig::new("alpha|beta|column_", vec![xlsx_path.clone()]);
    schema_cfg.scope = SearchScope::schema_only();
    let schema_evs = collect_events(&schema_cfg);
    let schema_cols: Vec<String> = schema_evs
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind: MatchKind::Schema { column, .. },
                ..
            } => Some(column.clone()),
            _ => None,
        })
        .collect();

    assert_eq!(full_cols, vec!["alpha", "column_1", "beta"]);
    assert_eq!(schema_cols, full_cols);

    // --catalog matches the same columns
    let mut cat_entries = Vec::new();
    catalog_paths(&SearchConfig::new("", vec![xlsx_path]), &mut |ev| {
        if let CatalogEvent::Catalog(e) = ev {
            cat_entries.push(e);
        }
    })
    .unwrap();
    assert_eq!(cat_entries.len(), 1);
    let cat_cols: Vec<&str> = cat_entries[0].tables[0]
        .columns
        .iter()
        .map(|c| c.column.as_str())
        .collect();
    assert_eq!(cat_cols, vec!["alpha", "column_1", "beta"]);
}
