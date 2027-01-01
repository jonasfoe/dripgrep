#![allow(unused_imports)]

mod common;
use common::*;

#[test]
fn nested_parquet_testdata_fixtures_search_schema_and_values() {
    let testdata = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("testdata");
    if !testdata.exists() {
        eprintln!(
            "skipping nested_parquet_testdata_fixtures_search_schema_and_values: ../testdata not present"
        );
        return;
    }

    // 1. nested_maps.snappy.parquet: Map<Utf8, Map<Int32, Boolean>> in column `a`
    let maps_path = testdata.join("nested_maps.snappy.parquet");
    let mut maps_cfg = SearchConfig::new(".*", vec![maps_path]);
    maps_cfg.scope = SearchScope::values_only();
    let maps_events = collect_events(&maps_cfg);
    let map_hits: Vec<(u64, String, Option<String>, String)> = maps_events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind:
                    MatchKind::Value {
                        row,
                        column,
                        field_path,
                        value,
                        ..
                    },
                ..
            } => Some((*row, column.clone(), field_path.clone(), value.clone())),
            _ => None,
        })
        .collect();
    assert!(
        !map_hits.is_empty(),
        "expected nested UTF-8 map keys in nested_maps.snappy.parquet"
    );
    assert!(
        map_hits
            .iter()
            .all(|(_, col, fp, _)| col == "a" && fp.as_deref() == Some("[].key"))
    );

    // 2. nested_lists.snappy.parquet: List<List<List<Utf8>>> in column `a`
    let lists_path = testdata.join("nested_lists.snappy.parquet");
    let mut lists_cfg = SearchConfig::new(".*", vec![lists_path]);
    lists_cfg.scope = SearchScope::values_only();
    let lists_events = collect_events(&lists_cfg);
    let list_hits: Vec<(u64, String, Option<String>, String)> = lists_events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind:
                    MatchKind::Value {
                        row,
                        column,
                        field_path,
                        value,
                        ..
                    },
                ..
            } => Some((*row, column.clone(), field_path.clone(), value.clone())),
            _ => None,
        })
        .collect();
    assert!(
        !list_hits.is_empty(),
        "expected nested UTF-8 list values in nested_lists.snappy.parquet"
    );
    assert!(
        list_hits
            .iter()
            .all(|(_, col, fp, _)| col == "a" && fp.as_deref() == Some("[][][]"))
    );

    // 3. nested_structs.rust.parquet: nested Struct fields (e.g. `roll_num.variance`)
    let structs_path = testdata.join("nested_structs.rust.parquet");
    let mut structs_cfg = SearchConfig::new("variance", vec![structs_path]);
    structs_cfg.scope = SearchScope::schema_only();
    let structs_events = collect_events(&structs_cfg);
    let struct_hits: Vec<_> = structs_events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind:
                    MatchKind::Schema {
                        column,
                        field_path,
                        spans,
                        ..
                    },
                ..
            } => Some((column.clone(), field_path.clone(), spans.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(struct_hits.len(), 36);
    let roll_hit = struct_hits
        .iter()
        .find(|(col, fp, _)| col == "roll_num" && fp.as_deref() == Some("variance"))
        .expect("roll_num.variance schema match");
    let display = format!("{}.{}", roll_hit.0, roll_hit.1.as_deref().unwrap());
    assert_eq!(&display[roll_hit.2[0].start..roll_hit.2[0].end], "variance");
}

#[test]
fn nested_null_masking_and_file_metadata_search() {
    use arrow_array::builder::{ListBuilder, MapBuilder, StringBuilder, StructBuilder};
    use arrow_schema::Fields;

    let dir = tempdir().unwrap();

    // Build Struct<city: Utf8> where row 1 is NULL at the Struct level even though child buffer has a value!
    let struct_fields: Fields = vec![Field::new("city", DataType::Utf8, true)].into();
    let mut sb = StructBuilder::new(struct_fields.clone(), vec![Box::new(StringBuilder::new())]);
    sb.field_builder::<StringBuilder>(0)
        .unwrap()
        .append_value("Berlin");
    sb.append(true);
    sb.field_builder::<StringBuilder>(0)
        .unwrap()
        .append_value("HiddenByNullParent");
    sb.append(false);
    let struct_arr: ArrayRef = Arc::new(sb.finish());

    // Build List<Struct<name: Utf8>>
    let elem_fields: Fields = vec![Field::new("name", DataType::Utf8, true)].into();
    let mut list_builder = ListBuilder::new(arrow_array::builder::StructBuilder::new(
        elem_fields.clone(),
        vec![Box::new(StringBuilder::new())],
    ));
    {
        let sb = list_builder.values();
        sb.field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("AliceTag");
        sb.append(true);
        list_builder.append(true);

        let sb = list_builder.values();
        sb.field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("BobTag");
        sb.append(true);
        list_builder.append(true);
    }
    let list_arr: ArrayRef = Arc::new(list_builder.finish());

    // Build Map<Utf8, Utf8>
    let mut map_builder = MapBuilder::new(None, StringBuilder::new(), StringBuilder::new());
    map_builder.keys().append_value("env_key");
    map_builder.values().append_value("prod_value");
    map_builder.append(true).unwrap();
    map_builder.keys().append_value("region_key");
    map_builder.values().append_value("eu_value");
    map_builder.append(true).unwrap();
    let map_arr: ArrayRef = Arc::new(map_builder.finish());

    let mut metadata = HashMap::new();
    metadata.insert("author".to_owned(), "bio_team".to_owned());
    metadata.insert(
        "dataset_note".to_owned(),
        "contains Berlin sample".to_owned(),
    );

    let schema = Arc::new(
        Schema::new(vec![
            Field::new("address", DataType::Struct(struct_fields), true),
            Field::new(
                "tags",
                DataType::List(Arc::new(Field::new(
                    "item",
                    DataType::Struct(elem_fields),
                    true,
                ))),
                true,
            ),
            Field::new("attrs", map_arr.data_type().clone(), true),
        ])
        .with_metadata(metadata),
    );

    let batch = RecordBatch::try_new(schema, vec![struct_arr, list_arr, map_arr]).unwrap();

    let pq_path = dir.path().join("nested_meta.parquet");
    let arrow_path = dir.path().join("nested_meta.arrow");
    write_parquet(&pq_path, &batch);
    write_arrow_file(&arrow_path, &batch);

    for path in [&pq_path, &arrow_path] {
        // Null parent Struct must mask child value
        let hidden_cfg = SearchConfig::new("HiddenByNullParent", vec![path.clone()]);
        let hidden_summary = search_paths(&hidden_cfg, &mut |_| {}).unwrap();
        assert_eq!(hidden_summary.total_matches, 0);

        // Search "Berlin" finds both address.city (row 0) AND metadata dataset_note!
        let berlin_cfg = SearchConfig::new("Berlin", vec![path.clone()]);
        let berlin_events = collect_events(&berlin_cfg);
        assert!(berlin_events.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { row: 0, column, field_path, .. },
                ..
            } if column == "address" && field_path.as_deref() == Some("city")
        )));
        assert!(berlin_events.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Metadata { key, .. },
                ..
            } if key == "dataset_note"
        )));

        // Metadata-only skips schema and values
        let mut meta_cfg = SearchConfig::new("bio_team|Berlin", vec![path.clone()]);
        meta_cfg.scope = SearchScope::metadata_only();
        let meta_events = collect_events(&meta_cfg);
        assert!(meta_events.iter().all(|ev| !matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Schema { .. } | MatchKind::Value { .. },
                ..
            }
        )));
        assert_eq!(
            meta_events
                .iter()
                .filter(|ev| matches!(
                    ev,
                    SearchEvent::Match {
                        kind: MatchKind::Metadata { .. },
                        ..
                    }
                ))
                .count(),
            2
        );

        // Column filter skips metadata
        let mut col_cfg = SearchConfig::new("Berlin", vec![path.clone()]);
        col_cfg.columns = vec!["address".to_owned()];
        let col_events = collect_events(&col_cfg);
        assert!(col_events.iter().all(|ev| !matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Metadata { .. },
                ..
            }
        )));

        // List<Struct<name>> value match
        let tag_cfg = SearchConfig::new("BobTag", vec![path.clone()]);
        let tag_events = collect_events(&tag_cfg);
        assert!(tag_events.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { row: 1, column, field_path, .. },
                ..
            } if column == "tags" && field_path.as_deref() == Some("[].name")
        )));

        // Map key & value matches
        let map_cfg = SearchConfig::new("env_key|eu_value", vec![path.clone()]);
        let map_events = collect_events(&map_cfg);
        assert!(map_events.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { row: 0, column, field_path, .. },
                ..
            } if column == "attrs" && field_path.as_deref() == Some("[].key")
        )));
        assert!(map_events.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { row: 1, column, field_path, .. },
                ..
            } if column == "attrs" && field_path.as_deref() == Some("[].value")
        )));
    }

    // Check human heading / no-heading formatting on nested + metadata
    let mut out = Vec::new();
    let mut err = Vec::new();
    let cfg = SearchConfig::new("Berlin|bio_team|BobTag", vec![pq_path.clone()]);
    {
        let mut printer = Printer::new(OutputFormat::Human, &mut out, &mut err).with_heading(false);
        search_paths(&cfg, &mut |ev| printer.write_event(&ev).unwrap()).unwrap();
        printer.flush().unwrap();
    }
    assert!(err.is_empty());
    let rendered = String::from_utf8(out).unwrap();
    assert!(rendered.contains(&format!(
        "{}:[metadata]:author: bio_team",
        pq_path.display()
    )));
    assert!(rendered.contains(&format!("{}:0:address.city: Berlin", pq_path.display())));
    assert!(rendered.contains(&format!("{}:1:tags[].name: BobTag", pq_path.display())));
}

#[test]
fn where_predicates_support_typed_globs_mixed_types_and_same_row_and() {
    use arrow_array::BooleanArray;
    use arrow_array::builder::{StringBuilder, StructBuilder};
    use arrow_schema::Fields;

    let dir = tempdir().unwrap();

    // File A: Int64 `user_id`, Utf8 `status`, Utf8 `go_id`, nested Struct `payload.user_id`
    let payload_fields: Fields = vec![Field::new("user_id", DataType::Int64, false)].into();
    let mut sb = StructBuilder::new(
        payload_fields.clone(),
        vec![Box::new(arrow_array::builder::Int64Builder::new())],
    );
    for uid in [1000i64, 10005, 1000] {
        sb.field_builder::<arrow_array::builder::Int64Builder>(0)
            .unwrap()
            .append_value(uid);
        sb.append(true);
    }

    let schema_a = Arc::new(Schema::new(vec![
        Field::new("user_id", DataType::Int64, false),
        Field::new("status", DataType::Utf8, false),
        Field::new("active", DataType::Boolean, false),
        Field::new("go_id", DataType::Utf8, false),
        Field::new("payload", DataType::Struct(payload_fields), false),
    ]));
    let batch_a = RecordBatch::try_new(
        schema_a,
        vec![
            Arc::new(Int64Array::from(vec![1000, 10005, 1000])),
            Arc::new(StringArray::from(vec!["ok", "failed", "failed"])),
            Arc::new(BooleanArray::from(vec![true, false, true])),
            Arc::new(StringArray::from(vec![
                "GO:0008150",
                "GO:0003674",
                "GO:0008150",
            ])),
            Arc::new(sb.finish()),
        ],
    )
    .unwrap();
    let path_a = dir.path().join("users_int.parquet");
    write_parquet(&path_a, &batch_a);

    // File B: String `user_id_foreign` (mixed type foreign key!)
    let schema_b = Arc::new(Schema::new(vec![Field::new(
        "user_id_foreign",
        DataType::Utf8,
        false,
    )]));
    let batch_b = RecordBatch::try_new(
        schema_b,
        vec![Arc::new(StringArray::from(vec!["1000", "10005", "21000"]))],
    )
    .unwrap();
    let path_b = dir.path().join("events_str.parquet");
    write_parquet(&path_b, &batch_b);

    // File C: Unrelated schema (must be skipped with rows_scanned == 0)
    let schema_c = Arc::new(Schema::new(vec![Field::new(
        "other_col",
        DataType::Utf8,
        false,
    )]));
    let mut sb_c = StringBuilder::new();
    sb_c.append_value("1000");
    let batch_c = RecordBatch::try_new(schema_c, vec![Arc::new(sb_c.finish())]).unwrap();
    let path_c = dir.path().join("unrelated.parquet");
    write_parquet(&path_c, &batch_c);

    // 1. `user_id*:1000` finds Int64 in File A (rows 0, 2) AND Utf8 in File B (row 0), skips 10005 and File C
    let cfg = SearchConfig::new_where(
        vec!["user_id*:1000".to_owned()],
        vec![dir.path().to_path_buf()],
    );
    let events = collect_events(&cfg);
    let hits: Vec<(PathBuf, u64, String, String)> = events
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
    assert_eq!(hits.len(), 3);
    assert!(
        hits.iter()
            .any(|(p, r, c, v)| p == &path_a && *r == 0 && c == "user_id" && v == "1000")
    );
    assert!(
        hits.iter()
            .any(|(p, r, c, v)| p == &path_a && *r == 2 && c == "user_id" && v == "1000")
    );
    assert!(
        hits.iter()
            .any(|(p, r, c, v)| p == &path_b && *r == 0 && c == "user_id_foreign" && v == "1000")
    );
    assert!(events.iter().any(|ev| matches!(
        ev,
        SearchEvent::End { path, stats, .. } if path == &path_c && stats.rows_scanned == 0
    )));

    // 2. Nested struct glob `*user_id*:1000` matches `payload.user_id` too
    let nested_cfg =
        SearchConfig::new_where(vec!["*user_id*:1000".to_owned()], vec![path_a.clone()]);
    let nested_events = collect_events(&nested_cfg);
    assert!(nested_events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Value { row: 0, column, field_path, value, .. },
            ..
        } if column == "payload" && field_path.as_deref() == Some("user_id") && value == "1000"
    )));

    // 3. Repeatable --where ANDs predicates on the same row: row 2 has user_id=1000 AND status=failed
    let and_cfg = SearchConfig::new_where(
        vec!["user_id*:1000".to_owned(), "status:FAILED".to_owned()],
        vec![dir.path().to_path_buf()],
    );
    let mut and_case_cfg = and_cfg;
    and_case_cfg.matcher.ignore_case = true;
    let and_events = collect_events(&and_case_cfg);
    let and_rows: Vec<(u64, String)> = and_events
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
        and_rows,
        vec![(2, "user_id".to_owned()), (2, "status".to_owned())]
    );

    // 4. Value containing `:` (GO:0008150) + Boolean predicate
    let colon_cfg = SearchConfig::new_where(
        vec!["go_id*:GO:0008150".to_owned(), "active:true".to_owned()],
        vec![path_a],
    );
    let colon_summary = search_paths(&colon_cfg, &mut |_| {}).unwrap();
    assert_eq!(colon_summary.total_matches, 4); // rows 0 and 2, 2 columns each
}

#[test]
fn cli_where_flag_searches_testdata_and_rejects_malformed_spec() {
    let testdata = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("testdata");

    if testdata.exists() {
        let out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
            .args(["--json", "--where", "id:42", "--"])
            .arg(&testdata)
            .output()
            .expect("run dripgrep --where");
        assert!(
            out.status.success(),
            "stderr: {}",
            String::from_utf8_lossy(&out.stderr)
        );
        let stdout = String::from_utf8(out.stdout).unwrap();
        let events: Vec<Value> = stdout
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert!(events.iter().any(|e| {
            e["type"] == "match"
                && e["kind"] == "value"
                && e["column"] == "id"
                && e["value"] == "42"
                && e["path"]
                    .as_str()
                    .is_some_and(|p| p.ends_with("userdata1.parquet"))
        }));
        // Files without `id` (like nested_lists.snappy.parquet) must have rows_scanned == 0
        assert!(events.iter().any(|e| {
            e["type"] == "end"
                && e["path"]
                    .as_str()
                    .is_some_and(|p| p.ends_with("nested_lists.snappy.parquet"))
                && e["stats"]["rows_scanned"] == 0
        }));
    }

    // Malformed --where missing `:` exits with code 2
    let dir = tempdir().unwrap();
    let bad = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--where", "missing_colon"])
        .arg(dir.path())
        .output()
        .expect("run malformed --where");
    assert_eq!(bad.status.code(), Some(2));
}

#[test]
fn map_brackets_and_nested_struct_values_and_where() {
    use arrow_array::builder::{MapBuilder, StringBuilder, StructBuilder};
    use arrow_array::{Array, ArrayRef};

    let dir = tempdir().unwrap();

    let val_fields = arrow_schema::Fields::from(vec![
        Field::new("city", DataType::Utf8, false),
        Field::new("notes", DataType::Utf8, false),
    ]);
    let val_builder = StructBuilder::new(
        val_fields.clone(),
        vec![
            Box::new(StringBuilder::new()),
            Box::new(StringBuilder::new()),
        ],
    );
    let mut map_builder = MapBuilder::new(None, StringBuilder::new(), val_builder);

    map_builder.keys().append_value("hq");
    {
        let vb = map_builder.values();
        vb.field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("Berlin");
        vb.field_builder::<StringBuilder>(1)
            .unwrap()
            .append_value("secret_raw_html");
        vb.append(true);
    }
    map_builder.append(true).unwrap();

    map_builder.keys().append_value("branch");
    {
        let vb = map_builder.values();
        vb.field_builder::<StringBuilder>(0)
            .unwrap()
            .append_value("Paris");
        vb.field_builder::<StringBuilder>(1)
            .unwrap()
            .append_value("main_office");
        vb.append(true);
    }
    map_builder.append(true).unwrap();

    let map_arr = map_builder.finish();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "attrs",
        map_arr.data_type().clone(),
        false,
    )]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(map_arr) as ArrayRef]).unwrap();

    let pq_path = dir.path().join("nested_map_struct.parquet");
    {
        let file = File::create(&pq_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }

    let arrow_path = dir.path().join("nested_map_struct.arrow");
    {
        let file = File::create(&arrow_path).unwrap();
        let mut writer = FileWriter::try_new(file, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }

    for path in [&pq_path, &arrow_path] {
        let cfg = SearchConfig::new("Berlin|hq", vec![path.clone()]);
        let evs = collect_events(&cfg);
        assert!(evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { row: 0, column, field_path, value, .. },
                ..
            } if column == "attrs" && field_path.as_deref() == Some("[].key") && value == "hq"
        )));
        assert!(evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { row: 0, column, field_path, value, .. },
                ..
            } if column == "attrs" && field_path.as_deref() == Some("[].value.city") && value == "Berlin"
        )));

        // `-c attrs[].value.city` includes Berlin and excludes `hq` / `secret_raw_html`
        let mut col_cfg = SearchConfig::new("Berlin|hq|secret_raw_html", vec![path.clone()]);
        col_cfg.columns = vec!["attrs[].value.city".to_owned()];
        let col_evs = collect_events(&col_cfg);
        assert_eq!(
            col_evs
                .iter()
                .filter(|e| matches!(e, SearchEvent::Match { .. }))
                .count(),
            1
        );
        assert!(col_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { row: 0, column, field_path, value, .. },
                ..
            } if column == "attrs" && field_path.as_deref() == Some("[].value.city") && value == "Berlin"
        )));

        // Typed `--where` on `[].value.city`
        let where_cfg = SearchConfig::new_where(
            vec!["attrs[].value.city:Berlin".to_owned()],
            vec![path.clone()],
        );
        let where_evs = collect_events(&where_cfg);
        assert!(where_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { row: 0, column, field_path, value, .. },
                ..
            } if column == "attrs" && field_path.as_deref() == Some("[].value.city") && value == "Berlin"
        )));
    }
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_nested_struct_list_array_map_parity() {
    let dir = tempdir().unwrap();
    let duck_path = dir.path().join("nested.duckdb");
    {
        let conn = duckdb::Connection::open(&duck_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE users (
                id INTEGER,
                address STRUCT(city VARCHAR, zip INTEGER),
                tags VARCHAR[],
                pair VARCHAR[2],
                attrs MAP(VARCHAR, VARCHAR),
                price DECIMAL(10, 2),
                payload VARIANT
             );
             INSERT INTO users VALUES
                (1, {'city': 'Berlin', 'zip': 10115}, ['rust', 'arrow'], ['alpha', 'beta'], MAP {'env': 'prod'}, 12.50, '{\"city\":\"Hamburg\"}'::VARIANT),
                (2, {'city': 'Munich', 'zip': 80331}, ['python'], ['gamma', 'delta'], MAP {'env': 'staging'}, 99.00, 42::VARIANT);",
        )
        .unwrap();
    }

    // 1. Default schema + text value search hits nested STRUCT/LIST/ARRAY/MAP
    let cfg = SearchConfig::new("Berlin|arrow|beta|prod|zip", vec![duck_path.clone()]);
    let evs = collect_events(&cfg);
    assert!(evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Schema { column, field_path, .. },
            ..
        } if t == "users" && column == "address" && field_path.as_deref() == Some("zip")
    )));
    assert!(evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, field_path, value, .. },
            ..
        } if t == "users" && column == "address" && field_path.as_deref() == Some("city") && value == "Berlin"
    )));
    assert!(evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, field_path, value, .. },
            ..
        } if t == "users" && column == "tags" && field_path.as_deref() == Some("[]") && value == "arrow"
    )));
    assert!(evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, field_path, value, .. },
            ..
        } if t == "users" && column == "pair" && field_path.as_deref() == Some("[]") && value == "beta"
    )));
    assert!(evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, field_path, value, .. },
            ..
        } if t == "users" && column == "attrs" && field_path.as_deref() == Some("[].value") && value == "prod"
    )));
    // VARIANT still works in the same table
    let var_evs = collect_events(&SearchConfig::new("Hamburg", vec![duck_path.clone()]));
    assert!(var_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, .. },
            ..
        } if t == "users" && column == "payload"
    )));

    // 2. `--all-types` searches nested integer leaf `address.zip` and DECIMAL `price`
    let mut all_cfg = SearchConfig::new("^10115$|^12\\.50$", vec![duck_path.clone()]);
    all_cfg.all_types = true;
    let all_evs = collect_events(&all_cfg);
    assert!(all_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, field_path, value, .. },
            ..
        } if t == "users" && column == "address" && field_path.as_deref() == Some("zip") && value == "10115"
    )));
    assert!(all_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, field_path: None, value, .. },
            ..
        } if t == "users" && column == "price" && value == "12.50"
    )));

    // 3. `-c address.city` narrows to that leaf
    let mut col_cfg = SearchConfig::new("Berlin|arrow|prod", vec![duck_path.clone()]);
    col_cfg.columns = vec!["address.city".to_owned()];
    let col_evs = collect_events(&col_cfg);
    assert_eq!(
        col_evs
            .iter()
            .filter(|e| matches!(e, SearchEvent::Match { .. }))
            .count(),
        1
    );

    // 4. Single and multi-clause `--where` on nested DuckDB columns
    let where_nested = SearchConfig::new_where(
        vec!["address.city:Berlin".to_owned()],
        vec![duck_path.clone()],
    );
    assert!(collect_events(&where_nested).iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            table: Some(t),
            kind: MatchKind::Value { row: 0, column, field_path, value, .. },
            ..
        } if t == "users" && column == "address" && field_path.as_deref() == Some("city") && value == "Berlin"
    )));

    let where_multi = SearchConfig::new_where(
        vec!["id:1".to_owned(), "address.city:Berlin".to_owned()],
        vec![duck_path],
    );
    let multi_evs = collect_events(&where_multi);
    assert_eq!(
        multi_evs
            .iter()
            .filter(|e| matches!(e, SearchEvent::Match { .. }))
            .count(),
        2
    );
}

#[test]
fn column_path_glob_subtree_and_case_sensitivity() {
    use arrow_array::ArrayRef;
    use arrow_array::builder::{ListBuilder, StringBuilder, StructBuilder};

    let dir = tempdir().unwrap();

    // Build Parquet & Arrow IPC with `address: Struct<city, notes>`, `tags: List<Struct<name>>`, `Email: Utf8`
    let addr_fields = arrow_schema::Fields::from(vec![
        Field::new("city", DataType::Utf8, false),
        Field::new("notes", DataType::Utf8, false),
    ]);
    let mut addr_builder = StructBuilder::new(
        addr_fields.clone(),
        vec![
            Box::new(StringBuilder::new()),
            Box::new(StringBuilder::new()),
        ],
    );
    addr_builder
        .field_builder::<StringBuilder>(0)
        .unwrap()
        .append_value("Berlin");
    addr_builder
        .field_builder::<StringBuilder>(1)
        .unwrap()
        .append_value("Berlin_notes");
    addr_builder.append(true);

    let tag_fields = arrow_schema::Fields::from(vec![Field::new("name", DataType::Utf8, false)]);
    let tag_sb = StructBuilder::new(tag_fields.clone(), vec![Box::new(StringBuilder::new())]);
    let mut tags_builder = ListBuilder::new(tag_sb);
    tags_builder
        .values()
        .field_builder::<StringBuilder>(0)
        .unwrap()
        .append_value("BerlinTag");
    tags_builder.values().append(true);
    tags_builder.append(true);

    let email_arr = StringArray::from(vec!["berlin@example.com"]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("address", DataType::Struct(addr_fields), false),
        Field::new(
            "tags",
            DataType::List(Arc::new(Field::new(
                "item",
                DataType::Struct(tag_fields),
                true,
            ))),
            false,
        ),
        Field::new("Email", DataType::Utf8, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(addr_builder.finish()) as ArrayRef,
            Arc::new(tags_builder.finish()) as ArrayRef,
            Arc::new(email_arr) as ArrayRef,
        ],
    )
    .unwrap();

    let pq_path = dir.path().join("cols.parquet");
    {
        let file = File::create(&pq_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    let arrow_path = dir.path().join("cols.arrow");
    {
        let file = File::create(&arrow_path).unwrap();
        let mut writer = FileWriter::try_new(file, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }
    let jsonl_path = dir.path().join("cols.jsonl");
    std::fs::write(
        &jsonl_path,
        "{\"address\":{\"city\":\"Berlin\",\"notes\":\"Berlin_notes\"},\"tags\":[{\"name\":\"BerlinTag\"}],\"Email\":\"berlin@example.com\"}\n",
    )
    .unwrap();
    let csv_path = dir.path().join("cols.csv");
    std::fs::write(&csv_path, "Email,city\nberlin@example.com,Berlin\n").unwrap();
    let sqlite_path = dir.path().join("cols.sqlite");
    {
        let conn = rusqlite::Connection::open(&sqlite_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE t (Email TEXT, city TEXT);
             INSERT INTO t VALUES ('berlin@example.com', 'Berlin');",
        )
        .unwrap();
    }

    for path in [&pq_path, &arrow_path, &jsonl_path] {
        // 1. Subtree: `-c address` hits both `address.city` and `address.notes`
        let mut sub_cfg = SearchConfig::new("Berlin", vec![path.clone()]);
        sub_cfg.scope = SearchScope::values_only();
        sub_cfg.columns = vec!["address".to_owned()];
        let sub_evs = collect_events(&sub_cfg);
        assert_eq!(
            sub_evs
                .iter()
                .filter(|e| matches!(e, SearchEvent::Match { .. }))
                .count(),
            2
        );

        // 2. Leaf path: `-c address.city` hits only `address.city`
        let mut leaf_cfg = SearchConfig::new("Berlin", vec![path.clone()]);
        leaf_cfg.scope = SearchScope::values_only();
        leaf_cfg.columns = vec!["address.city".to_owned()];
        let leaf_evs = collect_events(&leaf_cfg);
        assert_eq!(
            leaf_evs
                .iter()
                .filter(|e| matches!(e, SearchEvent::Match { .. }))
                .count(),
            1
        );
        assert!(leaf_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { column, field_path, .. },
                ..
            } if column == "address" && field_path.as_deref() == Some("city")
        )));

        // 3. Glob `-c "*.city"` and `-c "tags[].name"`
        let mut glob_cfg = SearchConfig::new("Berlin", vec![path.clone()]);
        glob_cfg.scope = SearchScope::values_only();
        glob_cfg.columns = vec!["*.city".to_owned(), "tags[].name".to_owned()];
        let glob_evs = collect_events(&glob_cfg);
        assert_eq!(
            glob_evs
                .iter()
                .filter(|e| matches!(e, SearchEvent::Match { .. }))
                .count(),
            2
        );
    }

    // 4. Case sensitivity across Parquet, CSV, SQLite: `-c email` excludes `Email`; `--icolumn email` includes `Email`
    for path in [&pq_path, &csv_path, &sqlite_path] {
        let mut cs_cfg = SearchConfig::new("berlin@example.com", vec![path.clone()]);
        cs_cfg.scope = SearchScope::values_only();
        cs_cfg.columns = vec!["email".to_owned()];
        assert_eq!(
            collect_events(&cs_cfg)
                .iter()
                .filter(|e| matches!(e, SearchEvent::Match { .. }))
                .count(),
            0
        );

        let mut ci_cfg = SearchConfig::new("berlin@example.com", vec![path.clone()]);
        ci_cfg.scope = SearchScope::values_only();
        ci_cfg.icolumns = vec!["email".to_owned()];
        assert_eq!(
            collect_events(&ci_cfg)
                .iter()
                .filter(|e| matches!(e, SearchEvent::Match { .. }))
                .count(),
            1
        );
    }

    // 5. CLI invalid glob in `-c` exits with code 2
    let out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["-c", "[invalid", "Berlin"])
        .arg(&pq_path)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn max_field_depth_default_warning_and_explicit_overrides() {
    let dir = tempdir().unwrap();

    // Build depth-70 JSONL record: top-level `col` + 70 nested `n` objects -> leaf `"deep_hit"` + shallow `"shallow_hit"`
    let mut json_str = String::from("{\"shallow\":\"shallow_hit\",\"deep\":");
    for _ in 0..70 {
        json_str.push_str("{\"n\":");
    }
    json_str.push_str("\"deep_hit\"");
    for _ in 0..70 {
        json_str.push('}');
    }
    json_str.push_str("}\n");
    let jsonl_path = dir.path().join("deep.jsonl");
    std::fs::write(&jsonl_path, json_str).unwrap();

    // Build depth-6 Arrow IPC & Parquet (safely within Flatbuffers schema verification depth):
    // `deep` -> Struct `n` x5 -> `leaf: Utf8` (total depth 6)
    let mut current_field = Field::new("leaf", DataType::Utf8, false);
    let mut current_arr: arrow_array::ArrayRef = Arc::new(StringArray::from(vec!["deep_hit"]));
    for _ in 0..5 {
        let fields = arrow_schema::Fields::from(vec![current_field]);
        current_arr = Arc::new(arrow_array::StructArray::new(
            fields.clone(),
            vec![current_arr],
            None,
        ));
        current_field = Field::new("n", DataType::Struct(fields), false);
    }
    let root_fields = arrow_schema::Fields::from(vec![current_field]);
    let root_struct: arrow_array::ArrayRef = Arc::new(arrow_array::StructArray::new(
        root_fields.clone(),
        vec![current_arr],
        None,
    ));
    let schema = Arc::new(Schema::new(vec![
        Field::new("shallow", DataType::Utf8, false),
        Field::new("deep", DataType::Struct(root_fields), false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(StringArray::from(vec!["shallow_hit"])),
            root_struct,
        ],
    )
    .unwrap();
    let pq_path = dir.path().join("nested_depth.parquet");
    {
        let file = File::create(&pq_path).unwrap();
        let mut writer = ArrowWriter::try_new(file, schema.clone(), None).unwrap();
        writer.write(&batch).unwrap();
        writer.close().unwrap();
    }
    let arrow_path = dir.path().join("nested_depth.arrow");
    {
        let file = File::create(&arrow_path).unwrap();
        let mut writer = FileWriter::try_new(file, &schema).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
    }

    // 1. Default safety cap (64) on depth-70 JSONL: matches shallow, skips depth 70, emits 1 warning before End (`-j 1` and `-j 4`)
    for threads in [1usize, 4] {
        let mut cfg = SearchConfig::new("hit", vec![jsonl_path.clone()]);
        cfg.threads = threads;
        let mut events = Vec::new();
        let summary = search_paths(&cfg, &mut |ev| events.push(ev)).unwrap();
        assert_eq!(
            summary.warnings, 1,
            "expected 1 warning for jsonl j={threads}"
        );
        assert_eq!(summary.total_matches, 1);
        let warnings: Vec<_> = events
            .iter()
            .filter(|e| matches!(e, SearchEvent::Warning { .. }))
            .collect();
        assert_eq!(warnings.len(), 1);
        assert!(matches!(
            warnings[0],
            SearchEvent::Warning {
                code: Some(WarningCode::DepthTruncated),
                ..
            }
        ));
        // Order: Begin -> Match -> Warning -> End
        assert!(matches!(events.first(), Some(SearchEvent::Begin { .. })));
        assert!(matches!(events.get(2), Some(SearchEvent::Warning { .. })));
        assert!(matches!(events.last(), Some(SearchEvent::End { .. })));
    }
    {
        let out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
            .args(["--json", "hit"])
            .arg(&jsonl_path)
            .output()
            .unwrap();
        assert!(out.status.success());
        let stdout = String::from_utf8(out.stdout).unwrap();
        assert!(
            stdout.contains("\"code\":\"depth_truncated\""),
            "got: {stdout}"
        );
    }

    // 2. Depth-6 Parquet & Arrow IPC under default safety cap: finds both shallow + deep_hit, 0 warnings
    for path in [&pq_path, &arrow_path] {
        let cfg = SearchConfig::new("hit", vec![path.clone()]);
        let mut events = Vec::new();
        let summary = search_paths(&cfg, &mut |ev| events.push(ev)).unwrap();
        assert_eq!(summary.warnings, 0);
        assert_eq!(summary.total_matches, 2);
    }

    // 3. Explicit `--max-field-depth 0` and `3`: matches only `shallow_hit`, silent (0 warnings)
    for path in [&jsonl_path, &pq_path, &arrow_path] {
        for depth in [0usize, 3] {
            let mut cfg = SearchConfig::new("hit", vec![path.clone()]);
            cfg.max_field_depth = Some(depth);
            let mut events = Vec::new();
            let summary = search_paths(&cfg, &mut |ev| events.push(ev)).unwrap();
            assert_eq!(summary.warnings, 0);
            assert_eq!(summary.total_matches, 1);
        }
    }

    // 4. Explicit `--max-field-depth`: depth 80 on JSONL, depth 6 on Parquet/Arrow (`-j 1` and `-j 4`), 0 warnings
    {
        let mut cfg = SearchConfig::new("hit", vec![jsonl_path.clone()]);
        cfg.max_field_depth = Some(80);
        let summary = search_paths(&cfg, &mut |_| {}).unwrap();
        assert_eq!(summary.warnings, 0);
        assert_eq!(summary.total_matches, 2);
    }
    for path in [&pq_path, &arrow_path] {
        for threads in [1usize, 4] {
            let mut cfg = SearchConfig::new("hit", vec![path.clone()]);
            cfg.max_field_depth = Some(6);
            cfg.threads = threads;
            let summary = search_paths(&cfg, &mut |_| {}).unwrap();
            assert_eq!(summary.warnings, 0);
            assert_eq!(summary.total_matches, 2);
        }
    }

    // 5. Explicit `--max-field-depth 2` via CLI: skips deeper fields silently (0 warnings)
    let out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--json", "--max-field-depth", "2", "hit"])
        .arg(&jsonl_path)
        .output()
        .unwrap();
    assert!(out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(!stdout.contains("\"type\":\"warning\""));
    assert!(!stdout.contains("deep_hit"));
    assert!(stdout.contains("shallow_hit"));
}

#[test]
fn literal_bracket_field_key_in_json() {
    let dir = tempdir().unwrap();
    let jsonl_path = dir.path().join("weird.jsonl");
    std::fs::write(&jsonl_path, "{\"meta\":{\"[weird]\":\"hello\"}}\n").unwrap();

    let cfg = SearchConfig::new("hello", vec![jsonl_path.clone()]);
    let evs = collect_events(&cfg);
    assert!(evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Value { row: 0, column, field_path, value, .. },
            ..
        } if column == "meta" && field_path.as_deref() == Some("[weird]") && value == "hello"
    )));

    let mut out = Vec::new();
    let mut err = Vec::new();
    {
        let mut printer = Printer::new(OutputFormat::Human, &mut out, &mut err).with_heading(false);
        search_paths(&cfg, &mut |ev| printer.write_event(&ev).unwrap()).unwrap();
        printer.flush().unwrap();
    }
    let rendered = String::from_utf8(out).unwrap();
    assert!(rendered.contains("meta.[weird]: hello"), "got: {rendered}");
}

#[test]
fn binary_as_utf8_searches_valid_utf8_and_skips_invalid_across_engines() {
    use arrow_array::builder::{FixedSizeBinaryBuilder, StructBuilder};
    use arrow_array::{BinaryArray, LargeBinaryArray};
    use arrow_ipc::writer::FileWriter as IpcFileWriter;

    let dir = tempdir().unwrap();

    // 1. Parquet with Binary, LargeBinary, FixedSizeBinary(4), and nested Struct<Binary>
    let inner_fields =
        arrow_schema::Fields::from(vec![Field::new("blob", DataType::Binary, false)]);
    let pq_schema = Arc::new(Schema::new(vec![
        Field::new("raw_bin", DataType::Binary, false),
        Field::new("large_bin", DataType::LargeBinary, false),
        Field::new("fixed_bin", DataType::FixedSizeBinary(4), false),
        Field::new("nested", DataType::Struct(inner_fields.clone()), false),
    ]));

    let raw_bin = BinaryArray::from(vec![
        b"alpha_needle".as_slice(),
        b"\xff\xfeinvalid_needle".as_slice(),
    ]);
    let large_bin = LargeBinaryArray::from(vec![
        b"\x80bad_bytes".as_slice(),
        b"large_needle_ok".as_slice(),
    ]);
    let mut fixed_builder = FixedSizeBinaryBuilder::new(4);
    fixed_builder.append_value(b"TAG1").unwrap();
    fixed_builder.append_value(b"\xff\xfe\xfd\xfc").unwrap();
    let fixed_bin = fixed_builder.finish();

    let mut nested_builder = StructBuilder::from_fields(inner_fields, 2);
    nested_builder
        .field_builder::<arrow_array::builder::BinaryBuilder>(0)
        .unwrap()
        .append_value(b"nested_needle");
    nested_builder.append(true);
    nested_builder
        .field_builder::<arrow_array::builder::BinaryBuilder>(0)
        .unwrap()
        .append_value(b"\xffnested_invalid");
    nested_builder.append(true);

    let pq_batch = RecordBatch::try_new(
        pq_schema.clone(),
        vec![
            Arc::new(raw_bin) as ArrayRef,
            Arc::new(large_bin) as ArrayRef,
            Arc::new(fixed_bin) as ArrayRef,
            Arc::new(nested_builder.finish()) as ArrayRef,
        ],
    )
    .unwrap();

    let pq_path = dir.path().join("blobs.parquet");
    {
        let f = fs::File::create(&pq_path).unwrap();
        let mut writer = ArrowWriter::try_new(f, pq_schema.clone(), None).unwrap();
        writer.write(&pq_batch).unwrap();
        writer.close().unwrap();
    }

    // 2. Arrow IPC with Binary column
    let ipc_path = dir.path().join("blobs.arrow");
    {
        let ipc_schema = Arc::new(Schema::new(vec![Field::new(
            "payload",
            DataType::Binary,
            false,
        )]));
        let ipc_batch = RecordBatch::try_new(
            ipc_schema.clone(),
            vec![Arc::new(BinaryArray::from(vec![
                b"ipc_needle_hit".as_slice(),
                b"\xff\xfe_skip".as_slice(),
            ])) as ArrayRef],
        )
        .unwrap();
        let f = fs::File::create(&ipc_path).unwrap();
        let mut w = IpcFileWriter::try_new(f, &ipc_schema).unwrap();
        w.write(&ipc_batch).unwrap();
        w.finish().unwrap();
    }

    // 3. SQLite with BLOB column
    let sqlite_path = dir.path().join("blobs.sqlite");
    {
        let conn = rusqlite::Connection::open(&sqlite_path).unwrap();
        conn.execute("CREATE TABLE items (id INTEGER, payload BLOB)", [])
            .unwrap();
        conn.execute(
            "INSERT INTO items (id, payload) VALUES (?1, ?2), (?3, ?4)",
            rusqlite::params![
                1i64,
                b"sqlite_needle_hit".as_slice(),
                2i64,
                b"\xff\xfe_sqlite_invalid".as_slice()
            ],
        )
        .unwrap();
    }

    // 4. Default search and --all-types both skip binary columns
    for all_types in [false, true] {
        let mut cfg = SearchConfig::new(
            "needle|TAG1",
            vec![pq_path.clone(), ipc_path.clone(), sqlite_path.clone()],
        );
        cfg.all_types = all_types;
        let evs = collect_events(&cfg);
        assert!(
            !evs.iter().any(|ev| matches!(
                ev,
                SearchEvent::Match {
                    kind: MatchKind::Value { .. },
                    ..
                }
            )),
            "binary columns should be skipped by default (all_types={all_types}): {evs:?}"
        );
    }

    // 5. CLI --binary-as-utf8 matches valid UTF-8 across Parquet, Arrow IPC, and SQLite
    let cli_out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args([
            "--json",
            "--binary-as-utf8",
            "needle|TAG1",
            pq_path.to_str().unwrap(),
            ipc_path.to_str().unwrap(),
            sqlite_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(cli_out.status.success());
    let matches: Vec<Value> = String::from_utf8(cli_out.stdout)
        .unwrap()
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["type"] == "match" && v["kind"] == "value")
        .collect();

    assert!(
        matches
            .iter()
            .any(|m| m["column"] == "raw_bin" && m["value"] == "alpha_needle")
    );
    assert!(
        matches
            .iter()
            .any(|m| m["column"] == "large_bin" && m["value"] == "large_needle_ok")
    );
    assert!(
        matches
            .iter()
            .any(|m| m["column"] == "fixed_bin" && m["value"] == "TAG1")
    );
    assert!(matches.iter().any(|m| {
        m["column"] == "nested" && m["field_path"] == "blob" && m["value"] == "nested_needle"
    }));
    assert!(
        matches
            .iter()
            .any(|m| m["column"] == "payload" && m["value"] == "ipc_needle_hit")
    );
    assert!(
        matches
            .iter()
            .any(|m| m["column"] == "payload" && m["value"] == "sqlite_needle_hit")
    );
    assert!(
        !matches
            .iter()
            .any(|m| m["value"].as_str().unwrap_or("").contains('\u{FFFD}')
                || m["value"].as_str().unwrap_or("").contains("invalid")),
        "invalid UTF-8 binary rows must be skipped strictly without replacement chars: {matches:?}"
    );

    // 6. --where with --binary-as-utf8 on Parquet nested binary + Arrow + SQLite
    let where_out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args([
            "--json",
            "--binary-as-utf8",
            "--where",
            "raw_bin:alpha_needle",
            "--where",
            "nested.blob:nested_needle",
            pq_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(where_out.status.success());
    let where_stdout = String::from_utf8(where_out.stdout).unwrap();
    assert!(where_stdout.contains("alpha_needle"));
    assert!(where_stdout.contains("nested_needle"));

    // 7. DuckDB BLOB column (when compiled with `duckdb` feature)
    #[cfg(feature = "duckdb")]
    {
        let ddb_path = dir.path().join("blobs.duckdb");
        let conn = duckdb::Connection::open(&ddb_path).unwrap();
        conn.execute(
            "CREATE TABLE ddb_blobs (id INTEGER, data BLOB); INSERT INTO ddb_blobs VALUES (1, 'duckdb_needle_ok'::BLOB), (2, '\\xFF\\xFEinvalid'::BLOB);",
            [],
        )
        .unwrap();
        drop(conn);

        let mut ddb_cfg = SearchConfig::new("duckdb_needle|invalid", vec![ddb_path.clone()]);
        ddb_cfg.binary_as_utf8 = true;
        let ddb_evs = collect_events(&ddb_cfg);
        assert!(
            ddb_evs.iter().any(|ev| matches!(
                ev,
                SearchEvent::Match {
                    kind: MatchKind::Value { row: 0, column, value, .. },
                    ..
                } if column == "data" && value == "duckdb_needle_ok"
            )),
            "expected DuckDB BLOB match with --binary-as-utf8: {ddb_evs:?}"
        );
        assert!(
            !ddb_evs.iter().any(|ev| matches!(
                ev,
                SearchEvent::Match {
                    kind: MatchKind::Value { value, .. },
                    ..
                } if value.contains("invalid")
            )),
            "invalid UTF-8 DuckDB BLOB row must be skipped: {ddb_evs:?}"
        );

        let mut ddb_where = SearchConfig::new_where(
            vec!["id:1".to_owned(), "data:duckdb_needle_ok".to_owned()],
            vec![ddb_path],
        );
        ddb_where.binary_as_utf8 = true;
        let ddb_where_evs = collect_events(&ddb_where);
        assert!(ddb_where_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { column, value, .. },
                ..
            } if column == "data" && value == "duckdb_needle_ok"
        )));
    }
}

#[test]
fn parquet_row_group_minmax_bloom_dictionary_pruning_and_fallback() {
    use arrow_array::{BooleanArray, Float64Array, UInt32Array};
    use parquet::file::properties::{EnabledStatistics, WriterProperties};

    let dir = tempdir().unwrap();

    // 1. Min/max stats + all-null + dictionary + prefix glob across 3 row groups (10 rows each)
    let stats_schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("uid", DataType::UInt32, false),
        Field::new("score", DataType::Float64, false),
        Field::new("active", DataType::Boolean, false),
        Field::new("city", DataType::Utf8, false),
        Field::new("notes", DataType::Utf8, true),
    ]));
    let stats_path = dir.path().join("stats_pruning.parquet");
    {
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(10))
            .set_statistics_enabled(EnabledStatistics::Chunk)
            .build();
        let f = fs::File::create(&stats_path).unwrap();
        let mut w = ArrowWriter::try_new(f, stats_schema.clone(), Some(props)).unwrap();
        for rg in 0..3usize {
            let mut ids = Vec::new();
            let mut uids = Vec::new();
            let mut scores = Vec::new();
            let mut actives = Vec::new();
            let mut cities = Vec::new();
            let mut notes: Vec<Option<&str>> = Vec::new();
            for i in 0..10usize {
                ids.push((rg * 100 + i) as i64);
                uids.push((rg * 100 + i) as u32);
                scores.push(if rg == 1 && i == 4 { 42.5 } else { rg as f64 });
                actives.push(rg > 0);
                cities.push(match rg {
                    0 => "alpha_town",
                    1 => "berlin_mid",
                    _ => "zurich_end",
                });
                notes.push(if rg == 1 && i == 7 {
                    Some("sparse_note_hit")
                } else {
                    None
                });
            }
            let batch = RecordBatch::try_new(
                stats_schema.clone(),
                vec![
                    Arc::new(Int64Array::from(ids)) as ArrayRef,
                    Arc::new(UInt32Array::from(uids)) as ArrayRef,
                    Arc::new(Float64Array::from(scores)) as ArrayRef,
                    Arc::new(BooleanArray::from(actives)) as ArrayRef,
                    Arc::new(StringArray::from(cities)) as ArrayRef,
                    Arc::new(StringArray::from(notes)) as ArrayRef,
                ],
            )
            .unwrap();
            w.write(&batch).unwrap();
            w.flush().unwrap();
        }
        w.close().unwrap();
    }

    let check_rows_scanned = |cfg: &SearchConfig, expected_scanned: u64, expected_row: u64| {
        let evs = collect_events(cfg);
        assert!(
            evs.iter().any(|ev| matches!(
                ev,
                SearchEvent::Match { kind: MatchKind::Value { row, .. }, .. }
                    if *row == expected_row
            )),
            "expected hit at row {expected_row} in {evs:?}"
        );
        let end_rows = evs.iter().find_map(|ev| match ev {
            SearchEvent::End { stats, .. } => Some(stats.rows_scanned),
            _ => None,
        });
        assert_eq!(end_rows, Some(expected_scanned));
    };

    // Signed Int64 min/max pruning: id:205 -> RG2 only (10 rows scanned, global row 25)
    check_rows_scanned(
        &SearchConfig::new_where(vec!["id:205".to_owned()], vec![stats_path.clone()]),
        10,
        25,
    );
    // Unsigned UInt32 min/max pruning: uid:205 -> RG2 only (10 rows scanned, global row 25)
    check_rows_scanned(
        &SearchConfig::new_where(vec!["uid:205".to_owned()], vec![stats_path.clone()]),
        10,
        25,
    );
    // Float64 min/max pruning: score:42.5 -> RG1 only (10 rows scanned, global row 14)
    check_rows_scanned(
        &SearchConfig::new_where(vec!["score:42.5".to_owned()], vec![stats_path.clone()]),
        10,
        14,
    );
    // Boolean min/max pruning: active:false -> RG0 only (10 rows scanned, row 0)
    check_rows_scanned(
        &SearchConfig::new_where(vec!["active:false".to_owned()], vec![stats_path.clone()]),
        10,
        0,
    );
    // String prefix glob min/max + dictionary: city:ber* -> RG1 only (10 rows scanned, row 10)
    check_rows_scanned(
        &SearchConfig::new_where(vec!["city:ber*".to_owned()], vec![stats_path.clone()]),
        10,
        10,
    );
    // All-null pruning in Pattern & Where modes: notes all-null in RG0 & RG2 -> RG1 only
    let mut null_pat_cfg = SearchConfig::new("sparse_note_hit", vec![stats_path.clone()]);
    null_pat_cfg.columns = vec!["notes".to_owned()];
    check_rows_scanned(&null_pat_cfg, 10, 17);
    check_rows_scanned(
        &SearchConfig::new_where(
            vec!["notes:sparse_note_hit".to_owned()],
            vec![stats_path.clone()],
        ),
        10,
        17,
    );

    // Case-insensitive Pattern regex + wildcard --where use dictionary-page pruning (RG2 only)
    let mut regex_i_cfg = SearchConfig::new("ZURICH", vec![stats_path.clone()]);
    regex_i_cfg.matcher.ignore_case = true;
    regex_i_cfg.threads = 1;
    check_rows_scanned(&regex_i_cfg, 10, 20);

    // Parallel fan-out (-j 4) parity when early RGs are pruned (slot_idx indexing test)
    let mut par_cfg = regex_i_cfg.clone();
    par_cfg.threads = 4;
    check_rows_scanned(&par_cfg, 10, 20);

    // 2. Bloom filter pruning (dictionary disabled; target lies inside [min, max]!)
    let bloom_schema = Arc::new(Schema::new(vec![
        Field::new("token", DataType::Int64, false),
        Field::new("tag", DataType::Utf8, false),
    ]));
    let bloom_path = dir.path().join("bloom_pruning.parquet");
    {
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .set_bloom_filter_enabled(true)
            .build();
        let f = fs::File::create(&bloom_path).unwrap();
        let mut w = ArrowWriter::try_new(f, bloom_schema.clone(), Some(props)).unwrap();

        // RG0: [1, 1000] and ["aaa_min", "zzz_max"] -> lacks 500 and "needle_mid"!
        let b0 = RecordBatch::try_new(
            bloom_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 1000])) as ArrayRef,
                Arc::new(StringArray::from(vec!["aaa_min", "zzz_max"])) as ArrayRef,
            ],
        )
        .unwrap();
        w.write(&b0).unwrap();
        w.flush().unwrap();

        // RG1: [1, 500, 1000] and ["aaa_min", "needle_mid", "zzz_max"] -> contains targets!
        let b1 = RecordBatch::try_new(
            bloom_schema.clone(),
            vec![
                Arc::new(Int64Array::from(vec![1, 500, 1000])) as ArrayRef,
                Arc::new(StringArray::from(vec!["aaa_min", "needle_mid", "zzz_max"])) as ArrayRef,
            ],
        )
        .unwrap();
        w.write(&b1).unwrap();
        w.flush().unwrap();
        w.close().unwrap();
    }

    // Both `--where token:500` and `--where tag:needle_mid` must prune RG0 via Bloom filter!
    check_rows_scanned(
        &SearchConfig::new_where(vec!["token:500".to_owned()], vec![bloom_path.clone()]),
        3,
        3,
    );
    check_rows_scanned(
        &SearchConfig::new_where(vec!["tag:needle_mid".to_owned()], vec![bloom_path.clone()]),
        3,
        3,
    );

    // 3. Dictionary fallback safety: when a chunk overflows dictionary and writes PLAIN pages,
    // dictionary pruning MUST NOT falsely skip the fallback value!
    let fb_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, false)]));
    let fb_path = dir.path().join("dict_fallback.parquet");
    {
        let props = WriterProperties::builder()
            .set_dictionary_page_size_limit(16)
            .set_data_page_row_count_limit(4)
            .build();
        let f = fs::File::create(&fb_path).unwrap();
        let mut w = ArrowWriter::try_new(f, fb_schema.clone(), Some(props)).unwrap();
        let vals: Vec<String> = (0..12)
            .map(|i| {
                if i == 10 {
                    "fallback_page_needle_target".to_owned()
                } else {
                    format!("distinct_padding_entry_{i:04}_xxxxxxxxxxxxxxxxxxxx")
                }
            })
            .collect();
        let batch = RecordBatch::try_new(
            fb_schema,
            vec![Arc::new(StringArray::from(vals)) as ArrayRef],
        )
        .unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }

    let fb_evs = collect_events(&SearchConfig::new(
        "fallback_page_needle_target",
        vec![fb_path],
    ));
    assert!(
        fb_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { row: 10, value, .. },
                ..
            } if value == "fallback_page_needle_target"
        )),
        "value in PLAIN fallback page must never be skipped by dictionary pruning: {fb_evs:?}"
    );
}

#[test]
fn where_exact_64bit_ints_parquet_glob_prefix_and_geoparquet() {
    let dir = tempdir().unwrap();

    // 1. Exact 64-bit integer matching above 2^53 across CSV, JSONL, and SQLite
    let csv_path = dir.path().join("big_ids.csv");
    fs::write(
        &csv_path,
        "id,label\n9007199254740992,exact\n9007199254740993,neighbor\n",
    )
    .unwrap();
    let jsonl_path = dir.path().join("big_ids.jsonl");
    fs::write(
        &jsonl_path,
        "{\"id\":9007199254740992,\"label\":\"exact\"}\n{\"id\":9007199254740993,\"label\":\"neighbor\"}\n",
    )
    .unwrap();
    let sqlite_path = dir.path().join("big_ids.sqlite");
    {
        let conn = rusqlite::Connection::open(&sqlite_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE t (id INTEGER, label TEXT);
             INSERT INTO t VALUES (9007199254740992, 'exact'), (9007199254740993, 'neighbor');",
        )
        .unwrap();
    }

    for path in [&csv_path, &jsonl_path, &sqlite_path] {
        let evs = collect_events(&SearchConfig::new_where(
            vec!["id:9007199254740992".to_owned()],
            vec![path.clone()],
        ));
        let vals: Vec<_> = evs
            .iter()
            .filter_map(|ev| match ev {
                SearchEvent::Match {
                    kind: MatchKind::Value { value, .. },
                    ..
                } => Some(value.as_str()),
                _ => None,
            })
            .collect();
        assert_eq!(vals, vec!["9007199254740992"], "path={path:?}");
    }

    // 2. Parquet & .geoparquet glob-metacharacter prefix pruning (`[A-Z]*`, `{prod,stage}*`)
    let schema = Arc::new(Schema::new(vec![Field::new("tag", DataType::Utf8, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec![
            "Alpha", "beta", "prod_1", "stage_1", "dev_1",
        ])) as ArrayRef],
    )
    .unwrap();
    let geopq_path = dir.path().join("regions.geoparquet");
    {
        let f = fs::File::create(&geopq_path).unwrap();
        let mut w = ArrowWriter::try_new(f, schema, None).unwrap();
        w.write(&batch).unwrap();
        w.close().unwrap();
    }
    assert_eq!(
        dripgrep::model::Format::from_member_name("nested/regions.geoparquet"),
        Some(dripgrep::model::Format::Parquet)
    );

    let bracket_evs = collect_events(&SearchConfig::new_where(
        vec!["tag:[A-Z]*".to_owned()],
        vec![geopq_path.clone()],
    ));
    let bracket_vals: Vec<_> = bracket_evs
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind: MatchKind::Value { value, .. },
                ..
            } => Some(value.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(bracket_vals, vec!["Alpha"]);

    let brace_evs = collect_events(&SearchConfig::new_where(
        vec!["tag:{prod,stage}*".to_owned()],
        vec![geopq_path],
    ));
    let brace_vals: Vec<_> = brace_evs
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind: MatchKind::Value { value, .. },
                ..
            } => Some(value.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(brace_vals, vec!["prod_1", "stage_1"]);
}

#[cfg(feature = "duckdb")]
#[test]
fn duckdb_where_exact_64bit_int_and_mixed_nested_decimal_variant() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("mixed.duckdb");
    {
        let conn = duckdb::Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE items (
                id BIGINT,
                price DECIMAL(10,2),
                meta STRUCT(env VARCHAR),
                extra VARIANT
            );
            INSERT INTO items VALUES
                (9007199254740992, 12.34, {'env': 'prod'}, 'v_hit'::VARIANT),
                (9007199254740993, 56.78, {'env': 'stage'}, 'v_miss'::VARIANT);",
        )
        .unwrap();
    }

    // 1. Exact 64-bit integer matching in DuckDB
    let id_evs = collect_events(&SearchConfig::new_where(
        vec!["id:9007199254740992".to_owned()],
        vec![db_path.clone()],
    ));
    let id_vals: Vec<_> = id_evs
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind: MatchKind::Value { value, .. },
                ..
            } => Some(value.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(id_vals, vec!["9007199254740992"]);

    // 2. Multi-clause --where mixing nested STRUCT with DECIMAL
    let dec_evs = collect_events(&SearchConfig::new_where(
        vec!["meta.env:prod".to_owned(), "price:12.34".to_owned()],
        vec![db_path.clone()],
    ));
    assert_eq!(
        dec_evs
            .iter()
            .filter(|ev| matches!(
                ev,
                SearchEvent::Match {
                    kind: MatchKind::Value { .. },
                    ..
                }
            ))
            .count(),
        2,
        "expected nested + decimal matches: {dec_evs:?}"
    );

    // 3. Multi-clause --where mixing nested STRUCT with VARIANT
    let var_evs = collect_events(&SearchConfig::new_where(
        vec!["meta.env:prod".to_owned(), "extra:v_hit".to_owned()],
        vec![db_path],
    ));
    assert_eq!(
        var_evs
            .iter()
            .filter(|ev| matches!(
                ev,
                SearchEvent::Match {
                    kind: MatchKind::Value { .. },
                    ..
                }
            ))
            .count(),
        2,
        "expected nested + variant matches: {var_evs:?}"
    );
}

#[test]
fn where_respects_fixed_strings_and_rejects_non_value_scopes() {
    use dripgrep::matcher::{FieldPredicate, MatcherOptions};

    let fixed_opts = MatcherOptions {
        fixed_strings: true,
        ..MatcherOptions::default()
    };
    let pred = FieldPredicate::parse("code:a*b", fixed_opts).expect("parse fixed predicate");
    assert!(pred.matches_str("a*b"));
    assert!(!pred.matches_str("axxxb"));
    assert_eq!(pred.case_sensitive_prefix(), Some("a*b"));

    let dir = tempdir().expect("tempdir");
    let csv = dir.path().join("items.csv");
    fs::write(&csv, "code\na*b\naxxxb\n").expect("write csv");

    let mut cfg = SearchConfig::new_where(vec!["code:a*b".to_owned()], vec![csv.clone()]);
    cfg.matcher.fixed_strings = true;
    let evs = collect_events(&cfg);
    let hits: Vec<&str> = evs
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind: MatchKind::Value { value, .. },
                ..
            } => Some(value.as_str()),
            _ => None,
        })
        .collect();
    assert_eq!(hits, vec!["a*b"]);

    // CLI rejects --where combined with non-value scopes
    let bin = env!("CARGO_BIN_EXE_dripgrep");
    for extra in [
        vec!["--schema-only"],
        vec!["--metadata-only"],
        vec!["--scope", "schema"],
        vec!["--scope", "tables,metadata"],
    ] {
        let out = std::process::Command::new(bin)
            .args(["--where", "code:a*b"])
            .args(&extra)
            .arg(&csv)
            .output()
            .expect("run dripgrep");
        assert_eq!(
            out.status.code(),
            Some(2),
            "expected exit 2 for {extra:?}, got {:?} stdout={} stderr={}",
            out.status.code(),
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
