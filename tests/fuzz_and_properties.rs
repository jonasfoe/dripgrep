mod common;
use common::*;

use std::io::Write;
use std::sync::OnceLock;

use arrow_array::builder::{Int32Builder, ListBuilder};
use arrow_array::{
    Array, BooleanArray, Decimal128Array, Float32Array, Int8Array, Int16Array, Int32Array,
    StructArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
};
use arrow_schema::Fields;
use proptest::prelude::*;

use dripgrep::catalog::catalog_paths;
use dripgrep::credentials::PasswordStore;
use dripgrep::format::FileSearchOptions;
use dripgrep::format::archive::parse_byte_size;
use dripgrep::format::container::{normalize_archive_member, normalize_container_table};
use dripgrep::format::hdf5::search_hdf5_cancellable;
use dripgrep::head::{HeadConfig, head_paths};
use dripgrep::matcher::{ColumnFilter, FieldPredicate, SearchQuery, TableFilter};
use dripgrep::text::{search_record_batch_where, select_where_column_indices};

#[derive(Debug, Clone)]
enum Mutation {
    Truncate(usize),
    FlipBits { offset: usize, mask: u8 },
    Overwrite { offset: usize, bytes: Vec<u8> },
    Insert { offset: usize, bytes: Vec<u8> },
    ReplaceAll(Vec<u8>),
}

fn mutation_strategy() -> impl Strategy<Value = Mutation> {
    prop_oneof![
        (0usize..4096).prop_map(Mutation::Truncate),
        (0usize..4096, 1u8..=255).prop_map(|(offset, mask)| Mutation::FlipBits { offset, mask }),
        (0usize..4096, proptest::collection::vec(any::<u8>(), 1..32))
            .prop_map(|(offset, bytes)| Mutation::Overwrite { offset, bytes }),
        (0usize..4096, proptest::collection::vec(any::<u8>(), 1..32))
            .prop_map(|(offset, bytes)| Mutation::Insert { offset, bytes }),
        proptest::collection::vec(any::<u8>(), 0..128).prop_map(Mutation::ReplaceAll),
    ]
}

fn apply_mutation(seed: &[u8], mutation: &Mutation) -> Vec<u8> {
    let mut out = seed.to_vec();
    match mutation {
        Mutation::Truncate(len) => {
            if !out.is_empty() {
                let target = (*len) % (out.len() + 1);
                out.truncate(target);
            }
        }
        Mutation::FlipBits { offset, mask } => {
            if !out.is_empty() {
                let idx = (*offset) % out.len();
                out[idx] ^= *mask;
            }
        }
        Mutation::Overwrite { offset, bytes } => {
            if !out.is_empty() {
                let start = (*offset) % out.len();
                for (i, b) in bytes.iter().enumerate() {
                    if start + i < out.len() {
                        out[start + i] = *b;
                    }
                }
            }
        }
        Mutation::Insert { offset, bytes } => {
            let idx = if out.is_empty() {
                0
            } else {
                (*offset) % (out.len() + 1)
            };
            out.splice(idx..idx, bytes.iter().copied());
        }
        Mutation::ReplaceAll(bytes) => {
            out = bytes.clone();
        }
    }
    out
}

fn build_arrow_file_bytes() -> Vec<u8> {
    let batch = build_fixture_batch();
    let mut buf = Vec::new();
    let mut writer = FileWriter::try_new(&mut buf, batch.schema().as_ref()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    buf
}

fn build_arrow_stream_bytes() -> Vec<u8> {
    let batch = build_fixture_batch();
    let mut buf = Vec::new();
    let mut writer = StreamWriter::try_new(&mut buf, batch.schema().as_ref()).unwrap();
    writer.write(&batch).unwrap();
    writer.finish().unwrap();
    buf
}

fn build_tar_bytes() -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    add_tar_bytes(
        &mut builder,
        "nested/data.csv",
        b"id,name\n1,alice\n2,bob\n",
    );
    add_tar_bytes(
        &mut builder,
        "nested/items.jsonl",
        b"{\"id\":1,\"tag\":\"foo\"}\n",
    );
    builder.into_inner().unwrap()
}

fn build_tar_gz_bytes() -> Vec<u8> {
    let tar_bytes = build_tar_bytes();
    let mut enc = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
    enc.write_all(&tar_bytes).unwrap();
    enc.finish().unwrap()
}

fn build_zst_csv_bytes() -> Vec<u8> {
    zstd::stream::encode_all(&b"id,name\n1,alice\n2,bob\n"[..], 1).unwrap()
}

fn build_deflated_zip_bytes() -> Vec<u8> {
    let opts = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    build_zip_with_options(&[
        ("data.csv", b"id,name\n1,alice\n", opts),
        ("nested.parquet", &build_two_rg_parquet_bytes(), opts),
    ])
}

fn build_hdf5_seed_bytes() -> Vec<u8> {
    use hdf5_pure::{AttrValue, FileBuilder};

    let mut fb = FileBuilder::new();
    fb.set_attr("title", AttrValue::VarLenString("fuzz-seed".to_owned()));
    fb.create_group_with("obs", |obs| {
        obs.set_attr("encoding-type", AttrValue::String("dataframe".to_owned()));
        obs.set_attr("_index", AttrValue::String("_index".to_owned()));
        obs.create_dataset("_index")
            .with_vlen_strings(&["c1", "c2"]);
        obs.create_dataset("label")
            .with_strings(&["alpha", "beta"])?;
        obs.create_dataset("score").with_i32_data(&[10, 20]);
        obs.create_dataset("ratio").with_f32_data(&[0.5, 1.5]);
        obs.create_dataset("big").with_u64_data(&[1, u64::MAX]);
        Ok(())
    })
    .unwrap();
    fb.finish().unwrap()
}

fn build_7z_bytes() -> Vec<u8> {
    let mut out = Vec::new();
    let mut cursor = std::io::Cursor::new(&mut out);
    let mut writer = sevenz_rust2::ArchiveWriter::new(&mut cursor).unwrap();
    let entry = sevenz_rust2::ArchiveEntry::new_file("a.csv");
    writer
        .push_archive_entry(
            entry,
            Some(std::io::Cursor::new(&b"id,name\n1,alice\n"[..])),
        )
        .unwrap();
    writer.finish().unwrap();
    out
}

fn seed_corpus() -> &'static Vec<(&'static str, Vec<u8>)> {
    static CORPUS: OnceLock<Vec<(&'static str, Vec<u8>)>> = OnceLock::new();
    CORPUS.get_or_init(|| {
        #[cfg_attr(not(feature = "duckdb"), allow(unused_mut))]
        let mut items = vec![
            ("parquet", build_two_rg_parquet_bytes()),
            ("arrow", build_arrow_file_bytes()),
            ("arrows", build_arrow_stream_bytes()),
            ("sqlite", build_sqlite_bytes()),
            ("xlsx", build_minimal_xlsx_bytes()),
            ("zip", build_stored_zip(&[("a.csv", b"k,v\n1,hello\n")])),
            ("zip", build_deflated_zip_bytes()),
            ("tar", build_tar_bytes()),
            ("tar.gz", build_tar_gz_bytes()),
            ("csv.zst", build_zst_csv_bytes()),
            ("7z", build_7z_bytes()),
            (
                "csv",
                b"id,name,note\n1,alice,\"hi,there\"\n2,bob,ok\n".to_vec(),
            ),
            (
                "jsonl",
                b"{\"id\":1,\"nested\":{\"k\":\"v\"},\"arr\":[1,2]}\n".to_vec(),
            ),
            (
                "json",
                b"[{\"id\":1,\"name\":\"alpha\"},{\"id\":2,\"name\":\"beta\"}]".to_vec(),
            ),
            ("h5", build_hdf5_seed_bytes()),
        ];
        #[cfg(feature = "duckdb")]
        {
            items.push(("duckdb", build_duckdb_bytes()));
        }
        items
    })
}

fn fuzz_search_config(path: PathBuf) -> SearchConfig {
    let mut cfg = SearchConfig::new("a", vec![path]);
    cfg.scope = SearchScope {
        schema: true,
        tables: true,
        values: true,
        metadata: true,
    };
    cfg.all_types = true;
    cfg.max_count = Some(50);
    cfg.max_archive_member_size = Some(1_048_576);
    cfg.max_archive_depth = Some(3);
    cfg.walk.search_zip = true;
    cfg.threads = 1;
    cfg
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(48))]

    #[test]
    fn mutated_format_and_archive_files_never_panic(
        seed_idx in 0usize..16,
        mutation in mutation_strategy(),
    ) {
        let corpus = seed_corpus();
        let (ext, seed) = &corpus[seed_idx % corpus.len()];
        let mutated = apply_mutation(seed, &mutation);

        let dir = tempdir().unwrap();
        let file_path = dir.path().join(format!("sample.{ext}"));
        fs::write(&file_path, &mutated).unwrap();

        let cfg = fuzz_search_config(file_path.clone());
        let _ = search_paths(&cfg, &mut |_| {});
        let _ = catalog_paths(&cfg, &mut |_| {});

        let mut head_cfg = HeadConfig::new(vec![file_path]);
        head_cfg.rows = 5;
        head_cfg.walk.search_zip = true;
        head_cfg.max_archive_member_size = Some(1_048_576);
        head_cfg.max_archive_depth = Some(3);
        let _ = head_paths(&head_cfg, &mut |_| {});
    }

    #[test]
    fn mutated_hdf5_never_panics_across_scopes_and_where(
        mutation in mutation_strategy(),
        all_types in any::<bool>(),
        use_where in any::<bool>(),
    ) {
        let seed = build_hdf5_seed_bytes();
        let mutated = apply_mutation(&seed, &mutation);

        let dir = tempdir().unwrap();
        let file_path = dir.path().join("sample.h5");
        fs::write(&file_path, &mutated).unwrap();

        let query = if use_where {
            let pred = FieldPredicate::parse("score:10", MatcherOptions::default()).unwrap();
            SearchQuery::Where(vec![pred])
        } else {
            SearchQuery::Pattern(
                dripgrep::matcher::Matcher::new("a", MatcherOptions::default()).unwrap()
            )
        };
        let mut opts = FileSearchOptions::default();
        opts.scope = SearchScope {
            schema: true,
            tables: true,
            values: true,
            metadata: true,
        };
        opts.all_types = all_types;
        opts.max_count = Some(50);
        let cancel = AtomicBool::new(false);
        let _ = search_hdf5_cancellable(&file_path, &query, &opts, &cancel, &mut |_| {});
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(128))]

    #[test]
    fn normalize_archive_member_is_safe_and_idempotent(raw in "\\PC{0,80}") {
        if let Some(norm) = normalize_archive_member(&raw) {
            prop_assert!(!norm.starts_with('/'));
            prop_assert!(!norm.split('/').any(|seg| seg == ".."));
            prop_assert_eq!(normalize_archive_member(&norm), Some(norm));
        }
    }

    #[test]
    fn normalize_container_table_is_safe_and_idempotent(raw in "\\PC{0,80}") {
        if let Some(norm) = normalize_container_table(&raw) {
            prop_assert!(!norm.starts_with('/'));
            prop_assert!(!norm.split('/').any(|seg| seg == ".."));
            prop_assert_eq!(normalize_container_table(&norm), Some(norm));
        }
    }

    #[test]
    fn parse_byte_size_never_panics_on_arbitrary_or_scaled_inputs(
        raw in "\\PC{0,40}",
        num in any::<u64>(),
        unit in prop_oneof!["", "B", "K", "KB", "KiB", "M", "MB", "MiB", "G", "GB", "GiB", "T", "TiB", "XYZ"],
    ) {
        let _ = parse_byte_size(&raw);
        let scaled = format!("{num}{unit}");
        let _ = parse_byte_size(&scaled);
    }

    #[test]
    fn matcher_and_credential_parsers_never_panic(
        raw in "\\PC{0,60}",
        case_insensitive in any::<bool>(),
        fixed_strings in any::<bool>(),
    ) {
        let opts = MatcherOptions {
            ignore_case: case_insensitive,
            smart_case: false,
            fixed_strings,
            word_regexp: false,
        };
        let _ = FieldPredicate::parse(&raw, opts);
        let _ = ColumnFilter::new(std::slice::from_ref(&raw), &[]);
        let _ = TableFilter::new(std::slice::from_ref(&raw));
        let mut pw = PasswordConfig::default();
        pw.rules.push(raw);
        let _ = PasswordStore::from_config(&pw);
    }

    #[test]
    fn where_eval_matches_expected_rows_across_typed_arrow_columns(
        i8_vals in prop::collection::vec(prop::option::of(any::<i8>()), 1..6),
        i16_vals in prop::collection::vec(prop::option::of(any::<i16>()), 1..6),
        i32_vals in prop::collection::vec(prop::option::of(any::<i32>()), 1..6),
        i64_vals in prop::collection::vec(prop::option::of(any::<i64>()), 1..6),
        u8_vals in prop::collection::vec(prop::option::of(any::<u8>()), 1..6),
        u16_vals in prop::collection::vec(prop::option::of(any::<u16>()), 1..6),
        u32_vals in prop::collection::vec(prop::option::of(any::<u32>()), 1..6),
        u64_vals in prop::collection::vec(prop::option::of(any::<u64>()), 1..6),
        f32_vals in prop::collection::vec(prop::option::of(-1000.0f32..1000.0f32), 1..6),
        f64_vals in prop::collection::vec(prop::option::of(-1000.0f64..1000.0f64), 1..6),
        bool_vals in prop::collection::vec(prop::option::of(any::<bool>()), 1..6),
        str_vals in prop::collection::vec(prop::option::of("[a-zA-Z0-9_ ]{0,12}"), 1..6),
        dec_vals in prop::collection::vec(prop::option::of(-10000i128..10000i128), 1..6),
        target_bool in any::<bool>(),
        target_str in "[a-zA-Z0-9_]{1,4}",
        case_insensitive in any::<bool>(),
    ) {
        let len = i8_vals
            .len()
            .min(i16_vals.len())
            .min(i32_vals.len())
            .min(i64_vals.len())
            .min(u8_vals.len())
            .min(u16_vals.len())
            .min(u32_vals.len())
            .min(u64_vals.len())
            .min(f32_vals.len())
            .min(f64_vals.len())
            .min(bool_vals.len())
            .min(str_vals.len())
            .min(dec_vals.len());

        let dict_arr: DictionaryArray<Int32Type> =
            str_vals.iter().take(len).map(|v| v.as_deref()).collect();
        let struct_fields = Fields::from(vec![
            Field::new("s_i64", DataType::Int64, true),
            Field::new("s_str", DataType::Utf8, true),
        ]);
        let struct_arr = StructArray::new(
            struct_fields.clone(),
            vec![
                Arc::new(Int64Array::from(i64_vals[..len].to_vec())) as ArrayRef,
                Arc::new(StringArray::from(str_vals[..len].to_vec())) as ArrayRef,
            ],
            None,
        );
        let mut list_builder = ListBuilder::new(Int32Builder::new());
        for v in i32_vals.iter().take(len) {
            list_builder.values().append_option(*v);
            list_builder.append(true);
        }
        let list_arr = list_builder.finish();
        let list_field = match list_arr.data_type() {
            DataType::List(f) => f.clone(),
            _ => unreachable!(),
        };

        let schema = Arc::new(Schema::new(vec![
            Field::new("c_i8", DataType::Int8, true),
            Field::new("c_i16", DataType::Int16, true),
            Field::new("c_i32", DataType::Int32, true),
            Field::new("c_i64", DataType::Int64, true),
            Field::new("c_u8", DataType::UInt8, true),
            Field::new("c_u16", DataType::UInt16, true),
            Field::new("c_u32", DataType::UInt32, true),
            Field::new("c_u64", DataType::UInt64, true),
            Field::new("c_f32", DataType::Float32, true),
            Field::new("c_f64", DataType::Float64, true),
            Field::new("c_bool", DataType::Boolean, true),
            Field::new("c_utf8", DataType::Utf8, true),
            Field::new("c_large", DataType::LargeUtf8, true),
            Field::new(
                "c_dict",
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                true,
            ),
            Field::new("c_dec", DataType::Decimal128(10, 2), true),
            Field::new("c_struct", DataType::Struct(struct_fields), true),
            Field::new("c_list", DataType::List(list_field), true),
        ]));

        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int8Array::from(i8_vals[..len].to_vec())),
                Arc::new(Int16Array::from(i16_vals[..len].to_vec())),
                Arc::new(Int32Array::from(i32_vals[..len].to_vec())),
                Arc::new(Int64Array::from(i64_vals[..len].to_vec())),
                Arc::new(UInt8Array::from(u8_vals[..len].to_vec())),
                Arc::new(UInt16Array::from(u16_vals[..len].to_vec())),
                Arc::new(UInt32Array::from(u32_vals[..len].to_vec())),
                Arc::new(UInt64Array::from(u64_vals[..len].to_vec())),
                Arc::new(Float32Array::from(f32_vals[..len].to_vec())),
                Arc::new(Float64Array::from(f64_vals[..len].to_vec())),
                Arc::new(BooleanArray::from(bool_vals[..len].to_vec())),
                Arc::new(StringArray::from(str_vals[..len].to_vec())),
                Arc::new(LargeStringArray::from(str_vals[..len].to_vec())),
                Arc::new(dict_arr),
                Arc::new(
                    Decimal128Array::from(dec_vals[..len].to_vec())
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                Arc::new(struct_arr),
                Arc::new(list_arr),
            ],
        )
        .unwrap();

        let dummy_path = Path::new("prop.parquet");
        let opts_exact = MatcherOptions {
            fixed_strings: true,
            ignore_case: case_insensitive,
            smart_case: false,
            word_regexp: false,
        };

        // Missing column skips zero rows
        let missing_pred = FieldPredicate::parse("does_not_exist:abc", opts_exact).unwrap();
        prop_assert_eq!(select_where_column_indices(&schema, &[missing_pred], &[]), None);

        // Exact bool predicate matches exact row indices
        let bool_pred =
            FieldPredicate::parse(&format!("c_bool:{target_bool}"), opts_exact).unwrap();
        let mut bool_rows = Vec::new();
        search_record_batch_where(dummy_path, &batch, 0, &[bool_pred], &[], None, &mut |ev| {
            if let SearchEvent::Match {
                kind: MatchKind::Value { row, .. },
                ..
            } = ev
            {
                bool_rows.push(row as usize);
            }
        });
        let expected_bool: Vec<usize> = bool_vals[..len]
            .iter()
            .enumerate()
            .filter_map(|(i, v)| (*v == Some(target_bool)).then_some(i))
            .collect();
        prop_assert_eq!(bool_rows, expected_bool);

        // Same-row AND semantics across bool + exact utf8 match (matches_str is exact unless globbed)
        let and_preds = vec![
            FieldPredicate::parse(&format!("c_bool:{target_bool}"), opts_exact).unwrap(),
            FieldPredicate::parse(&format!("c_utf8:{target_str}"), opts_exact).unwrap(),
        ];
        let mut and_rows = std::collections::BTreeSet::new();
        search_record_batch_where(dummy_path, &batch, 0, &and_preds, &[], None, &mut |ev| {
            if let SearchEvent::Match {
                kind: MatchKind::Value { row, .. },
                ..
            } = ev
            {
                and_rows.insert(row as usize);
            }
        });
        let expected_and: std::collections::BTreeSet<usize> = (0..len)
            .filter(|&i| {
                let bool_ok = bool_vals[i] == Some(target_bool);
                let str_ok = str_vals[i].as_deref().is_some_and(|s| {
                    if case_insensitive {
                        s.eq_ignore_ascii_case(&target_str)
                    } else {
                        s == target_str
                    }
                });
                bool_ok && str_ok
            })
            .collect();
        prop_assert_eq!(and_rows, expected_and);

        // Same-row AND semantics across bool + glob substring match (*val*)
        let opts_glob = MatcherOptions {
            fixed_strings: false,
            ignore_case: case_insensitive,
            smart_case: false,
            word_regexp: false,
        };
        let glob_preds = vec![
            FieldPredicate::parse(&format!("c_bool:{target_bool}"), opts_glob).unwrap(),
            FieldPredicate::parse(&format!("c_utf8:*{target_str}*"), opts_glob).unwrap(),
        ];
        let mut glob_rows = std::collections::BTreeSet::new();
        search_record_batch_where(dummy_path, &batch, 0, &glob_preds, &[], None, &mut |ev| {
            if let SearchEvent::Match {
                kind: MatchKind::Value { row, .. },
                ..
            } = ev
            {
                glob_rows.insert(row as usize);
            }
        });
        let expected_glob: std::collections::BTreeSet<usize> = (0..len)
            .filter(|&i| {
                let bool_ok = bool_vals[i] == Some(target_bool);
                let str_ok = str_vals[i].as_deref().is_some_and(|s| {
                    if case_insensitive {
                        s.to_ascii_lowercase().contains(&target_str.to_ascii_lowercase())
                    } else {
                        s.contains(&target_str)
                    }
                });
                bool_ok && str_ok
            })
            .collect();
        prop_assert_eq!(glob_rows, expected_glob);

        // Exercise remaining column types without panicking (i8..dec, struct, list, large, dict)
        for col in [
            "c_i8", "c_i16", "c_i32", "c_i64", "c_u8", "c_u16", "c_u32", "c_u64",
            "c_f32", "c_f64", "c_large", "c_dict", "c_dec", "c_struct.s_i64",
            "c_struct.s_str", "c_list",
        ] {
            let val = match col {
                "c_i8" => i8_vals[0].map(|v| v.to_string()).unwrap_or_else(|| "0".into()),
                "c_i16" => i16_vals[0].map(|v| v.to_string()).unwrap_or_else(|| "0".into()),
                "c_i32" => i32_vals[0].map(|v| v.to_string()).unwrap_or_else(|| "0".into()),
                "c_i64" | "c_struct.s_i64" => {
                    i64_vals[0].map(|v| v.to_string()).unwrap_or_else(|| "0".into())
                }
                "c_u8" => u8_vals[0].map(|v| v.to_string()).unwrap_or_else(|| "0".into()),
                "c_u16" => u16_vals[0].map(|v| v.to_string()).unwrap_or_else(|| "0".into()),
                "c_u32" => u32_vals[0].map(|v| v.to_string()).unwrap_or_else(|| "0".into()),
                "c_u64" => u64_vals[0].map(|v| v.to_string()).unwrap_or_else(|| "0".into()),
                "c_f32" => f32_vals[0].map(|v| v.to_string()).unwrap_or_else(|| "0".into()),
                "c_f64" => f64_vals[0].map(|v| v.to_string()).unwrap_or_else(|| "0".into()),
                "c_dec" => "0.00".into(),
                "c_list" => i32_vals[0].map(|v| v.to_string()).unwrap_or_else(|| "0".into()),
                _ => target_str.clone(),
            };
            let pred = FieldPredicate::parse(&format!("{col}:{val}"), opts_exact).unwrap();
            let _ = search_record_batch_where(dummy_path, &batch, 0, &[pred], &[], None, &mut |_| {});
        }
    }
}

#[test]
fn archive_deflate_bomb_respects_size_cap_and_leaves_no_temp_spills() {
    let dir = tempdir().unwrap();
    let zip_path = dir.path().join("bomb.zip");

    // 8 MiB of repetitive CSV data compresses down to a few KiB.
    let bomb_len = 8 * 1024 * 1024;
    let mut bomb = Vec::with_capacity(bomb_len + 16);
    bomb.extend_from_slice(b"col\n");
    bomb.resize(bomb_len, b'a');
    let opts = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    fs::write(
        &zip_path,
        build_zip_with_options(&[("big.csv", &bomb, opts)]),
    )
    .unwrap();

    let mut cfg = SearchConfig::new("needle", vec![zip_path]);
    cfg.walk.search_zip = true;
    cfg.max_archive_member_size = Some(64 * 1024);
    cfg.threads = 1;

    let mut saw_too_large = false;
    search_paths(&cfg, &mut |ev| {
        if let SearchEvent::Warning {
            code: Some(WarningCode::MemberTooLarge),
            ..
        } = ev
        {
            saw_too_large = true;
        }
    })
    .unwrap();

    assert!(
        saw_too_large,
        "expected WarningCode::MemberTooLarge for 8 MiB member under 64 KiB cap"
    );

    // Confirm no stray extracted files or temp directories remain inside the test dir.
    let remaining: Vec<_> = fs::read_dir(dir.path())
        .unwrap()
        .map(|e| e.unwrap().file_name())
        .collect();
    assert_eq!(
        remaining.len(),
        1,
        "unexpected leftover files: {remaining:?}"
    );
}
