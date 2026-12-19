#![allow(unused_imports)]

mod common;
use common::*;

#[test]
fn archive_uncompressed_tar_zip_and_mzpeak_default_on() {
    let dir = tempdir().unwrap();
    let two_rg_pq = build_two_rg_parquet_bytes();
    let xlsx_bytes = build_minimal_xlsx_bytes();
    let sqlite_bytes = build_sqlite_bytes();
    #[cfg(feature = "duckdb")]
    let duckdb_bytes = build_duckdb_bytes();

    // 1. Loose filesystem file + .tar with multi-RG Parquet, CSV, JSONL, XLSX, and a symlink
    let loose_csv = dir.path().join("loose.csv");
    fs::write(&loose_csv, "email\nloose@berlin.de\n").unwrap();

    let tar_path = dir.path().join("bundle.tar");
    {
        let mut builder = tar::Builder::new(Vec::new());
        add_tar_bytes(&mut builder, "nested/two_rg.parquet", &two_rg_pq);
        add_tar_bytes(&mut builder, "nested/users.csv", b"id,email\n1,csv@berlin.de\n");
        add_tar_bytes(&mut builder, "sub/events.jsonl", b"{\"city\":\"berlin\"}\n");
        add_tar_bytes(&mut builder, "work/book.xlsx", &xlsx_bytes);
        let mut sym = tar::Header::new_gnu();
        sym.set_entry_type(tar::EntryType::Symlink);
        sym.set_size(0);
        sym.set_mode(0o777);
        builder
            .append_link(&mut sym, "nested/symlink.csv", "nested/users.csv")
            .unwrap();
        let tar_bytes = builder.into_inner().unwrap();
        fs::write(&tar_path, tar_bytes).unwrap();
    }

    // 2. Stored .zip with SQLite, magic .db, optional DuckDB, and traversal ../escape.csv (skipped)
    let zip_path = dir.path().join("db_pack.zip");
    #[cfg_attr(not(feature = "duckdb"), allow(unused_mut))]
    let mut zip_entries: Vec<(&str, &[u8])> = vec![
        ("db/users.sqlite", &sqlite_bytes),
        ("db/magic.db", &sqlite_bytes),
        ("../escape.csv", b"email\nescape@berlin.de\n"),
    ];
    #[cfg(feature = "duckdb")]
    zip_entries.push(("db/analytics.duckdb", &duckdb_bytes));
    fs::write(&zip_path, build_stored_zip(&zip_entries)).unwrap();

    // 3. .mzpeak container with mzpeak_index.json metadata + Parquet
    let mzpeak_path = dir.path().join("dataset.mzpeak");
    let manifest = br#"{"instrument":"timsTOF","facility":"berlin proteomics core"}"#;
    fs::write(
        &mzpeak_path,
        build_stored_zip(&[
            ("mzpeak_index.json", manifest),
            ("spectra/peaks.parquet", &two_rg_pq),
        ]),
    )
    .unwrap();

    // 4. Ignored .jar ZIP disguise (must NOT be traversed)
    let jar_path = dir.path().join("plugin.jar");
    fs::write(&jar_path, build_stored_zip(&[("data.csv", b"email\nhidden@berlin.de\n")])).unwrap();

    // Verify exact parity between -j 1 and -j 4 (breadth-first + idle-worker fan-out + ParquetRG fan-out)
    let mut cfg_seq = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    cfg_seq.threads = 1;
    let mut evs_seq = Vec::new();
    let sum_seq = search_paths(&cfg_seq, &mut |ev| evs_seq.push(ev)).unwrap();

    let mut cfg_par = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    cfg_par.threads = 4;
    let mut evs_par = Vec::new();
    let sum_par = search_paths(&cfg_par, &mut |ev| evs_par.push(ev)).unwrap();

    assert_eq!(sum_seq.warnings, 0, "unexpected seq warnings: {:?}", evs_seq);
    assert_eq!(sum_par.warnings, 0, "unexpected par warnings: {:?}", evs_par);
    assert_eq!(sum_seq.files_searched, sum_par.files_searched);
    assert_eq!(sum_seq.total_matches, sum_par.total_matches);
    assert_eq!(sorted_match_signatures(&evs_seq), sorted_match_signatures(&evs_par));

    // Must find loose CSV, .tar members (no symlink), .zip DBs (no ../escape.csv), .mzpeak manifest + parquet, NO .jar
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &loose_csv && archive_path.is_empty()
    )));
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &tar_path && archive_path == &vec!["nested/two_rg.parquet".to_owned()]
    )));
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &tar_path && archive_path == &vec!["nested/users.csv".to_owned()]
    )));
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &tar_path && archive_path == &vec!["work/book.xlsx".to_owned()]
    )));
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &zip_path && archive_path == &vec!["db/magic.db".to_owned()]
    )));
    #[cfg(feature = "duckdb")]
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &zip_path && archive_path == &vec!["db/analytics.duckdb".to_owned()]
    )));
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, kind: MatchKind::Metadata { key, .. }, .. }
            if path == &mzpeak_path
                && archive_path == &vec!["mzpeak_index.json".to_owned()]
                && key == "facility"
    )));
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &mzpeak_path && archive_path == &vec!["spectra/peaks.parquet".to_owned()]
    )));
    assert!(!evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Begin { path, archive_path, .. }
            if path == &jar_path || archive_path.iter().any(|seg| seg.contains("escape") || seg.contains("symlink"))
    )));

    // Verify CLI human output uses `!/` in both --heading and --no-heading
    let no_heading = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--no-heading", "berlin", "--"])
        .arg(&tar_path)
        .output()
        .expect("run --no-heading");
    assert!(no_heading.status.success());
    let no_heading_out = String::from_utf8_lossy(&no_heading.stdout);
    assert!(no_heading_out.contains("bundle.tar!/nested/users.csv:"));

    let heading = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--heading", "berlin", "--"])
        .arg(&tar_path)
        .output()
        .expect("run --heading");
    assert!(heading.status.success());
    let heading_out = String::from_utf8_lossy(&heading.stdout);
    assert!(heading_out.contains("bundle.tar!/nested/users.csv"));
}

#[test]
fn archive_compressed_zip_tar_gz_tar_zst_and_single_file_zst() {
    let dir = tempdir().unwrap();

    // 1. Single-file .zst streams (enabled by default!)
    let csv_zst_path = dir.path().join("events.csv.zst");
    let jsonl_zst_path = dir.path().join("logs.jsonl.zst");
    {
        let mut enc = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        std::io::Write::write_all(&mut enc, b"city\nberlin-zst\n").unwrap();
        fs::write(&csv_zst_path, enc.finish().unwrap()).unwrap();

        let mut enc2 = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        std::io::Write::write_all(&mut enc2, b"{\"msg\":\"berlin-jsonl-zst\"}\n").unwrap();
        fs::write(&jsonl_zst_path, enc2.finish().unwrap()).unwrap();
    }

    // 2. Compressed ZIP with Deflate + Zstd entries
    let compressed_zip = dir.path().join("compressed.zip");
    let deflate_opt = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    let zstd_opt = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Zstd);
    fs::write(
        &compressed_zip,
        build_zip_with_options(&[
            ("a/deflated.csv", b"city\nberlin-deflate\n", deflate_opt),
            ("b/zstd.csv", b"city\nberlin-zipzstd\n", zstd_opt),
            ("c/two_rg.parquet", &build_two_rg_parquet_bytes(), zstd_opt),
        ]),
    )
    .unwrap();

    // 3. .tar.gz / .tgz / .tar.zst (with inner .csv.gz)
    let mut inner_gz = Vec::new();
    {
        let mut gz = flate2::write::GzEncoder::new(&mut inner_gz, flate2::Compression::default());
        std::io::Write::write_all(&mut gz, b"city\nberlin-inner-gz\n").unwrap();
        gz.finish().unwrap();
    }

    let tar_gz_path = dir.path().join("logs.tgz");
    let tar_zst_path = dir.path().join("dump.tar.zst");
    {
        let mut builder = tar::Builder::new(Vec::new());
        add_tar_bytes(&mut builder, "inner/compressed.csv.gz", &inner_gz);
        add_tar_bytes(&mut builder, "inner/raw.csv", b"city\nberlin-targz\n");
        let raw_tar = builder.into_inner().unwrap();

        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        std::io::Write::write_all(&mut gz, &raw_tar).unwrap();
        fs::write(&tar_gz_path, gz.finish().unwrap()).unwrap();

        let mut zst = zstd::stream::write::Encoder::new(Vec::new(), 1).unwrap();
        std::io::Write::write_all(&mut zst, &raw_tar).unwrap();
        fs::write(&tar_zst_path, zst.finish().unwrap()).unwrap();
    }

    // Default directory scan: scans .csv.zst + .jsonl.zst, skips compressed archives, warns CompressedArchiveSkipped on compressed.zip
    let default_cfg = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    let default_evs = collect_events(&default_cfg);
    assert!(default_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Begin { path, format: Format::Csv, .. } if path == &csv_zst_path
    )));
    assert!(default_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Begin { path, format: Format::Jsonl, .. } if path == &jsonl_zst_path
    )));
    assert!(default_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Warning {
            path,
            code: Some(WarningCode::CompressedArchiveSkipped),
            ..
        } if path == &compressed_zip
    )));
    assert!(!default_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Begin { path, .. } if path == &tar_gz_path || path == &tar_zst_path || path == &compressed_zip
    )));

    // `-z` (`search_zip: true`): scans everything, with exact -j 1 vs -j 4 parity
    let mut z_seq = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    z_seq.walk.search_zip = true;
    z_seq.threads = 1;
    let evs_z_seq = collect_events(&z_seq);

    let mut z_par = z_seq.clone();
    z_par.threads = 4;
    let mut evs_z_par = Vec::new();
    let sum_z_par = search_paths(&z_par, &mut |ev| evs_z_par.push(ev)).unwrap();

    assert_eq!(sum_z_par.warnings, 0);
    assert_eq!(sorted_match_signatures(&evs_z_seq), sorted_match_signatures(&evs_z_par));
    assert_eq!(sum_z_par.total_matches, 9); // 2 single .zst + 3 zip + 2 tgz + 2 tar.zst

    // Explicit compressed archive path auto-enables -z even without search_zip=true
    let explicit_cfg = SearchConfig::new("berlin", vec![tar_gz_path.clone()]);
    let explicit_evs = collect_events(&explicit_cfg);
    assert_eq!(
        explicit_evs
            .iter()
            .filter(|ev| matches!(ev, SearchEvent::Match { .. }))
            .count(),
        2
    );

    // `--no-archives` skips even uncompressed archives and compressed explicit archives, leaving single-file .zst active
    let mut no_arch_cfg = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    no_arch_cfg.walk.search_zip = true;
    no_arch_cfg.walk.no_archives = true;
    let no_arch_evs = collect_events(&no_arch_cfg);
    assert_eq!(
        no_arch_evs
            .iter()
            .filter(|ev| matches!(ev, SearchEvent::Match { .. }))
            .count(),
        2
    );
}

#[test]
fn archive_encrypted_zip_and_nested_encrypted_xlsx() {
    let dir = tempdir().unwrap();
    let zip_path = dir.path().join("vault.zip");

    let enc_xlsx = msoffice_crypto::encrypt_ooxml(&build_minimal_xlsx_bytes(), "xlsx_pw").unwrap();
    let aes_opts = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated)
        .with_aes_encryption(zip::AesMode::Aes256, "zip_pw");
    fs::write(
        &zip_path,
        build_zip_with_options(&[
            ("one.csv", b"email\nfirst@berlin.de\n", aes_opts),
            ("two.csv", b"email\nsecond@berlin.de\n", aes_opts),
            ("three.xlsx", &enc_xlsx, aes_opts),
        ]),
    )
    .unwrap();

    // 1. Without passwords (with -z or explicit file path): emits WarningCode::Encrypted for all 3 entries
    let mut no_pw_cfg = SearchConfig::new("berlin", vec![zip_path.clone()]);
    no_pw_cfg.threads = 4;
    let mut no_pw_evs = Vec::new();
    let no_pw_sum = search_paths(&no_pw_cfg, &mut |ev| no_pw_evs.push(ev)).unwrap();
    assert_eq!(no_pw_sum.total_matches, 0);
    assert_eq!(no_pw_sum.warnings, 3);
    assert!(no_pw_evs.iter().all(|ev| matches!(
        ev,
        SearchEvent::Warning {
            code: Some(WarningCode::Encrypted),
            ..
        } | SearchEvent::Begin { .. }
    )));

    // 2. Supplying separate rules for ZIP and inner XLSX decrypts all 3 across -j 1 and -j 4
    for threads in [1usize, 4] {
        let mut cfg = SearchConfig::new("berlin", vec![zip_path.clone()]);
        cfg.threads = threads;
        cfg.passwords = PasswordConfig {
            rules: vec![
                "*vault.zip:zip_pw".to_owned(),
                "*three.xlsx:xlsx_pw".to_owned(),
            ],
            ..Default::default()
        };
        let mut evs = Vec::new();
        let sum = search_paths(&cfg, &mut |ev| evs.push(ev)).unwrap();
        assert_eq!(sum.warnings, 0, "threads={threads}");
        assert_eq!(sum.total_matches, 3, "threads={threads}");
        assert_eq!(sum.files_searched, 3, "threads={threads}");
    }
}

#[test]
fn archive_guardrails_size_depth_filters_and_no_text() {
    let dir = tempdir().unwrap();

    // 1. Member size limit: compressed big.csv (> 200 bytes) fails MemberTooLarge when max_archive_member_size=100,
    //    while zero-copy Stored Parquet (> 200 bytes) remains exempt.
    let size_zip = dir.path().join("size_guard.zip");
    let big_csv = format!("email\n{}\n", "berlin-padding-".repeat(25));
    let two_rg_pq = build_two_rg_parquet_bytes();
    assert!(two_rg_pq.len() > 200);
    let stored_opt = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Stored);
    let deflate_opt = zip::write::SimpleFileOptions::default()
        .compression_method(zip::CompressionMethod::Deflated);
    fs::write(
        &size_zip,
        build_zip_with_options(&[
            ("big.csv", big_csv.as_bytes(), deflate_opt),
            ("zero_copy.parquet", &two_rg_pq, stored_opt),
        ]),
    )
    .unwrap();

    let mut size_cfg = SearchConfig::new("berlin", vec![size_zip.clone()]);
    size_cfg.walk.search_zip = true;
    size_cfg.max_archive_member_size = Some(100);
    let size_evs = collect_events(&size_cfg);
    assert!(size_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Warning {
            archive_path,
            code: Some(WarningCode::MemberTooLarge),
            ..
        } if archive_path == &vec!["big.csv".to_owned()]
    )));
    assert!(size_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            archive_path,
            ..
        } if archive_path == &vec!["zero_copy.parquet".to_owned()]
    )));

    // 2. Depth cap: outer.tar -> inner.zip -> deep.csv + outer.tar -> inner.csv.gz
    let outer_tar = dir.path().join("outer.tar");
    let inner_zip = build_stored_zip(&[("deep.csv", b"city\nberlin-deep\n")]);
    let mut inner_gz = Vec::new();
    {
        let mut gz = flate2::write::GzEncoder::new(&mut inner_gz, flate2::Compression::default());
        std::io::Write::write_all(&mut gz, b"city\nberlin-gz\n").unwrap();
        gz.finish().unwrap();
    }
    {
        let mut builder = tar::Builder::new(Vec::new());
        add_tar_bytes(&mut builder, "inner.zip", &inner_zip);
        add_tar_bytes(&mut builder, "inner.csv.gz", &inner_gz);
        add_tar_bytes(&mut builder, "top.parquet", &two_rg_pq);
        fs::write(&outer_tar, builder.into_inner().unwrap()).unwrap();
    }

    // Default depth (1): scans inner.zip!/deep.csv, inner.csv.gz, and top.parquet
    let depth_default_cfg = SearchConfig::new("berlin", vec![outer_tar.clone()]);
    let depth_default_evs = collect_events(&depth_default_cfg);
    assert_eq!(
        depth_default_evs
            .iter()
            .filter(|ev| matches!(ev, SearchEvent::Match { .. }))
            .count(),
        3
    );

    // Depth 0: emits WarningCode::ArchiveDepthExceeded for inner.zip, but inner.csv.gz still scans!
    let mut depth0_cfg = SearchConfig::new("berlin", vec![outer_tar.clone()]);
    depth0_cfg.max_archive_depth = Some(0);
    let depth0_evs = collect_events(&depth0_cfg);
    assert!(depth0_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Warning {
            archive_path,
            code: Some(WarningCode::ArchiveDepthExceeded),
            ..
        } if archive_path == &vec!["inner.zip".to_owned()]
    )));
    assert!(depth0_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { archive_path, .. } if archive_path == &vec!["inner.csv.gz".to_owned()]
    )));

    // 3. `--no-text` skips archived CSV/CSV.GZ while keeping archived Parquet
    let mut no_text_cfg = SearchConfig::new("berlin", vec![outer_tar.clone()]);
    no_text_cfg.walk.no_text = true;
    let no_text_evs = collect_events(&no_text_cfg);
    assert_eq!(
        no_text_evs
            .iter()
            .filter(|ev| matches!(ev, SearchEvent::Match { .. }))
            .count(),
        1
    );
    assert!(no_text_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { archive_path, .. } if archive_path == &vec!["top.parquet".to_owned()]
    )));

    // 4. `-t parquet` filters inside archives; `-m 1` applies per member
    let multi_hit_tar = dir.path().join("max_count.tar");
    {
        let mut builder = tar::Builder::new(Vec::new());
        add_tar_bytes(
            &mut builder,
            "a.csv",
            b"email\nhit1@berlin.de\nhit2@berlin.de\n",
        );
        add_tar_bytes(
            &mut builder,
            "b.csv",
            b"email\nhit3@berlin.de\nhit4@berlin.de\n",
        );
        fs::write(&multi_hit_tar, builder.into_inner().unwrap()).unwrap();
    }
    let mut m1_cfg = SearchConfig::new("berlin", vec![multi_hit_tar]);
    m1_cfg.max_count = Some(1);
    let m1_evs = collect_events(&m1_cfg);
    assert_eq!(
        m1_evs
            .iter()
            .filter(|ev| matches!(ev, SearchEvent::Match { .. }))
            .count(),
        2
    );

    let mut tp_cfg = SearchConfig::new("berlin", vec![outer_tar]);
    tp_cfg.walk.include_types = vec![Format::Parquet];
    let tp_evs = collect_events(&tp_cfg);
    assert_eq!(
        tp_evs
            .iter()
            .filter(|ev| matches!(ev, SearchEvent::Match { .. }))
            .count(),
        1
    );
}

#[test]
fn tacozip_container_searches_parquet_and_collection_metadata() {
    let dir = tempdir().unwrap();
    let two_rg_pq = build_two_rg_parquet_bytes();
    let taco_path = dir.path().join("sentinel.tacozip");
    let collection_json =
        br#"{"id":"sentinel-2-berlin","title":"Berlin EO Stack","providers":[{"name":"ESA"}]}"#;

    fs::write(
        &taco_path,
        build_stored_zip(&[
            ("COLLECTION.json", collection_json),
            ("METADATA/samples.parquet", &two_rg_pq),
        ]),
    )
    .unwrap();

    // Default search (no -z, no -t json) searches Parquet schema/values and COLLECTION.json metadata
    let default_cfg = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    let default_evs = collect_events(&default_cfg);
    assert!(
        default_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                path,
                archive_path,
                kind: MatchKind::Value { column, value, .. },
                ..
            } if path == &taco_path
                && archive_path == &vec!["METADATA/samples.parquet".to_owned()]
                && column == "email"
                && value.contains("berlin")
        )),
        "expected value match inside METADATA/samples.parquet: {default_evs:?}"
    );
    assert!(
        default_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                path,
                archive_path,
                kind: MatchKind::Metadata { key, value, .. },
                ..
            } if path == &taco_path
                && archive_path == &vec!["COLLECTION.json".to_owned()]
                && key == "id"
                && value == "sentinel-2-berlin"
        )),
        "expected metadata match inside COLLECTION.json: {default_evs:?}"
    );

    // Metadata-only search still finds flattened COLLECTION.json keys/values
    let mut meta_cfg = SearchConfig::new("ESA", vec![taco_path.clone()]);
    meta_cfg.scope = SearchScope::metadata_only();
    let meta_evs = collect_events(&meta_cfg);
    assert!(
        meta_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                path,
                archive_path,
                kind: MatchKind::Metadata { key, value, .. },
                ..
            } if path == &taco_path
                && archive_path == &vec!["COLLECTION.json".to_owned()]
                && key == "providers[].name"
                && value == "ESA"
        )),
        "expected flattened array metadata match inside COLLECTION.json: {meta_evs:?}"
    );
}

fn build_tar_bytes(entries: &[(&str, &[u8])]) -> Vec<u8> {
    let mut builder = tar::Builder::new(Vec::new());
    for (name, data) in entries {
        let mut header = tar::Header::new_gnu();
        header.set_size(data.len() as u64);
        header.set_mode(0o644);
        header.set_cksum();
        builder
            .append_data(&mut header, *name, std::io::Cursor::new(*data))
            .unwrap();
    }
    builder.into_inner().unwrap()
}

fn build_bz2_bytes(raw: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut enc = bzip2::write::BzEncoder::new(Vec::new(), bzip2::Compression::fast());
    enc.write_all(raw).unwrap();
    enc.finish().unwrap()
}

fn build_xz_bytes(raw: &[u8]) -> Vec<u8> {
    use std::io::Write;
    let mut enc =
        lzma_rust2::XzWriter::new(Vec::new(), lzma_rust2::XzOptions::with_preset(1)).unwrap();
    enc.write_all(raw).unwrap();
    enc.finish().unwrap()
}

fn build_sevenz_bytes(
    entries: &[(&str, &[u8])],
    methods: Vec<sevenz_rust2::EncoderConfiguration>,
    encrypt_header: bool,
) -> Vec<u8> {
    let mut cursor = std::io::Cursor::new(Vec::new());
    let mut writer = sevenz_rust2::ArchiveWriter::new(&mut cursor).unwrap();
    writer.set_content_methods(methods);
    writer.set_encrypt_header(encrypt_header);
    for (name, data) in entries {
        let mut entry = sevenz_rust2::ArchiveEntry::new_file(name);
        entry.size = data.len() as u64;
        entry.has_stream = !data.is_empty();
        writer
            .push_archive_entry(entry, Some(std::io::Cursor::new(*data)))
            .unwrap();
    }
    writer.finish().unwrap();
    cursor.into_inner()
}

#[test]
fn archive_tar_bz2_and_tar_xz_with_z_and_explicit() {
    let dir = tempdir().unwrap();
    let two_rg_pq = build_two_rg_parquet_bytes();
    let sqlite_bytes = build_sqlite_bytes();
    let tar_bytes = build_tar_bytes(&[
        ("data/users.csv", b"id,email\n1,alice@berlin.de\n"),
        ("data/events.jsonl", b"{\"city\":\"berlin\"}\n"),
        ("data/two_rg.parquet", &two_rg_pq),
        ("data/store.sqlite", &sqlite_bytes),
    ]);

    let bz2_bytes = build_bz2_bytes(&tar_bytes);
    let xz_bytes = build_xz_bytes(&tar_bytes);

    let p_tar_bz2 = dir.path().join("a.tar.bz2");
    let p_tbz2 = dir.path().join("b.tbz2");
    let p_tar_xz = dir.path().join("c.tar.xz");
    let p_txz = dir.path().join("d.txz");
    fs::write(&p_tar_bz2, &bz2_bytes).unwrap();
    fs::write(&p_tbz2, &bz2_bytes).unwrap();
    fs::write(&p_tar_xz, &xz_bytes).unwrap();
    fs::write(&p_txz, &xz_bytes).unwrap();

    // 1. Default directory walk skips compressed archives without -z
    let default_cfg = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    let default_evs = collect_events(&default_cfg);
    assert!(
        !default_evs
            .iter()
            .any(|ev| matches!(ev, SearchEvent::Match { .. })),
        "compressed archives must be skipped without -z: {default_evs:?}"
    );

    // 2. With -z, -j 1 and -j 4 match identically across all 4 extensions
    let mut cfg_seq = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    cfg_seq.walk.search_zip = true;
    cfg_seq.threads = 1;
    let evs_seq = collect_events(&cfg_seq);

    let mut cfg_par = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    cfg_par.walk.search_zip = true;
    cfg_par.threads = 4;
    let evs_par = collect_events(&cfg_par);

    assert_eq!(sorted_match_signatures(&evs_seq), sorted_match_signatures(&evs_par));
    for archive in [&p_tar_bz2, &p_tbz2, &p_tar_xz, &p_txz] {
        for member in [
            "data/users.csv",
            "data/events.jsonl",
            "data/two_rg.parquet",
            "data/store.sqlite",
        ] {
            assert!(
                evs_par.iter().any(|ev| matches!(
                    ev,
                    SearchEvent::Match { path, archive_path, .. }
                        if path == archive && archive_path == &vec![member.to_owned()]
                )),
                "missing match in {}!/{}: {:?}",
                archive.display(),
                member,
                evs_par
            );
        }
    }

    // 3. Explicit single-file path searches without -z
    for archive in [&p_tar_bz2, &p_tar_xz] {
        let explicit_cfg = SearchConfig::new("berlin", vec![archive.clone()]);
        let explicit_evs = collect_events(&explicit_cfg);
        assert!(explicit_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { path, archive_path, .. }
                if path == archive && archive_path == &vec!["data/users.csv".to_owned()]
        )));
    }

    // 4. --no-text skips CSV/JSONL while keeping Parquet/SQLite
    let mut no_text_cfg = SearchConfig::new("berlin", vec![p_tar_xz.clone()]);
    no_text_cfg.walk.no_text = true;
    let no_text_evs = collect_events(&no_text_cfg);
    assert!(!no_text_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { archive_path, .. }
            if archive_path.iter().any(|p| p.ends_with(".csv") || p.ends_with(".jsonl"))
    )));
    assert!(no_text_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { archive_path, .. }
            if archive_path == &vec!["data/two_rg.parquet".to_owned()]
    )));
    assert!(no_text_evs.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { archive_path, .. }
            if archive_path == &vec!["data/store.sqlite".to_owned()]
    )));

    // 5. --no-archives skips even explicit compressed archive arguments
    let mut no_arch_cfg = SearchConfig::new("berlin", vec![p_tar_bz2.clone()]);
    no_arch_cfg.walk.no_archives = true;
    let no_arch_evs = collect_events(&no_arch_cfg);
    assert!(no_arch_evs.is_empty(), "expected no events with --no-archives: {no_arch_evs:?}");
}

#[test]
fn archive_sevenz_codecs_guardrails_and_nested() {
    let dir = tempdir().unwrap();
    let two_rg_pq = build_two_rg_parquet_bytes();
    let inner_tar = build_tar_bytes(&[("inner/notes.csv", b"id,email\n9,nested@berlin.de\n")]);
    let inner_txz = build_xz_bytes(&inner_tar);

    // 1. LZMA2 .7z with CSV, Parquet, traversal ../escape.csv, and nested .tar
    let lzma2_7z = dir.path().join("lzma2.7z");
    fs::write(
        &lzma2_7z,
        build_sevenz_bytes(
            &[
                ("docs/users.csv", b"id,email\n1,lzma2@berlin.de\n"),
                ("docs/data.parquet", &two_rg_pq),
                ("../escape.csv", b"id,email\n2,escape@berlin.de\n"),
                ("nested/bundle.tar", &inner_tar),
            ],
            vec![sevenz_rust2::EncoderConfiguration::new(
                sevenz_rust2::EncoderMethod::LZMA2,
            )],
            false,
        ),
    )
    .unwrap();

    // 2. BZip2 .7z with CSV
    let bzip2_7z = dir.path().join("bzip2.7z");
    fs::write(
        &bzip2_7z,
        build_sevenz_bytes(
            &[("bz/users.csv", b"id,email\n3,bz2@berlin.de\n")],
            vec![sevenz_rust2::EncoderConfiguration::new(
                sevenz_rust2::EncoderMethod::BZIP2,
            )],
            false,
        ),
    )
    .unwrap();

    // 3. Nested .7z and .tar.xz inside a Stored .zip
    let outer_zip = dir.path().join("outer.zip");
    let bzip2_bytes = fs::read(&bzip2_7z).unwrap();
    fs::write(
        &outer_zip,
        build_stored_zip(&[
            ("arc/sub.7z", &bzip2_bytes),
            ("arc/sub.tar.xz", &inner_txz),
        ]),
    )
    .unwrap();

    // Default walk skips .7z and nested compressed archives inside .zip
    let default_evs = collect_events(&SearchConfig::new("berlin", vec![dir.path().to_path_buf()]));
    assert!(
        !default_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { path, .. } if path == &lzma2_7z || path == &bzip2_7z
        )),
        "7z archives must be skipped without -z"
    );

    // With -z, -j 1 vs -j 4 parity across LZMA2 .7z, BZip2 .7z, and nested archives inside .zip
    let mut cfg_seq = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    cfg_seq.walk.search_zip = true;
    cfg_seq.threads = 1;
    let evs_seq = collect_events(&cfg_seq);

    let mut cfg_par = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    cfg_par.walk.search_zip = true;
    cfg_par.threads = 4;
    let evs_par = collect_events(&cfg_par);

    assert_eq!(sorted_match_signatures(&evs_seq), sorted_match_signatures(&evs_par));
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &lzma2_7z && archive_path == &vec!["docs/users.csv".to_owned()]
    )));
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &lzma2_7z && archive_path == &vec!["docs/data.parquet".to_owned()]
    )));
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &lzma2_7z
                && archive_path == &vec!["nested/bundle.tar".to_owned(), "inner/notes.csv".to_owned()]
    )));
    assert!(!evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { archive_path, .. }
            if archive_path.iter().any(|p| p.contains("escape"))
    )));
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &bzip2_7z && archive_path == &vec!["bz/users.csv".to_owned()]
    )));
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &outer_zip
                && archive_path == &vec!["arc/sub.7z".to_owned(), "bz/users.csv".to_owned()]
    )));
    assert!(evs_par.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match { path, archive_path, .. }
            if path == &outer_zip
                && archive_path == &vec!["arc/sub.tar.xz".to_owned(), "inner/notes.csv".to_owned()]
    )));

    // Guardrail: --max-archive-member-size emits MemberTooLarge
    let mut size_cfg = SearchConfig::new("berlin", vec![lzma2_7z.clone()]);
    size_cfg.max_archive_member_size = Some(16);
    let size_evs = collect_events(&size_cfg);
    assert!(
        size_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning { code: Some(WarningCode::MemberTooLarge), .. }
        )),
        "expected MemberTooLarge warning: {size_evs:?}"
    );

    // Guardrail: --max-archive-depth 0 emits ArchiveDepthExceeded
    let mut depth_cfg = SearchConfig::new("berlin", vec![lzma2_7z.clone()]);
    depth_cfg.max_archive_depth = Some(0);
    let depth_evs = collect_events(&depth_cfg);
    assert!(
        depth_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning { code: Some(WarningCode::ArchiveDepthExceeded), archive_path, .. }
                if archive_path == &vec!["nested/bundle.tar".to_owned()]
        )),
        "expected ArchiveDepthExceeded warning: {depth_evs:?}"
    );
}

#[test]
fn archive_sevenz_encrypted_passwords() {
    let dir = tempdir().unwrap();
    let enc_header_7z = dir.path().join("enc_header.7z");
    let enc_content_7z = dir.path().join("enc_content.7z");
    let enc_default_7z = dir.path().join("enc_default.7z");

    let mk_methods = |pw: &str| {
        vec![
            sevenz_rust2::EncoderConfiguration::new(sevenz_rust2::EncoderMethod::LZMA2),
            sevenz_rust2::encoder_options::AesEncoderOptions::new(sevenz_rust2::Password::new(pw)).into(),
        ]
    };

    fs::write(
        &enc_header_7z,
        build_sevenz_bytes(
            &[("secret/payroll.csv", b"name,note\nAlice,berlin-bonus\n")],
            mk_methods("s3cr3t!"),
            true,
        ),
    )
    .unwrap();
    fs::write(
        &enc_content_7z,
        build_sevenz_bytes(
            &[("secret/notes.csv", b"name,note\nBob,berlin-plan\n")],
            mk_methods("filepw99"),
            false,
        ),
    )
    .unwrap();
    fs::write(
        &enc_default_7z,
        build_sevenz_bytes(
            &[("secret/def.csv", b"name,note\nCara,berlin-def\n")],
            mk_methods("password"),
            true,
        ),
    )
    .unwrap();

    // 1. No password -> WarningCode::Encrypted for both encrypted-header and encrypted-content
    for p in [&enc_header_7z, &enc_content_7z] {
        let evs = collect_events(&SearchConfig::new("berlin", vec![p.clone()]));
        assert!(
            evs.iter().any(|ev| matches!(
                ev,
                SearchEvent::Warning { path, code: Some(WarningCode::Encrypted), .. } if path == p
            )),
            "expected Encrypted warning for {}: {evs:?}",
            p.display()
        );
    }

    // 2. Wrong password -> WarningCode::Encrypted
    for p in [&enc_header_7z, &enc_content_7z] {
        let mut wrong_cfg = SearchConfig::new("berlin", vec![p.clone()]);
        wrong_cfg.passwords.rules = vec!["wrong-pw".to_owned()];
        let evs = collect_events(&wrong_cfg);
        assert!(
            evs.iter().any(|ev| matches!(
                ev,
                SearchEvent::Warning { path, code: Some(WarningCode::Encrypted), .. } if path == p
            )),
            "expected Encrypted warning on wrong pw for {}: {evs:?}",
            p.display()
        );
    }

    // 3. Valid --password (preceded by wrong candidate to verify fallback probing with zero spurious warnings)
    let mut pw_cfg = SearchConfig::new("berlin", vec![enc_header_7z.clone()]);
    pw_cfg.passwords.rules = vec!["nope".to_owned(), "s3cr3t!".to_owned()];
    let pw_evs = collect_events(&pw_cfg);
    assert!(
        pw_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { path, archive_path, .. }
                if path == &enc_header_7z && archive_path == &vec!["secret/payroll.csv".to_owned()]
        )),
        "expected match in encrypted-header 7z: {pw_evs:?}"
    );
    assert!(
        !pw_evs.iter().any(|ev| matches!(ev, SearchEvent::Warning { .. })),
        "unexpected warning on valid encrypted-header 7z probe: {pw_evs:?}"
    );

    // 4. Encrypted content via --password-file (preceded by wrong candidate)
    let pw_file = dir.path().join("passwords.txt");
    fs::write(&pw_file, "wrong-first\n*enc_content.7z:filepw99\n").unwrap();
    let mut file_cfg = SearchConfig::new("berlin", vec![enc_content_7z.clone()]);
    file_cfg.passwords.files = vec![pw_file];
    let file_evs = collect_events(&file_cfg);
    assert!(
        file_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { path, archive_path, .. }
                if path == &enc_content_7z && archive_path == &vec!["secret/notes.csv".to_owned()]
        )),
        "expected match in encrypted-content 7z: {file_evs:?}"
    );
    assert!(
        !file_evs.iter().any(|ev| matches!(ev, SearchEvent::Warning { .. })),
        "unexpected warning on valid encrypted-content 7z probe: {file_evs:?}"
    );

    // 5. --try-default-passwords unlocks default-password .7z
    let mut def_cfg = SearchConfig::new("berlin", vec![enc_default_7z.clone()]);
    def_cfg.passwords.try_default_passwords = true;
    let def_evs = collect_events(&def_cfg);
    assert!(
        def_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { path, archive_path, .. }
                if path == &enc_default_7z && archive_path == &vec!["secret/def.csv".to_owned()]
        )),
        "expected match in default-password 7z: {def_evs:?}"
    );
}

