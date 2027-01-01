#![allow(unused_imports)]

mod common;
use common::*;

#[test]
fn parquet_schema_and_text_columns_skip_numbers() {
    let dir = tempdir().unwrap();
    let pq_path = dir.path().join("sample.parquet");
    let batch = build_fixture_batch();
    write_parquet(&pq_path, &batch);

    // Search for "101": appears in `notes` ("Loves 101 dalmatians") and in Int64 `id` (which must be skipped).
    let cfg = SearchConfig::new("101", vec![pq_path.clone()]);
    let events = collect_events(&cfg);
    let matches: Vec<_> = events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match { kind, .. } => Some(kind),
            _ => None,
        })
        .collect();

    assert_eq!(matches.len(), 1);
    assert!(matches!(
        matches[0],
        MatchKind::Value { row: 0, column, value, .. }
        if column == "notes" && value == "Loves 101 dalmatians"
    ));

    // Search for "email": matches schema column `email` AND row 2 value `bob+email@berlin.de`.
    let cfg = SearchConfig::new("email", vec![pq_path]);
    let events = collect_events(&cfg);
    let mut saw_schema = false;
    let mut saw_value = false;
    for ev in &events {
        if let SearchEvent::Match { kind, .. } = ev {
            match kind {
                MatchKind::Schema { column, .. } if column == "email" => saw_schema = true,
                MatchKind::Value { row: 2, column, .. } if column == "email" => saw_value = true,
                _ => {}
            }
        }
    }
    assert!(saw_schema, "expected schema match for email");
    assert!(saw_value, "expected value match for email");
}

#[test]
fn regex_modes_scopes_columns_dictionary_and_max_count() {
    let dir = tempdir().unwrap();
    let pq_path = dir.path().join("sample.parquet");
    write_parquet(&pq_path, &build_fixture_batch());

    // Alternation + anchored regex across Utf8View & Dictionary<Int32, Utf8>
    let mut cfg = SearchConfig::new("^(France|germany-west)$", vec![pq_path.clone()]);
    cfg.scope = SearchScope::values_only();
    let events = collect_events(&cfg);
    let value_hits: Vec<(u64, String, String)> = events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind:
                    MatchKind::Value {
                        row, column, value, ..
                    },
                ..
            } => Some((*row, column.clone(), value.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(
        value_hits,
        vec![
            (1, "tag_view".to_owned(), "germany-west".to_owned()),
            (0, "country_dict".to_owned(), "France".to_owned()),
            (2, "country_dict".to_owned(), "France".to_owned()),
        ]
    );

    // Smart-case (lowercase pattern -> case-insensitive)
    let mut cfg = SearchConfig::new("germany", vec![pq_path.clone()]);
    cfg.matcher = MatcherOptions {
        smart_case: true,
        ..Default::default()
    };
    cfg.scope = SearchScope::values_only();
    let summary = search_paths(&cfg, &mut |_| {}).unwrap();
    assert_eq!(summary.total_matches, 2); // germany-west (tag_view) + Germany (country_dict)

    // Fixed-strings treats `+` literally
    let mut cfg = SearchConfig::new("bob+email", vec![pq_path.clone()]);
    cfg.matcher = MatcherOptions {
        fixed_strings: true,
        ..Default::default()
    };
    let summary = search_paths(&cfg, &mut |_| {}).unwrap();
    assert_eq!(summary.total_matches, 1);

    // Schema-only skips values
    let mut cfg = SearchConfig::new("email", vec![pq_path.clone()]);
    cfg.scope = SearchScope::schema_only();
    let events = collect_events(&cfg);
    assert!(events.iter().all(|ev| !matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Value { .. },
            ..
        }
    )));
    assert!(events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Match {
            kind: MatchKind::Schema { column, .. },
            ..
        } if column == "email"
    )));

    // Column filter + max_count
    let mut cfg = SearchConfig::new("France", vec![pq_path]);
    cfg.columns = vec!["country_dict".to_owned()];
    cfg.max_count = Some(1);
    let summary = search_paths(&cfg, &mut |_| {}).unwrap();
    assert_eq!(summary.total_matches, 1);
}

#[test]
fn arrow_ipc_file_and_stream_formats() {
    let dir = tempdir().unwrap();
    let batch = build_fixture_batch();

    let ipc_file = dir.path().join("data.arrow");
    let ipc_stream = dir.path().join("stream.arrows");
    write_arrow_file(&ipc_file, &batch);
    write_arrow_stream(&ipc_stream, &batch);

    let cfg = SearchConfig::new("berlin", vec![ipc_file, ipc_stream]);
    let events = collect_events(&cfg);

    let begins: Vec<Format> = events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Begin { format, .. } => Some(*format),
            _ => None,
        })
        .collect();
    assert_eq!(begins, vec![Format::ArrowIpc, Format::ArrowIpc]);

    let matches: Vec<_> = events
        .iter()
        .filter(|ev| matches!(ev, SearchEvent::Match { .. }))
        .collect();
    assert_eq!(matches.len(), 2);
}

#[test]
fn ndjson_output_emits_valid_events() {
    let dir = tempdir().unwrap();
    let pq_path = dir.path().join("json_test.parquet");
    write_parquet(&pq_path, &build_fixture_batch());

    let cfg = SearchConfig::new("paris", vec![pq_path]);
    let mut out = Vec::new();
    let mut err = Vec::new();
    {
        let mut printer = Printer::new(OutputFormat::Json, &mut out, &mut err);
        search_paths(&cfg, &mut |ev| {
            printer.write_event(&ev).unwrap();
        })
        .unwrap();
    }
    assert!(err.is_empty());

    let text = String::from_utf8(out).unwrap();
    let lines: Vec<Value> = text
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json line"))
        .collect();

    assert_eq!(lines[0]["type"], "begin");
    assert_eq!(lines[0]["format"], "parquet");
    assert_eq!(lines[1]["type"], "match");
    assert_eq!(lines[1]["kind"], "value");
    assert_eq!(lines[1]["row"], 3);
    assert_eq!(lines[1]["column"], "email");
    assert_eq!(lines[2]["type"], "end");
    assert_eq!(lines[2]["stats"]["value_matches"], 1);
}

#[test]
fn gitignore_ignored_by_default_and_opt_in_respected() {
    let dir = tempdir().unwrap();
    // Initialize a .git marker so `ignore` treats `.gitignore` as active.
    fs::create_dir(dir.path().join(".git")).unwrap();
    fs::write(dir.path().join(".gitignore"), "ignored.parquet\n").unwrap();

    let batch = build_fixture_batch();
    write_parquet(&dir.path().join("visible.parquet"), &batch);
    write_parquet(&dir.path().join("ignored.parquet"), &batch);

    // Default: respect_gitignore = false -> finds BOTH files
    let cfg_default = SearchConfig::new("paris", vec![dir.path().to_path_buf()]);
    let summary_default = search_paths(&cfg_default, &mut |_| {}).unwrap();
    assert_eq!(summary_default.files_searched, 2);
    assert_eq!(summary_default.total_matches, 2);

    // Opt-in: respect_gitignore = true -> skips ignored.parquet
    let mut cfg_opt_in = SearchConfig::new("paris", vec![dir.path().to_path_buf()]);
    cfg_opt_in.walk.respect_gitignore = true;
    let summary_opt_in = search_paths(&cfg_opt_in, &mut |_| {}).unwrap();
    assert_eq!(summary_opt_in.files_searched, 1);
    assert_eq!(summary_opt_in.total_matches, 1);
}

#[test]
fn corrupt_file_emits_non_fatal_warning_and_continues() {
    let dir = tempdir().unwrap();
    fs::write(dir.path().join("a_corrupt.parquet"), b"not a parquet file").unwrap();
    write_parquet(&dir.path().join("b_valid.parquet"), &build_fixture_batch());

    let cfg = SearchConfig::new("paris", vec![dir.path().to_path_buf()]);
    let mut events = Vec::new();
    let summary = search_paths(&cfg, &mut |ev| events.push(ev)).unwrap();

    assert_eq!(summary.files_searched, 2);
    assert_eq!(summary.warnings, 1);
    assert_eq!(summary.total_matches, 1);
    assert!(events.iter().any(|ev| matches!(
        ev,
        SearchEvent::Warning {
            code: Some(WarningCode::Corrupt),
            ..
        }
    )));
}

#[test]
fn parquet_parallel_row_groups_preserve_row_offsets_and_order() {
    let dir = tempdir().unwrap();
    let pq_path = dir.path().join("multi_rg.parquet");
    write_multi_row_group_parquet(&pq_path, 4);

    let mut cfg_seq = SearchConfig::new("berlin", vec![pq_path.clone()]);
    cfg_seq.threads = 1;
    let seq_events = collect_events(&cfg_seq);

    let mut cfg_par = SearchConfig::new("berlin", vec![pq_path]);
    cfg_par.threads = 4;
    let par_events = collect_events(&cfg_par);

    assert_eq!(seq_events, par_events);

    let rows: Vec<u64> = par_events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind: MatchKind::Value { row, .. },
                ..
            } => Some(*row),
            _ => None,
        })
        .collect();
    assert_eq!(rows, vec![0, 2, 4, 6, 8, 10, 12, 14]);
}

#[test]
fn parquet_parallel_row_groups_respect_max_count() {
    let dir = tempdir().unwrap();
    let pq_path = dir.path().join("multi_rg.parquet");
    write_multi_row_group_parquet(&pq_path, 4);

    let mut cfg = SearchConfig::new("berlin", vec![pq_path]);
    cfg.threads = 4;
    cfg.max_count = Some(3);

    let events = collect_events(&cfg);
    let value_matches: Vec<_> = events
        .iter()
        .filter(|ev| {
            matches!(
                ev,
                SearchEvent::Match {
                    kind: MatchKind::Value { .. },
                    ..
                }
            )
        })
        .collect();
    assert_eq!(value_matches.len(), 3);
}

#[test]
fn parallel_multi_file_search_does_not_interleave_events() {
    let dir = tempdir().unwrap();
    let batch = build_fixture_batch();
    for i in 0..8 {
        write_parquet(&dir.path().join(format!("file_{i}.parquet")), &batch);
    }

    let mut cfg_seq = SearchConfig::new("berlin|paris", vec![dir.path().to_path_buf()]);
    cfg_seq.threads = 1;
    let mut seq_events = Vec::new();
    let seq_summary = search_paths(&cfg_seq, &mut |ev| seq_events.push(ev)).unwrap();

    let mut cfg_par = SearchConfig::new("berlin|paris", vec![dir.path().to_path_buf()]);
    cfg_par.threads = 4;
    let mut par_events = Vec::new();
    let par_summary = search_paths(&cfg_par, &mut |ev| par_events.push(ev)).unwrap();

    assert_eq!(seq_summary, par_summary);
    assert_eq!(par_summary.files_searched, 8);
    assert_eq!(par_summary.total_matches, 16);

    // Verify Begin -> Match* -> End contiguity per file (zero interleaving).
    let mut active_file: Option<PathBuf> = None;
    let mut seen_files: HashMap<PathBuf, usize> = HashMap::new();
    for ev in &par_events {
        match ev {
            SearchEvent::Begin { path, .. } => {
                assert!(active_file.is_none(), "nested Begin for {path:?}");
                active_file = Some(path.clone());
            }
            SearchEvent::Match { path, .. } => {
                assert_eq!(active_file.as_ref(), Some(path), "interleaved Match");
                *seen_files.entry(path.clone()).or_insert(0) += 1;
            }
            SearchEvent::End { path, .. } => {
                assert_eq!(active_file.as_ref(), Some(path), "interleaved End");
                active_file = None;
            }
            SearchEvent::Warning { path, .. } => {
                panic!("unexpected warning for {path:?}");
            }
        }
    }
    assert!(active_file.is_none());
    assert_eq!(seen_files.len(), 8);
}

#[test]
fn cancellation_stops_parallel_search_promptly() {
    let dir = tempdir().unwrap();
    for i in 0..12 {
        write_multi_row_group_parquet(&dir.path().join(format!("rg_{i:02}.parquet")), 4);
    }

    let mut cfg = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    cfg.threads = 4;

    let cancel = Arc::new(AtomicBool::new(false));
    let mut seen_matches = 0u64;
    let mut events = Vec::new();
    let summary = search_paths_cancellable(&cfg, cancel, &mut |ev| {
        let is_match = matches!(ev, SearchEvent::Match { .. });
        events.push(ev);
        if is_match {
            seen_matches += 1;
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    })
    .unwrap();

    assert_eq!(seen_matches, 1);
    assert!(summary.files_searched < 12);
    assert!(
        events
            .iter()
            .any(|ev| matches!(ev, SearchEvent::Match { .. }))
    );
}

#[test]
fn duplicate_input_paths_are_deduplicated() {
    let dir = tempdir().unwrap();
    let pq_path = dir.path().join("dup.parquet");
    write_parquet(&pq_path, &build_fixture_batch());

    for threads in [1, 4] {
        let mut cfg_files = SearchConfig::new("paris", vec![pq_path.clone(), pq_path.clone()]);
        cfg_files.threads = threads;
        let summary_files = search_paths(&cfg_files, &mut |_| {}).unwrap();
        assert_eq!(summary_files.files_searched, 1, "threads={threads}");
        assert_eq!(summary_files.total_matches, 1, "threads={threads}");

        let mut cfg_dirs = SearchConfig::new(
            "paris",
            vec![dir.path().to_path_buf(), dir.path().to_path_buf()],
        );
        cfg_dirs.threads = threads;
        let summary_dirs = search_paths(&cfg_dirs, &mut |_| {}).unwrap();
        assert_eq!(summary_dirs.files_searched, 1, "threads={threads}");
        assert_eq!(summary_dirs.total_matches, 1, "threads={threads}");
    }
}

#[test]
fn mixed_multi_rg_parquet_arrow_and_corrupt_parallel_parity() {
    let dir = tempdir().unwrap();
    let sub_a = dir.path().join("sub_a");
    let sub_b = dir.path().join("sub_b");
    fs::create_dir_all(&sub_a).unwrap();
    fs::create_dir_all(&sub_b).unwrap();

    let batch = build_fixture_batch();
    write_multi_row_group_parquet(&sub_a.join("multi.parquet"), 4);
    write_parquet(&sub_a.join("single.parquet"), &batch);
    write_arrow_file(&sub_b.join("data.arrow"), &batch);
    write_arrow_stream(&sub_b.join("stream.arrows"), &batch);
    fs::write(sub_b.join("broken.parquet"), b"corrupt parquet bytes").unwrap();

    let mut cfg_seq = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    cfg_seq.threads = 1;
    let seq_summary = search_paths(&cfg_seq, &mut |_| {}).unwrap();

    let mut cfg_par = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    cfg_par.threads = 4;
    let mut par_events = Vec::new();
    let par_summary = search_paths(&cfg_par, &mut |ev| par_events.push(ev)).unwrap();

    assert_eq!(seq_summary, par_summary);
    assert_eq!(par_summary.files_searched, 5);
    assert_eq!(par_summary.warnings, 1);

    let mut active_file: Option<PathBuf> = None;
    let mut completed_files = 0usize;
    let mut warnings = 0usize;
    for ev in &par_events {
        match ev {
            SearchEvent::Begin { path, .. } => {
                assert!(active_file.is_none(), "nested Begin for {path:?}");
                active_file = Some(path.clone());
            }
            SearchEvent::Match { path, .. } => {
                assert_eq!(active_file.as_ref(), Some(path), "interleaved Match");
            }
            SearchEvent::End { path, .. } => {
                assert_eq!(active_file.as_ref(), Some(path), "interleaved End");
                active_file = None;
                completed_files += 1;
            }
            SearchEvent::Warning { path, .. } => {
                assert_eq!(active_file.as_ref(), Some(path), "interleaved Warning");
                active_file = None;
                warnings += 1;
            }
        }
    }
    assert!(active_file.is_none());
    assert_eq!(completed_files, 4);
    assert_eq!(warnings, 1);
}

#[test]
fn cli_broken_pipe_exits_zero() {
    let dir = tempdir().unwrap();
    for i in 0..8 {
        write_parquet(
            &dir.path().join(format!("pipe_{i}.parquet")),
            &build_fixture_batch(),
        );
    }

    let mut child = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--json", "-j", "4", "berlin|paris"])
        .arg(dir.path())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dripgrep");

    let stdout = child.stdout.take().expect("piped stdout");
    let mut reader = BufReader::new(stdout);
    let mut first_line = String::new();
    let bytes = reader.read_line(&mut first_line).expect("read first line");
    assert!(bytes > 0);
    drop(reader);

    let output = child.wait_with_output().expect("wait for dripgrep");
    assert!(
        output.status.success(),
        "expected exit code 0 on broken pipe, got {:?}, stderr: {}",
        output.status.code(),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn human_output_heading_and_no_heading_modes() {
    let dir = tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![Field::new(
        "email",
        DataType::Utf8,
        false,
    )]));
    let batch_a = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(StringArray::from(vec![
            "alice+email@example.org",
            "line1\nemail\r\nline2",
        ]))],
    )
    .unwrap();
    let batch_b = RecordBatch::try_new(
        schema,
        vec![Arc::new(StringArray::from(vec!["bob+email@berlin.de"]))],
    )
    .unwrap();

    let a_path = dir.path().join("a.parquet");
    let b_path = dir.path().join("b.parquet");
    write_parquet(&a_path, &batch_a);
    write_parquet(&b_path, &batch_b);

    let mut cfg = SearchConfig::new("email", vec![a_path.clone(), b_path.clone()]);
    cfg.threads = 1;

    // Grouped heading mode (TTY style): blank line between files, escaped newlines.
    let mut out_heading = Vec::new();
    let mut err_heading = Vec::new();
    {
        let mut printer = Printer::new(OutputFormat::Human, &mut out_heading, &mut err_heading)
            .with_heading(true);
        search_paths(&cfg, &mut |ev| {
            printer.write_event(&ev).unwrap();
        })
        .unwrap();
        printer.flush().unwrap();
    }
    assert!(err_heading.is_empty());
    let heading_str = String::from_utf8(out_heading).unwrap();
    let expected_heading = format!(
        "{}\n  [schema] email (Utf8)\n  0:email: alice+email@example.org\n  1:email: line1\\nemail\\r\\nline2\n\n{}\n  [schema] email (Utf8)\n  0:email: bob+email@berlin.de\n",
        a_path.display(),
        b_path.display()
    );
    assert_eq!(heading_str, expected_heading);

    // Self-contained line mode (piped style): every line prefixed with path, zero blank lines.
    let mut out_flat = Vec::new();
    let mut err_flat = Vec::new();
    {
        let mut printer =
            Printer::new(OutputFormat::Human, &mut out_flat, &mut err_flat).with_heading(false);
        search_paths(&cfg, &mut |ev| {
            printer.write_event(&ev).unwrap();
        })
        .unwrap();
        printer.flush().unwrap();
    }
    assert!(err_flat.is_empty());
    let flat_str = String::from_utf8(out_flat).unwrap();
    let expected_flat = format!(
        "{}:[schema]:email (Utf8)\n{}:0:email: alice+email@example.org\n{}:1:email: line1\\nemail\\r\\nline2\n{}:[schema]:email (Utf8)\n{}:0:email: bob+email@berlin.de\n",
        a_path.display(),
        a_path.display(),
        a_path.display(),
        b_path.display(),
        b_path.display()
    );
    assert_eq!(flat_str, expected_flat);
}

#[test]
fn cli_piped_defaults_to_no_heading_and_flag_overrides() {
    let dir = tempdir().unwrap();
    let a_path = dir.path().join("a.parquet");
    let b_path = dir.path().join("b.parquet");
    write_parquet(&a_path, &build_fixture_batch());
    write_parquet(&b_path, &build_fixture_batch());

    // Piped stdout defaults to self-contained lines (no headings, no blank lines).
    let piped = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["-j", "1", "email"])
        .arg(dir.path())
        .output()
        .expect("run dripgrep piped");
    assert!(piped.status.success());
    let piped_out = String::from_utf8(piped.stdout).unwrap();
    let lines: Vec<&str> = piped_out.lines().collect();
    assert_eq!(lines.len(), 4);
    assert!(
        lines
            .iter()
            .all(|l| !l.is_empty() && l.contains(".parquet:"))
    );

    // --heading forces grouped headings even when piped.
    let forced_heading = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["-j", "1", "--heading", "email"])
        .arg(dir.path())
        .output()
        .expect("run dripgrep --heading");
    assert!(forced_heading.status.success());
    let heading_out = String::from_utf8(forced_heading.stdout).unwrap();
    assert!(heading_out.contains("\n  [schema] email (Utf8)\n"));
    assert!(heading_out.contains("\n\n"));

    // Last flag wins: --heading --no-heading yields self-contained lines.
    let overridden = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["-j", "1", "--heading", "--no-heading", "email"])
        .arg(dir.path())
        .output()
        .expect("run dripgrep --heading --no-heading");
    assert!(overridden.status.success());
    assert_eq!(String::from_utf8(overridden.stdout).unwrap(), piped_out);
}

#[test]
fn no_text_flag_and_parallel_flat_files_parity() {
    let dir = tempdir().unwrap();
    write_parquet(&dir.path().join("a.parquet"), &build_fixture_batch());
    fs::write(dir.path().join("b.csv"), "id,email\n1,bob@berlin.de\n").unwrap();
    fs::write(dir.path().join("c.tsv"), "id\temail\n1\tbob@berlin.de\n").unwrap();
    fs::write(
        dir.path().join("d.jsonl"),
        "{\"id\":1,\"email\":\"bob@berlin.de\"}\n",
    )
    .unwrap();
    write_gz(
        &dir.path().join("e.csv.gz"),
        &[b"id,email\n1,bob@berlin.de\n"],
    );
    write_gz(
        &dir.path().join("f.jsonl.gz"),
        &[b"{\"id\":1,\"email\":\"bob@berlin.de\"}\n"],
    );
    fs::write(dir.path().join("g_corrupt.csv.gz"), b"not valid gzip bytes").unwrap();

    // `--no-text` skips all text-based formats (bare and `.gz`) across `-j 1` and `-j 4`, keeping binary formats only
    for threads in [1, 4] {
        let mut cfg = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
        cfg.threads = threads;
        cfg.walk.no_text = true;
        let events = collect_events(&cfg);
        let paths: Vec<String> = events
            .iter()
            .filter_map(|ev| match ev {
                SearchEvent::Begin { path, .. } => {
                    Some(path.file_name().unwrap().to_string_lossy().into_owned())
                }
                _ => None,
            })
            .collect();
        assert!(!paths.contains(&"b.csv".to_owned()), "threads={threads}");
        assert!(!paths.contains(&"c.tsv".to_owned()), "threads={threads}");
        assert!(!paths.contains(&"d.jsonl".to_owned()), "threads={threads}");
        assert!(paths.contains(&"a.parquet".to_owned()), "threads={threads}");
        assert!(!paths.contains(&"e.csv.gz".to_owned()), "threads={threads}");
        assert!(
            !paths.contains(&"f.jsonl.gz".to_owned()),
            "threads={threads}"
        );
        assert!(
            !paths.contains(&"g_corrupt.csv.gz".to_owned()),
            "threads={threads}"
        );
    }

    // Mixed parallel `-j 4` parity vs `-j 1`
    let mut cfg_seq = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    cfg_seq.threads = 1;
    let seq_summary = search_paths(&cfg_seq, &mut |_| {}).unwrap();

    let mut cfg_par = SearchConfig::new("berlin", vec![dir.path().to_path_buf()]);
    cfg_par.threads = 4;
    let mut par_events = Vec::new();
    let par_summary = search_paths(&cfg_par, &mut |ev| par_events.push(ev)).unwrap();

    assert_eq!(seq_summary, par_summary);
    assert_eq!(par_summary.files_searched, 7);
    assert_eq!(par_summary.warnings, 1);

    // Verify Begin -> Match* -> (End | Warning) zero interleaving
    let mut active: Option<PathBuf> = None;
    for ev in &par_events {
        match ev {
            SearchEvent::Begin { path, .. } => {
                assert!(active.is_none(), "interleaved Begin for {path:?}");
                active = Some(path.clone());
            }
            SearchEvent::Match { path, .. } => {
                assert_eq!(active.as_ref(), Some(path), "interleaved Match");
            }
            SearchEvent::End { path, .. } | SearchEvent::Warning { path, .. } => {
                assert_eq!(active.as_ref(), Some(path), "interleaved End/Warning");
                active = None;
            }
        }
    }
    assert!(active.is_none());

    // CLI `--no-text` flag works end-to-end (skips text formats including `.gz`, keeps `.parquet`)
    let out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--json", "--no-text", "berlin"])
        .arg(dir.path())
        .output()
        .expect("run dripgrep --no-text");
    assert!(out.status.success());
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(!stdout.contains("b.csv"));
    assert!(!stdout.contains("e.csv.gz"));
    assert!(stdout.contains("a.parquet"));
}

#[test]
fn type_list_and_type_filters_with_default_excluded_json() {
    // 1. `--type-list --json` emits all supported FormatSpecs cleanly
    let list_json = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--type-list", "--json"])
        .output()
        .expect("run --type-list --json");
    assert!(list_json.status.success());
    let specs: Vec<Value> = serde_json::from_slice(&list_json.stdout).expect("valid JSON array");
    let ids: Vec<&str> = specs.iter().filter_map(|s| s["id"].as_str()).collect();
    let mut expected_ids = vec![
        "parquet",
        "arrow_ipc",
        "csv",
        "tsv",
        "jsonl",
        "json",
        "sqlite",
        "xlsx",
    ];
    if cfg!(feature = "duckdb") {
        expected_ids.push("duckdb");
    }
    expected_ids.push("hdf5");
    assert_eq!(ids, expected_ids);
    assert_eq!(
        specs.iter().find(|s| s["id"] == "json").unwrap()["defaultEnabled"],
        false
    );

    let list_human = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .arg("--type-list")
        .output()
        .expect("run --type-list");
    assert!(list_human.status.success());
    let list_text = String::from_utf8(list_human.stdout).unwrap();
    assert!(list_text.contains("parquet: *.parquet"));
    assert!(list_text.contains("json: *.json, *.json.gz, *.json.zst (off by default"));

    // 2. Setup mixed directory including .json array, .json.gz object, .csv, and .parquet
    let dir = tempdir().unwrap();
    write_parquet(&dir.path().join("users.parquet"), &build_fixture_batch());
    fs::write(dir.path().join("users.csv"), "id,city\n1,berlin\n").unwrap();
    fs::write(
        dir.path().join("items.json"),
        r#"[{"id":10,"city":"Paris"},{"id":20,"city":"Berlin"}]"#,
    )
    .unwrap();
    write_gz(
        &dir.path().join("config.json.gz"),
        &[br#"{"id":30,"meta":{"city":"berlin-gz"}}"#],
    );

    // Default search skips `.json` and `.json.gz`, searches parquet & csv
    let default_out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--json", "-i", "berlin"])
        .arg(dir.path())
        .output()
        .expect("default search");
    assert!(default_out.status.success());
    let default_str = String::from_utf8(default_out.stdout).unwrap();
    assert!(default_str.contains("users.parquet"));
    assert!(default_str.contains("users.csv"));
    assert!(!default_str.contains("items.json"));
    assert!(!default_str.contains("config.json.gz"));

    // `-t json` searches `.json` (array rows) AND `.json.gz` (object row 0)
    let json_out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--json", "-t", "json", "-i", "berlin"])
        .arg(dir.path())
        .output()
        .expect("-t json search");
    assert!(json_out.status.success());
    let json_events: Vec<Value> = String::from_utf8(json_out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert!(json_events.iter().any(|e| {
        e["type"] == "match"
            && e["kind"] == "value"
            && e["row"] == 1
            && e["column"] == "city"
            && e["path"]
                .as_str()
                .is_some_and(|p| p.ends_with("items.json"))
    }));
    assert!(json_events.iter().any(|e| {
        e["type"] == "match"
            && e["kind"] == "value"
            && e["row"] == 0
            && e["column"] == "meta"
            && e["field_path"] == "city"
            && e["path"]
                .as_str()
                .is_some_and(|p| p.ends_with("config.json.gz"))
    }));

    // `-t json --where id:20` works on JSON arrays too (matches items.json, not config.json.gz)
    let json_where = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--json", "-t", "json", "--where", "id:20"])
        .arg(dir.path())
        .output()
        .expect("-t json --where");
    assert!(json_where.status.success());
    let json_where_matches: Vec<Value> = String::from_utf8(json_where.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .filter(|e: &Value| e["type"] == "match")
        .collect();
    assert_eq!(json_where_matches.len(), 1);
    assert!(
        json_where_matches[0]["path"]
            .as_str()
            .is_some_and(|p| p.ends_with("items.json"))
    );
    assert_eq!(json_where_matches[0]["row"], 1);

    // `-t json --no-text` skips both `.json` and `.json.gz` (binary-only)
    let json_no_text = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--json", "-t", "json", "--no-text", "-i", "berlin"])
        .arg(dir.path())
        .output()
        .expect("-t json --no-text");
    assert_eq!(json_no_text.status.code(), Some(1));
    assert!(json_no_text.stdout.is_empty());

    // `-T csv` excludes CSV while keeping Parquet; `-t parquet` includes only Parquet
    let exclude_csv = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--json", "-T", "csv", "berlin"])
        .arg(dir.path())
        .output()
        .expect("-T csv");
    assert!(exclude_csv.status.success());
    let exclude_csv_str = String::from_utf8(exclude_csv.stdout).unwrap();
    assert!(exclude_csv_str.contains("users.parquet"));
    assert!(!exclude_csv_str.contains("users.csv"));

    // Unknown type `-t bogus` exits with code 2
    let unknown = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["-t", "bogus", "berlin"])
        .arg(dir.path())
        .output()
        .expect("unknown -t");
    assert_eq!(unknown.status.code(), Some(2));
}

#[test]
fn cli_color_flag_auto_always_ansi_never_and_json() {
    let dir = tempfile::tempdir().unwrap();
    let csv_path = dir.path().join("artists.csv");
    fs::write(&csv_path, "ArtistId,Name\n51,Queen\n").unwrap();

    // Piped stdout under default --color auto emits no ANSI escapes
    let piped = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["Queen", csv_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(piped.status.success());
    let piped_str = String::from_utf8(piped.stdout).unwrap();
    assert!(
        !piped_str.contains('\x1b'),
        "unexpected ANSI in piped auto: {piped_str}"
    );

    // --color always and --color ansi emit ANSI escapes even when piped
    for mode in ["always", "ansi"] {
        let out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
            .args([
                "--color",
                mode,
                "--heading",
                "Queen",
                csv_path.to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(out.status.success());
        let s = String::from_utf8(out.stdout).unwrap();
        assert!(
            s.contains("\x1b[35m"),
            "expected path color for --color {mode}: {s:?}"
        );
        assert!(
            s.contains("\x1b[1;31mQueen\x1b[0m"),
            "expected highlighted span for --color {mode}: {s:?}"
        );
    }

    // --color never suppresses ANSI escapes
    let never = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--color", "never", "Queen", csv_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(never.status.success());
    let never_str = String::from_utf8(never.stdout).unwrap();
    assert!(
        !never_str.contains('\x1b'),
        "unexpected ANSI for --color never: {never_str}"
    );

    // --color always combined with --json must never emit ANSI into NDJSON
    let json_out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args([
            "--color",
            "always",
            "--json",
            "Queen",
            csv_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(json_out.status.success());
    let json_str = String::from_utf8(json_out.stdout).unwrap();
    assert!(
        !json_str.contains('\x1b'),
        "ANSI leaked into --json: {json_str}"
    );
    for line in json_str.lines() {
        let _: serde_json::Value = serde_json::from_str(line).unwrap();
    }
}

#[test]
fn two_pass_table_first_schema_ordering_under_max_count_and_scope_flag() {
    let dir = tempdir().unwrap();

    // 1. XLSX: first sheet has many columns (`col0..col4`), later sheets (`Orders`, `Summary`) would starve without Pass 1
    let xlsx_path = dir.path().join("multi.xlsx");
    write_minimal_xlsx(&xlsx_path);

    let mut xlsx_cfg = SearchConfig::new("", vec![xlsx_path.clone()]);
    xlsx_cfg.scope = SearchScope::schema_only();
    xlsx_cfg.max_count = Some(3);
    let xlsx_evs = collect_events(&xlsx_cfg);
    let xlsx_kinds: Vec<(&'static str, Option<String>)> = xlsx_evs
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match { table, kind, .. } => Some((
                match kind {
                    MatchKind::Table { object_type, .. } => {
                        assert_eq!(object_type, "sheet");
                        "table"
                    }
                    MatchKind::Schema { .. } => "schema",
                    _ => "other",
                },
                table.clone(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        xlsx_kinds,
        vec![
            ("table", Some("Users".to_owned())),
            ("table", Some("Orders".to_owned())),
            ("schema", Some("Users".to_owned())),
        ]
    );

    // 2. SQLite: all tables emitted first in schema mode before columns under `-m 3`
    let sqlite_path = dir.path().join("multi.sqlite");
    {
        let conn = rusqlite::Connection::open(&sqlite_path).unwrap();
        conn.execute_batch(
            "CREATE TABLE events (event_id INTEGER PRIMARY KEY, user_id INTEGER, status TEXT);
             CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT);",
        )
        .unwrap();
    }
    let mut sq_cfg = SearchConfig::new("", vec![sqlite_path.clone()]);
    sq_cfg.scope = SearchScope::schema_only();
    sq_cfg.max_count = Some(3);
    let sq_evs = collect_events(&sq_cfg);
    let sq_kinds: Vec<(&'static str, Option<String>)> = sq_evs
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match { table, kind, .. } => Some((
                match kind {
                    MatchKind::Table { object_type, .. } => {
                        assert_eq!(object_type, "table");
                        "table"
                    }
                    MatchKind::Schema { .. } => "schema",
                    _ => "other",
                },
                table.clone(),
            )),
            _ => None,
        })
        .collect();
    assert_eq!(
        sq_kinds,
        vec![
            ("table", Some("events".to_owned())),
            ("table", Some("users".to_owned())),
            ("schema", Some("events".to_owned())),
        ]
    );

    // 3. DuckDB: all tables emitted first before columns under `-m 3`
    #[cfg(feature = "duckdb")]
    {
        let duck_path = dir.path().join("multi.duckdb");
        {
            let conn = duckdb::Connection::open(&duck_path).unwrap();
            conn.execute_batch(
                "CREATE TABLE events (event_id INTEGER, status VARCHAR);
                 CREATE SCHEMA analytics;
                 CREATE TABLE analytics.users (id INTEGER, email VARCHAR);",
            )
            .unwrap();
        }
        let mut d_cfg = SearchConfig::new("", vec![duck_path.clone()]);
        d_cfg.scope = SearchScope::schema_only();
        d_cfg.max_count = Some(3);
        let d_evs = collect_events(&d_cfg);
        let d_kinds: Vec<(&'static str, Option<String>)> = d_evs
            .iter()
            .filter_map(|ev| match ev {
                SearchEvent::Match { table, kind, .. } => Some((
                    match kind {
                        MatchKind::Table { object_type, .. } => {
                            assert_eq!(object_type, "table");
                            "table"
                        }
                        MatchKind::Schema { .. } => "schema",
                        _ => "other",
                    },
                    table.clone(),
                )),
                _ => None,
            })
            .collect();
        assert_eq!(
            d_kinds,
            vec![
                ("table", Some("analytics.users".to_owned())),
                ("table", Some("events".to_owned())),
                ("schema", Some("analytics.users".to_owned())),
            ]
        );
    }

    // 4. `--scope` CLI combinations (`tables`, `schema,metadata`, conflict with `--schema-only`)
    let pq_path = dir.path().join("meta.parquet");
    let mut meta = std::collections::HashMap::new();
    meta.insert("Orders".to_owned(), "parquet_note".to_owned());
    let batch = build_fixture_batch();
    let schema = std::sync::Arc::new(batch.schema().as_ref().clone().with_metadata(meta));
    let batch_with_meta =
        arrow_array::RecordBatch::try_new(schema, batch.columns().to_vec()).unwrap();
    write_parquet(&pq_path, &batch_with_meta);

    let tables_cli = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args([
            "--json",
            "--scope",
            "tables",
            "Orders",
            xlsx_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(tables_cli.status.success());
    let tables_lines: Vec<Value> = String::from_utf8(tables_cli.stdout)
        .unwrap()
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["type"] == "match")
        .collect();
    assert_eq!(tables_lines.len(), 1);
    assert_eq!(tables_lines[0]["kind"], "table");
    assert_eq!(tables_lines[0]["object_type"], "sheet");
    assert_eq!(tables_lines[0]["table"], "Orders");

    let combo_cli = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args([
            "--json",
            "--scope",
            "tables,metadata",
            "Orders",
            xlsx_path.to_str().unwrap(),
            pq_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(combo_cli.status.success());
    let combo_kinds: Vec<String> = String::from_utf8(combo_cli.stdout)
        .unwrap()
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["type"] == "match")
        .map(|v| v["kind"].as_str().unwrap().to_owned())
        .collect();
    assert!(combo_kinds.contains(&"table".to_owned()));
    assert!(combo_kinds.contains(&"metadata".to_owned()));

    let conflict_cli = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args([
            "--scope",
            "schema",
            "--schema-only",
            "Orders",
            xlsx_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(conflict_cli.status.code(), Some(2));
}

#[test]
fn cli_files_with_matches_and_count_modes_and_conflicts() {
    let dir = tempdir().unwrap();
    let bin = env!("CARGO_BIN_EXE_dripgrep");

    let csv_hit = dir.path().join("alpha.csv");
    fs::write(&csv_hit, "status,msg\nfailed,err1\nfailed,err2\nok,fine\n").unwrap();
    let csv_miss = dir.path().join("beta.csv");
    fs::write(&csv_miss, "status,msg\nok,good\n").unwrap();
    let zip_path = dir.path().join("bundle.zip");
    fs::write(
        &zip_path,
        build_stored_zip(&[("inner.csv", b"status,msg\nfailed,z1\nfailed,z2\n")]),
    )
    .unwrap();
    let corrupt_pq = dir.path().join("broken.parquet");
    fs::write(&corrupt_pq, b"not parquet").unwrap();

    // 1. -l / --files-with-matches (heading & no-heading invariant, exit 0)
    for flag in ["-l", "--files-with-matches"] {
        for layout in ["--heading", "--no-heading"] {
            let out = Command::new(bin)
                .args([
                    flag,
                    layout,
                    "--color",
                    "never",
                    "failed",
                    dir.path().to_str().unwrap(),
                ])
                .output()
                .unwrap();
            assert_eq!(out.status.code(), Some(0));
            let mut lines: Vec<String> = String::from_utf8(out.stdout)
                .unwrap()
                .lines()
                .map(str::to_owned)
                .collect();
            lines.sort();
            assert_eq!(
                lines,
                vec![
                    csv_hit.display().to_string(),
                    format!("{}!/inner.csv", zip_path.display()),
                ]
            );
        }
    }

    // -l with --color always emits ANSI, --color never does not
    let l_color = Command::new(bin)
        .args([
            "-l",
            "--color",
            "always",
            "failed",
            csv_hit.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(String::from_utf8(l_color.stdout).unwrap().contains("\x1b["));

    // -l with no match exits 1, and -l -m 0 exits 1
    let l_miss = Command::new(bin)
        .args(["-l", "definitely_absent_token", csv_hit.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(l_miss.status.code(), Some(1));
    assert!(l_miss.stdout.is_empty());

    let l_zero = Command::new(bin)
        .args(["-l", "-m", "0", "failed", csv_hit.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(l_zero.status.code(), Some(1));

    // -l --json emits type: "file" and warnings, no ANSI
    let l_json = Command::new(bin)
        .args([
            "-l",
            "--json",
            "--color",
            "always",
            "failed",
            dir.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(l_json.status.code(), Some(0));
    let l_json_str = String::from_utf8(l_json.stdout).unwrap();
    assert!(!l_json_str.contains('\x1b'));
    let l_events: Vec<Value> = l_json_str
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(l_events.iter().filter(|e| e["type"] == "file").count(), 2);
    assert!(l_events.iter().any(|e| e["type"] == "warning"));

    // 2. --count across pattern, --where, -m cap, --heading/--no-heading, and archives
    for layout in ["--heading", "--no-heading"] {
        let out = Command::new(bin)
            .args([
                "--count",
                layout,
                "--color",
                "never",
                "failed",
                dir.path().to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(0));
        let mut lines: Vec<String> = String::from_utf8(out.stdout)
            .unwrap()
            .lines()
            .map(str::to_owned)
            .collect();
        lines.sort();
        assert_eq!(
            lines,
            vec![
                format!("{}:2", csv_hit.display()),
                format!("{}!/inner.csv:2", zip_path.display()),
            ]
        );
    }

    // --count respects -m cap and composes with --where and --scope
    let c_cap = Command::new(bin)
        .args(["--count", "-m", "1", "failed", csv_hit.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8(c_cap.stdout).unwrap(),
        format!("{}:1\n", csv_hit.display())
    );

    let c_where = Command::new(bin)
        .args([
            "--count",
            "--where",
            "status:failed",
            csv_hit.to_str().unwrap(),
            csv_miss.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(c_where.status.code(), Some(0));
    assert_eq!(
        String::from_utf8(c_where.stdout).unwrap(),
        format!("{}:2\n", csv_hit.display())
    );

    let c_scope = Command::new(bin)
        .args([
            "--count",
            "--scope",
            "schema",
            "status",
            csv_hit.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(
        String::from_utf8(c_scope.stdout).unwrap(),
        format!("{}:1\n", csv_hit.display())
    );

    // --count --json emits type: "count" with stats and warning
    let c_json = Command::new(bin)
        .args(["--count", "--json", "failed", dir.path().to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(c_json.status.code(), Some(0));
    let c_events: Vec<Value> = String::from_utf8(c_json.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let count_evs: Vec<&Value> = c_events.iter().filter(|e| e["type"] == "count").collect();
    assert_eq!(count_evs.len(), 2);
    for ev in count_evs {
        assert_eq!(ev["count"], 2);
        assert_eq!(ev["stats"]["value_matches"], 2);
    }
    assert!(c_events.iter().any(|e| e["type"] == "warning"));

    // --count with no matches exits 1
    let c_miss = Command::new(bin)
        .args([
            "--count",
            "definitely_absent_token",
            csv_hit.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(c_miss.status.code(), Some(1));

    // 3. Conflicting flag combinations exit 2
    for args in [
        vec!["-l", "--count", "failed", "."],
        vec!["-l", "--catalog", "."],
        vec!["-l", "--head", "."],
        vec!["--count", "--catalog", "."],
        vec!["--count", "--head", "."],
        vec!["-l", "--mcp"],
        vec!["--count", "--mcp"],
        vec!["--stats", "--mcp"],
        vec!["--stats", "--type-list"],
    ] {
        let out = Command::new(bin).args(&args).output().unwrap();
        assert_eq!(out.status.code(), Some(2), "expected exit 2 for {args:?}");
    }
}

#[test]
fn cli_stats_explicit_json_and_no_silent_drop_warnings() {
    let bin = env!("CARGO_BIN_EXE_dripgrep");
    let dir = tempdir().unwrap();

    fs::write(dir.path().join("users.csv"), "id,city\n1,berlin\n").unwrap();
    fs::write(
        dir.path().join("items.json"),
        r#"[{"id":20,"city":"berlin-json"}]"#,
    )
    .unwrap();
    fs::write(dir.path().join("legacy.xls"), b"fake xls").unwrap();
    fs::write(dir.path().join("notes.txt"), b"plain text").unwrap();

    // 1. Human mode with --stats keeps stdout clean and writes Stats block to stderr
    let stats_human = Command::new(bin)
        .args(["-l", "--stats", "berlin"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(stats_human.status.success());
    let stdout_str = String::from_utf8(stats_human.stdout).unwrap();
    let stderr_str = String::from_utf8(stats_human.stderr).unwrap();
    assert_eq!(stdout_str.lines().count(), 1);
    assert!(stdout_str.contains("users.csv"));
    assert!(stderr_str.contains("Stats:"));
    assert!(stderr_str.contains("files scanned: 1 (csv: 1)"));
    assert!(stderr_str.contains("1 json (-t json)"));
    assert!(stderr_str.contains("1 unsupported (.xls: 1)"));

    // 2. --json --stats emits trailing summary frame
    let stats_json = Command::new(bin)
        .args(["--json", "--stats", "berlin"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(stats_json.status.success());
    let frames: Vec<Value> = String::from_utf8(stats_json.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    let summary = frames.last().unwrap();
    assert_eq!(summary["type"], "summary");
    assert_eq!(summary["files_scanned"], 1);
    assert_eq!(summary["matches"], 1);
    assert_eq!(summary["scanned_by_format"]["csv"], 1);
    assert_eq!(summary["skipped"]["opt_in_json"], 1);
    assert_eq!(summary["skipped"]["unsupported"][".xls"], 1);

    // 3. --catalog --stats and --head --stats emit summary frames without matches/rows_scanned
    for flag in ["--catalog", "--head"] {
        let out = Command::new(bin)
            .args([flag, "--json", "--stats"])
            .arg(dir.path())
            .output()
            .unwrap();
        assert!(out.status.success(), "{flag} failed");
        let last: Value = serde_json::from_str(
            String::from_utf8(out.stdout)
                .unwrap()
                .lines()
                .last()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(last["type"], "summary");
        assert!(last.get("matches").is_none());
        assert!(last.get("rows_scanned").is_none());
        assert_eq!(last["skipped"]["opt_in_json"], 1);
    }

    // 4. Explicit .json auto-enables in CLI search, --where, --catalog, --head
    let json_path = dir.path().join("items.json");
    let explicit_search = Command::new(bin)
        .args(["--json", "berlin-json", json_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(explicit_search.status.success());
    assert!(
        String::from_utf8(explicit_search.stdout)
            .unwrap()
            .contains("items.json")
    );

    let explicit_where = Command::new(bin)
        .args(["--json", "--where", "id:20", json_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(explicit_where.status.success());

    let explicit_cat = Command::new(bin)
        .args(["--json", "--catalog", json_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(explicit_cat.status.success());

    let explicit_head = Command::new(bin)
        .args(["--json", "--head", json_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(explicit_head.status.success());

    // 5. Explicit unsupported file emits unsupported_format; explicit filtered file emits excluded_by_filter
    let unsup_out = Command::new(bin)
        .args([
            "--json",
            "anything",
            dir.path().join("notes.txt").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(unsup_out.status.code(), Some(1));
    let unsup_ev: Value =
        serde_json::from_str(String::from_utf8(unsup_out.stdout).unwrap().trim()).unwrap();
    assert_eq!(unsup_ev["type"], "warning");
    assert_eq!(unsup_ev["code"], "unsupported_format");

    let filt_out = Command::new(bin)
        .args([
            "--json",
            "--no-text",
            "berlin",
            dir.path().join("users.csv").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(filt_out.status.code(), Some(1));
    let filt_ev: Value =
        serde_json::from_str(String::from_utf8(filt_out.stdout).unwrap().trim()).unwrap();
    assert_eq!(filt_ev["type"], "warning");
    assert_eq!(filt_ev["code"], "excluded_by_filter");

    // Explicit -T json overrides explicit .json auto-enable
    let excl_json = Command::new(bin)
        .args([
            "--json",
            "-T",
            "json",
            "berlin",
            json_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(excl_json.status.code(), Some(1));
    let excl_ev: Value =
        serde_json::from_str(String::from_utf8(excl_json.stdout).unwrap().trim()).unwrap();
    assert_eq!(excl_ev["code"], "excluded_by_filter");

    // 6. Permission denied warning on unreadable file (skipped if running as root)
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let locked = dir.path().join("secret.db");
        fs::write(&locked, b"SQLite format 3\0").unwrap();
        fs::set_permissions(&locked, fs::Permissions::from_mode(0o000)).unwrap();
        let can_still_read = std::fs::File::open(&locked).is_ok();
        if !can_still_read {
            let perm_out = Command::new(bin)
                .args(["--json", "x", locked.to_str().unwrap()])
                .output()
                .unwrap();
            let perm_ev: Value =
                serde_json::from_str(String::from_utf8(perm_out.stdout).unwrap().trim()).unwrap();
            assert_eq!(perm_ev["type"], "warning");
            assert_eq!(perm_ev["code"], "permission_denied");
        }
        let _ = fs::set_permissions(&locked, fs::Permissions::from_mode(0o644));
    }
}

#[test]
fn cli_ripgrep_aligned_flags_and_nonexistent_paths() {
    let bin = env!("CARGO_BIN_EXE_dripgrep");
    let dir = tempdir().unwrap();

    // Visible files
    fs::write(
        dir.path().join("alpha.csv"),
        "id,code,note\n1,US,Region: US\n2,AUSTRALIA,foo\n",
    )
    .unwrap();
    fs::write(dir.path().join("beta_2025.csv"), "id,val,note\n1,-42,bar\n").unwrap();
    fs::write(dir.path().join("BROKEN.parquet"), b"not parquet").unwrap();

    // Nested directory (depth > 1)
    let sub = dir.path().join("nested").join("deep");
    fs::create_dir_all(&sub).unwrap();
    fs::write(sub.join("deep.csv"), "id,city\n1,tokyo\n").unwrap();

    // Hidden file, hidden dir (.cache), and .git dir
    fs::write(dir.path().join(".hidden.csv"), "id,city\n1,oslo\n").unwrap();
    fs::create_dir_all(dir.path().join(".cache")).unwrap();
    fs::write(
        dir.path().join(".cache").join("cached.csv"),
        "id,city\n1,vienna\n",
    )
    .unwrap();
    fs::create_dir_all(dir.path().join(".git")).unwrap();
    fs::write(
        dir.path().join(".git").join("ignored.csv"),
        "id,city\n1,gitsecret\n",
    )
    .unwrap();

    // 1. Hidden files skipped by default; --hidden / -. includes .hidden.csv and .cache/cached.csv while skipping .git/
    let def_hidden = Command::new(bin)
        .args(["-l", "oslo|vienna|gitsecret"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert_eq!(def_hidden.status.code(), Some(1));

    let with_hidden = Command::new(bin)
        .args(["-l", "--hidden", "--sort", "path", "oslo|vienna|gitsecret"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(with_hidden.status.success());
    let hidden_out = String::from_utf8(with_hidden.stdout).unwrap();
    assert!(hidden_out.contains(".hidden.csv"), "{hidden_out}");
    assert!(hidden_out.contains("cached.csv"), "{hidden_out}");
    assert!(
        !hidden_out.contains("ignored.csv"),
        ".git/ should be skipped: {hidden_out}"
    );

    // 2. -d / --max-depth / --maxdepth 1 skips nested/deep/deep.csv
    for args in [
        ["-l", "--max-depth", "1", "tokyo"],
        ["-l", "-d", "1", "tokyo"],
        ["-l", "--maxdepth", "1", "tokyo"],
    ] {
        let shallow = Command::new(bin)
            .args(args)
            .arg(dir.path())
            .output()
            .unwrap();
        assert_eq!(
            shallow.status.code(),
            Some(1),
            "expected exit 1 for {args:?}"
        );
    }

    let deep_ok = Command::new(bin)
        .args(["-l", "--max-depth", "3", "tokyo"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(deep_ok.status.success());

    // 3. -g / --glob and --iglob (include + negation + invalid glob exits 2)
    let glob_out = Command::new(bin)
        .args(["-l", "-g", "*2025*", "-g", "!BROKEN*", "bar"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(glob_out.status.success());
    let glob_txt = String::from_utf8(glob_out.stdout).unwrap();
    assert!(glob_txt.contains("beta_2025.csv"));
    assert!(!glob_txt.contains("alpha.csv"));

    let iglob_out = Command::new(bin)
        .args(["-l", "--iglob", "ALPHA.CSV", "Region"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert!(iglob_out.status.success());
    assert!(
        String::from_utf8(iglob_out.stdout)
            .unwrap()
            .contains("alpha.csv")
    );

    let bad_glob = Command::new(bin)
        .args(["-g", "[unclosed", "foo"])
        .arg(dir.path())
        .output()
        .unwrap();
    assert_eq!(bad_glob.status.code(), Some(2));

    // 4. -L / --follow follows symlinked file and symlinked dir on Unix
    #[cfg(unix)]
    {
        let ext_dir = tempdir().unwrap();
        let target_csv = ext_dir.path().join("linked_target.csv");
        fs::write(&target_csv, "id,city\n1,zurich\n").unwrap();
        let sub_target = ext_dir.path().join("sub_linked");
        fs::create_dir(&sub_target).unwrap();
        fs::write(sub_target.join("in_dir.csv"), "id,city\n1,prague\n").unwrap();

        std::os::unix::fs::symlink(&target_csv, dir.path().join("sym.csv")).unwrap();
        std::os::unix::fs::symlink(&sub_target, dir.path().join("sym_dir")).unwrap();

        let no_follow = Command::new(bin)
            .args(["-l", "zurich|prague"])
            .arg(dir.path())
            .output()
            .unwrap();
        assert_eq!(no_follow.status.code(), Some(1));

        let with_follow = Command::new(bin)
            .args(["-l", "-L", "zurich|prague"])
            .arg(dir.path())
            .output()
            .unwrap();
        assert!(with_follow.status.success());
        let follow_txt = String::from_utf8(with_follow.stdout).unwrap();
        assert!(follow_txt.contains("sym.csv"), "{follow_txt}");
        assert!(follow_txt.contains("in_dir.csv"), "{follow_txt}");
    }

    // 5. Nonexistent explicit CLI path exits 2 across search, --where, --catalog, --head
    let missing = dir.path().join("does_not_exist_dir");
    for args in [
        vec!["foo", missing.to_str().unwrap()],
        vec!["--where", "id:1", missing.to_str().unwrap()],
        vec!["--catalog", missing.to_str().unwrap()],
        vec!["--head", missing.to_str().unwrap()],
    ] {
        let out = Command::new(bin).args(&args).output().unwrap();
        assert_eq!(out.status.code(), Some(2), "expected exit 2 for {args:?}");
    }

    // 6. -e / --regexp (repeatable OR + leading-dash pattern with positional path)
    let multi_e = Command::new(bin)
        .args([
            "-l",
            "--all-types",
            "-e",
            "foo",
            "-e",
            "-42",
            dir.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(multi_e.status.success());
    let multi_txt = String::from_utf8(multi_e.stdout).unwrap();
    assert!(multi_txt.contains("alpha.csv"), "{multi_txt}");
    assert!(multi_txt.contains("beta_2025.csv"), "{multi_txt}");

    // 7. -w / --word-regexp matches word boundaries only
    let word_out = Command::new(bin)
        .args([
            "--json",
            "--values-only",
            "-w",
            "US",
            dir.path().join("alpha.csv").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(word_out.status.success());
    let word_matches: Vec<Value> = String::from_utf8(word_out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .filter(|v: &Value| v["type"] == "match")
        .collect();
    assert_eq!(word_matches.len(), 2); // code="US" and note="Region: US", NOT "AUSTRALIA"

    // 8. -q / --quiet produces empty stdout and exits 0 on hit / 1 on miss
    let q_hit = Command::new(bin)
        .args(["-q", "Region", dir.path().to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(q_hit.status.code(), Some(0));
    assert!(q_hit.stdout.is_empty());

    let q_miss = Command::new(bin)
        .args(["-q", "no_such_token_xyz", dir.path().to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(q_miss.status.code(), Some(1));
    assert!(q_miss.stdout.is_empty());

    // 9. --no-messages suppresses non-fatal warnings on stderr
    let with_warn = Command::new(bin)
        .args(["-l", "Region", dir.path().to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!with_warn.stderr.is_empty());

    let no_msg = Command::new(bin)
        .args([
            "-l",
            "--no-messages",
            "Region",
            dir.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(no_msg.status.success());
    assert!(
        no_msg.stderr.is_empty(),
        "expected empty stderr: {}",
        String::from_utf8_lossy(&no_msg.stderr)
    );

    // 10. --sort path produces deterministic sorted file order across search, --catalog, --head
    let sort_search = Command::new(bin)
        .args([
            "-l",
            "--sort",
            "path",
            "--no-messages",
            "id",
            dir.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(sort_search.status.success());
    let sorted_lines: Vec<&str> = std::str::from_utf8(&sort_search.stdout)
        .unwrap()
        .lines()
        .collect();
    let mut expected_sorted = sorted_lines.clone();
    expected_sorted.sort_unstable();
    assert_eq!(sorted_lines, expected_sorted);

    for flag in ["--catalog", "--head"] {
        let out = Command::new(bin)
            .args([
                flag,
                "--json",
                "--sort",
                "path",
                "--no-messages",
                "-g",
                "*.csv",
                dir.path().to_str().unwrap(),
            ])
            .output()
            .unwrap();
        assert!(out.status.success(), "{flag} failed");
        let paths: Vec<String> = String::from_utf8(out.stdout)
            .unwrap()
            .lines()
            .map(|l| {
                serde_json::from_str::<Value>(l).unwrap()["path"]
                    .as_str()
                    .unwrap()
                    .to_owned()
            })
            .collect();
        let mut sorted = paths.clone();
        sorted.sort();
        assert_eq!(paths, sorted, "{flag} output not sorted");
    }
}

#[test]
fn early_cancel_summary_matches_delivered_events_single_and_multi_thread() {
    use dripgrep::search_paths_cancellable;
    use std::ops::ControlFlow;
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    let dir = tempdir().unwrap();
    for i in 0..4 {
        let mut body = String::from("val\n");
        for r in 0..10 {
            body.push_str(&format!("hit_{i}_{r}\n"));
        }
        fs::write(dir.path().join(format!("f{i}.csv")), body).unwrap();
    }

    for threads in [1, 4] {
        let mut cfg = SearchConfig::new("hit_", vec![dir.path().to_path_buf()]);
        cfg.threads = threads;
        let cancel = Arc::new(AtomicBool::new(false));
        let mut seen_matches = 0u64;
        let mut seen_begins = 0u64;
        let summary = search_paths_cancellable(&cfg, cancel, &mut |ev| match ev {
            SearchEvent::Begin { .. } => {
                seen_begins += 1;
                ControlFlow::Continue(())
            }
            SearchEvent::Match { .. } => {
                seen_matches += 1;
                if seen_matches >= 3 {
                    ControlFlow::Break(())
                } else {
                    ControlFlow::Continue(())
                }
            }
            _ => ControlFlow::Continue(()),
        })
        .expect("cancellable search succeeds");

        assert_eq!(seen_matches, 3, "threads={threads}");
        assert_eq!(
            summary.total_matches, seen_matches,
            "summary.total_matches diverged from delivered matches (threads={threads})"
        );
        assert_eq!(
            summary.files_searched, seen_begins,
            "summary.files_searched diverged from delivered Begin events (threads={threads})"
        );
    }
}
