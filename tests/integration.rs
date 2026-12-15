use std::collections::HashMap;
use std::fs::{self, File};
use std::io::{BufRead, BufReader};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use arrow_array::types::Int32Type;
use arrow_array::{
    ArrayRef, DictionaryArray, Float64Array, Int64Array, LargeStringArray, RecordBatch,
    StringArray, StringViewArray,
};
use arrow_ipc::writer::{FileWriter, StreamWriter};
use arrow_schema::{DataType, Field, Schema};
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::Value;
use tempfile::tempdir;

use dripgrep::credentials::PasswordConfig;
use dripgrep::format::SearchScope;
use dripgrep::matcher::MatcherOptions;
use dripgrep::model::{Format, MatchKind, SearchEvent, WarningCode};
use dripgrep::output::{OutputFormat, Printer};
use dripgrep::{SearchConfig, search_paths, search_paths_cancellable};

fn build_fixture_batch() -> RecordBatch {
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

fn write_parquet(path: &Path, batch: &RecordBatch) {
    let file = File::create(path).expect("create parquet file");
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None).expect("parquet writer");
    writer.write(batch).expect("write batch");
    writer.close().expect("close parquet");
}

fn write_arrow_file(path: &Path, batch: &RecordBatch) {
    let file = File::create(path).expect("create arrow file");
    let mut writer = FileWriter::try_new(file, &batch.schema()).expect("arrow file writer");
    writer.write(batch).expect("write arrow batch");
    writer.finish().expect("finish arrow file");
}

fn write_arrow_stream(path: &Path, batch: &RecordBatch) {
    let file = File::create(path).expect("create arrow stream");
    let mut writer = StreamWriter::try_new(file, &batch.schema()).expect("arrow stream writer");
    writer.write(batch).expect("write arrow stream batch");
    writer.finish().expect("finish arrow stream");
}

fn collect_events(config: &SearchConfig) -> Vec<SearchEvent> {
    let mut events = Vec::new();
    search_paths(config, &mut |ev| events.push(ev)).expect("search succeeds");
    events
}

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
    assert!(
        events
            .iter()
            .any(|ev| matches!(
                ev,
                SearchEvent::Warning {
                    code: Some(WarningCode::Corrupt),
                    ..
                }
            ))
    );
}

fn write_multi_row_group_parquet(path: &Path, groups: usize) {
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
fn nested_parquet_testdata_fixtures_search_schema_and_values() {
    let testdata = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("..")
        .join("testdata");
    if !testdata.exists() {
        eprintln!("skipping nested_parquet_testdata_fixtures_search_schema_and_values: ../testdata not present");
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
    assert_eq!(
        &display[roll_hit.2[0].start..roll_hit.2[0].end],
        "variance"
    );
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
    metadata.insert("dataset_note".to_owned(), "contains Berlin sample".to_owned());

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
                .filter(|ev| matches!(ev, SearchEvent::Match { kind: MatchKind::Metadata { .. }, .. }))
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
    assert!(rendered.contains(&format!("{}:[metadata]:author: bio_team", pq_path.display())));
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
    let cfg = SearchConfig::new_where(vec!["user_id*:1000".to_owned()], vec![dir.path().to_path_buf()]);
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
    assert!(hits.iter().any(|(p, r, c, v)| p == &path_a && *r == 0 && c == "user_id" && v == "1000"));
    assert!(hits.iter().any(|(p, r, c, v)| p == &path_a && *r == 2 && c == "user_id" && v == "1000"));
    assert!(hits.iter().any(|(p, r, c, v)| p == &path_b && *r == 0 && c == "user_id_foreign" && v == "1000"));
    assert!(events.iter().any(|ev| matches!(
        ev,
        SearchEvent::End { path, stats, .. } if path == &path_c && stats.rows_scanned == 0
    )));

    // 2. Nested struct glob `*user_id*:1000` matches `payload.user_id` too
    let nested_cfg = SearchConfig::new_where(vec!["*user_id*:1000".to_owned()], vec![path_a.clone()]);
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

fn write_gz(path: &Path, chunks: &[&[u8]]) {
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
    let where_cfg =
        SearchConfig::new_where(vec!["user_id*:1000".to_owned()], vec![dir.path().to_path_buf()]);
    let where_events = collect_events(&where_cfg);
    let where_hits: Vec<(PathBuf, u64, String, String)> = where_events
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                path,
                kind: MatchKind::Value { row, column, value, .. },
                ..
            } => Some((path.clone(), *row, column.clone(), value.clone())),
            _ => None,
        })
        .collect();
    assert_eq!(where_hits.len(), 4);
    assert!(where_hits.contains(&(csv_path.clone(), 0, "user_id".to_owned(), "1000".to_owned())));
    assert!(where_hits.contains(&(csv_path.clone(), 1, "user_id".to_owned(), "1000.0".to_owned())));
    assert!(where_hits.contains(&(tsv_gz_path.clone(), 0, "user_id_foreign".to_owned(), "1000".to_owned())));
    assert!(where_hits.contains(&(tsv_gz_path.clone(), 1, "user_id_foreign".to_owned(), "1000".to_owned())));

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
                kind: MatchKind::Value { row, column, field_path, .. },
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
    write_gz(&dir.path().join("e.csv.gz"), &[b"id,email\n1,bob@berlin.de\n"]);
    write_gz(
        &dir.path().join("f.jsonl.gz"),
        &[b"{\"id\":1,\"email\":\"bob@berlin.de\"}\n"],
    );
    fs::write(
        dir.path().join("g_corrupt.csv.gz"),
        b"not valid gzip bytes",
    )
    .unwrap();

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
        assert!(!paths.contains(&"f.jsonl.gz".to_owned()), "threads={threads}");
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
            && e["path"].as_str().is_some_and(|p| p.ends_with("items.json"))
    }));
    assert!(json_events.iter().any(|e| {
        e["type"] == "match"
            && e["kind"] == "value"
            && e["row"] == 0
            && e["column"] == "meta"
            && e["field_path"] == "city"
            && e["path"].as_str().is_some_and(|p| p.ends_with("config.json.gz"))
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
    assert!(meta_events.iter().all(|ev| !matches!(ev, SearchEvent::Match { .. })));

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
    let bool_cfg = SearchConfig::new_where(vec!["active:true".to_owned()], vec![sqlite_path.clone()]);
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
    let skip_cfg =
        SearchConfig::new_where(vec!["nonexistent_col:123".to_owned()], vec![sqlite_path.clone()]);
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
        assert_eq!(
            cust_rows.iter().filter(|(t, _)| t == "Invoice").count(),
            7
        );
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
            SearchEvent::Begin { format: Format::Xlsx, .. }
        )));
        assert!(evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 35, column, .. },
                ..
            } if t == "Customer" && column == "City"
        )));

        let where_cfg = SearchConfig::new_where(
            vec!["CustomerId:36".to_owned()],
            vec![chinook_xlsx],
        );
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
            let chinook_cfg = SearchConfig::new_where(
                vec!["CustomerId:36".to_owned()],
                vec![chinook_duck],
            );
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
        SearchEvent::Match { kind: MatchKind::Value { .. }, .. } | SearchEvent::Warning { .. }
    )));

    #[cfg(feature = "duckdb")]
    {
        let cfg_var_num_default = SearchConfig::new("999888", vec![duck_path.clone()]);
        let evs_var_num = collect_events(&cfg_var_num_default);
        assert!(!evs_var_num.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { kind: MatchKind::Value { .. }, .. } | SearchEvent::Warning { .. }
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
    assert!(!evs_all_j1.iter().any(|ev| matches!(ev, SearchEvent::Warning { .. })));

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
    assert!(coords_j1.contains(&("sample.sqlite".to_owned(), Some("items".to_owned()), 0, "id".to_owned(), None)));
    assert!(coords_j1.contains(&("sample.jsonl".to_owned(), None, 0, "id".to_owned(), None)));
    #[cfg(feature = "duckdb")]
    assert!(coords_j1.contains(&("sample.duckdb".to_owned(), Some("metrics".to_owned()), 0, "id".to_owned(), None)));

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
        SearchEvent::Match { kind: MatchKind::Value { .. }, .. }
    )));

    // DuckDB --where on VARIANT must not fail on LogicalTypeId::Variant
    #[cfg(feature = "duckdb")]
    {
        let cfg_where_var = SearchConfig::new_where(vec!["payload:999888".to_owned()], vec![duck_path.clone()]);
        let evs_where_var = collect_events(&cfg_where_var);
        assert!(!evs_where_var.iter().any(|ev| matches!(ev, SearchEvent::Warning { .. })));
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

fn crc32_ieee(data: &[u8]) -> u32 {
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

fn build_stored_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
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

fn build_minimal_xlsx_bytes() -> Vec<u8> {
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

fn write_minimal_xlsx(path: &Path) {
    fs::write(path, build_minimal_xlsx_bytes()).unwrap();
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
        SearchEvent::Match { kind: MatchKind::Value { .. }, .. }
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
        vec![Box::new(StringBuilder::new()), Box::new(StringBuilder::new())],
    );
    let mut map_builder = MapBuilder::new(None, StringBuilder::new(), val_builder);

    map_builder.keys().append_value("hq");
    {
        let vb = map_builder.values();
        vb.field_builder::<StringBuilder>(0).unwrap().append_value("Berlin");
        vb.field_builder::<StringBuilder>(1).unwrap().append_value("secret_raw_html");
        vb.append(true);
    }
    map_builder.append(true).unwrap();

    map_builder.keys().append_value("branch");
    {
        let vb = map_builder.values();
        vb.field_builder::<StringBuilder>(0).unwrap().append_value("Paris");
        vb.field_builder::<StringBuilder>(1).unwrap().append_value("main_office");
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
            col_evs.iter().filter(|e| matches!(e, SearchEvent::Match { .. })).count(),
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
        col_evs.iter().filter(|e| matches!(e, SearchEvent::Match { .. })).count(),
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
        multi_evs.iter().filter(|e| matches!(e, SearchEvent::Match { .. })).count(),
        2
    );
}

#[test]
fn column_path_glob_subtree_and_case_sensitivity() {
    use arrow_array::builder::{ListBuilder, StringBuilder, StructBuilder};
    use arrow_array::ArrayRef;

    let dir = tempdir().unwrap();

    // Build Parquet & Arrow IPC with `address: Struct<city, notes>`, `tags: List<Struct<name>>`, `Email: Utf8`
    let addr_fields = arrow_schema::Fields::from(vec![
        Field::new("city", DataType::Utf8, false),
        Field::new("notes", DataType::Utf8, false),
    ]);
    let mut addr_builder = StructBuilder::new(
        addr_fields.clone(),
        vec![Box::new(StringBuilder::new()), Box::new(StringBuilder::new())],
    );
    addr_builder.field_builder::<StringBuilder>(0).unwrap().append_value("Berlin");
    addr_builder.field_builder::<StringBuilder>(1).unwrap().append_value("Berlin_notes");
    addr_builder.append(true);

    let tag_fields = arrow_schema::Fields::from(vec![Field::new("name", DataType::Utf8, false)]);
    let tag_sb = StructBuilder::new(tag_fields.clone(), vec![Box::new(StringBuilder::new())]);
    let mut tags_builder = ListBuilder::new(tag_sb);
    tags_builder.values().field_builder::<StringBuilder>(0).unwrap().append_value("BerlinTag");
    tags_builder.values().append(true);
    tags_builder.append(true);

    let email_arr = StringArray::from(vec!["berlin@example.com"]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("address", DataType::Struct(addr_fields), false),
        Field::new(
            "tags",
            DataType::List(Arc::new(Field::new("item", DataType::Struct(tag_fields), true))),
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
            sub_evs.iter().filter(|e| matches!(e, SearchEvent::Match { .. })).count(),
            2
        );

        // 2. Leaf path: `-c address.city` hits only `address.city`
        let mut leaf_cfg = SearchConfig::new("Berlin", vec![path.clone()]);
        leaf_cfg.scope = SearchScope::values_only();
        leaf_cfg.columns = vec!["address.city".to_owned()];
        let leaf_evs = collect_events(&leaf_cfg);
        assert_eq!(
            leaf_evs.iter().filter(|e| matches!(e, SearchEvent::Match { .. })).count(),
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
            glob_evs.iter().filter(|e| matches!(e, SearchEvent::Match { .. })).count(),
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
        assert_eq!(summary.warnings, 1, "expected 1 warning for jsonl j={threads}");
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
        assert!(stdout.contains("\"code\":\"depth_truncated\""), "got: {stdout}");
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
        .env("DRIPGREP_PASSWORDS", "# env comment\nagile.xlsx:top:secret\n")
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

fn build_two_rg_parquet_bytes() -> Vec<u8> {
    let schema = Arc::new(Schema::new(vec![Field::new("email", DataType::Utf8, false)]));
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

fn build_sqlite_bytes() -> Vec<u8> {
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
fn build_duckdb_bytes() -> Vec<u8> {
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

fn add_tar_bytes(builder: &mut tar::Builder<Vec<u8>>, name: &str, data: &[u8]) {
    let mut header = tar::Header::new_gnu();
    header.set_size(data.len() as u64);
    header.set_mode(0o644);
    header.set_cksum();
    builder.append_data(&mut header, name, data).unwrap();
}

fn build_zip_with_options(
    entries: &[(&str, &[u8], zip::write::SimpleFileOptions)],
) -> Vec<u8> {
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

fn sorted_match_signatures(events: &[SearchEvent]) -> Vec<(PathBuf, Vec<String>, Option<String>, &'static str)> {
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
    assert!(!piped_str.contains('\x1b'), "unexpected ANSI in piped auto: {piped_str}");

    // --color always and --color ansi emit ANSI escapes even when piped
    for mode in ["always", "ansi"] {
        let out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
            .args(["--color", mode, "--heading", "Queen", csv_path.to_str().unwrap()])
            .output()
            .unwrap();
        assert!(out.status.success());
        let s = String::from_utf8(out.stdout).unwrap();
        assert!(s.contains("\x1b[35m"), "expected path color for --color {mode}: {s:?}");
        assert!(s.contains("\x1b[1;31mQueen\x1b[0m"), "expected highlighted span for --color {mode}: {s:?}");
    }

    // --color never suppresses ANSI escapes
    let never = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--color", "never", "Queen", csv_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(never.status.success());
    let never_str = String::from_utf8(never.stdout).unwrap();
    assert!(!never_str.contains('\x1b'), "unexpected ANSI for --color never: {never_str}");

    // --color always combined with --json must never emit ANSI into NDJSON
    let json_out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--color", "always", "--json", "Queen", csv_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(json_out.status.success());
    let json_str = String::from_utf8(json_out.stdout).unwrap();
    assert!(!json_str.contains('\x1b'), "ANSI leaked into --json: {json_str}");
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
    let batch_with_meta = arrow_array::RecordBatch::try_new(schema, batch.columns().to_vec()).unwrap();
    write_parquet(&pq_path, &batch_with_meta);

    let tables_cli = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args(["--json", "--scope", "tables", "Orders", xlsx_path.to_str().unwrap()])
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
        .args(["--scope", "schema", "--schema-only", "Orders", xlsx_path.to_str().unwrap()])
        .output()
        .unwrap();
    assert_eq!(conflict_cli.status.code(), Some(2));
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

fn build_anndata_sample_bytes() -> Vec<u8> {
    use hdf5_pure::{AttrValue, DeflateLevel, FileBuilder};

    let mut fb = FileBuilder::new();
    fb.set_attr("title", AttrValue::VarLenString("PBMC Atlas".to_owned()));

    fb.create_group_with("obs", |obs| {
        obs.set_attr("encoding-type", AttrValue::String("dataframe".to_owned()));
        obs.set_attr("_index", AttrValue::String("_index".to_owned()));
        obs.set_attr(
            "column-order",
            AttrValue::StringArray(vec![
                "sample_id".to_owned(),
                "cell_type".to_owned(),
                "legacy_cluster".to_owned(),
                "n_genes".to_owned(),
            ]),
        );
        obs.create_dataset("_index")
            .with_vlen_strings(&["cell_1", "cell_2", "cell_3"]);
        obs.create_dataset("sample_id")
            .with_vlen_strings(&["s1_berlin", "s2_munich", "s3_berlin"])
            .with_chunks(&[2])
            .with_deflate(DeflateLevel::try_from(6u8).unwrap());
        obs.create_dataset("n_genes")
            .with_i32_data(&[1200, 1500, 900])
            .with_chunks(&[2])
            .with_lzf();
        obs.create_group_with("cell_type", |ct| {
            ct.set_attr("encoding-type", AttrValue::String("categorical".to_owned()));
            ct.create_dataset("categories")
                .with_vlen_strings(&["T-cell", "B-cell", "NK-cell"]);
            ct.create_dataset("codes").with_i8_data(&[0, 1, -1]);
            Ok(())
        })?;
        obs.create_group_with("__categories", |lc| {
            lc.create_dataset("legacy_cluster")
                .with_strings(&["C0_alpha", "C1_beta"])?;
            Ok(())
        })?;
        obs.create_dataset("legacy_cluster")
            .with_i32_data(&[0, 1, 0]);
        Ok(())
    })
    .unwrap();

    fb.create_group_with("var", |var| {
        var.set_attr("encoding-type", AttrValue::String("dataframe".to_owned()));
        var.set_attr("_index", AttrValue::String("_index".to_owned()));
        var.create_dataset("_index")
            .with_vlen_strings(&["CD3D", "MS4A1"]);
        var.create_dataset("gene_symbol")
            .with_strings(&["CD3D_T", "MS4A1_B"])?;
        Ok(())
    })
    .unwrap();

    fb.create_dataset("X")
        .with_f32_data(&[1.5, 2.5, 3.25, 4.75, 5.5, 6.25])
        .with_shape(&[3, 2]);

    fb.create_group_with("uns", |uns| {
        uns.set_attr(
            "protocol",
            AttrValue::String("10x-v3-chemistry".to_owned()),
        );
        Ok(())
    })
    .unwrap();

    fb.create_group_with("mod", |m| {
        m.create_group_with("rna", |rna| {
            rna.create_group_with("obs", |obs| {
                obs.set_attr("encoding-type", AttrValue::String("dataframe".to_owned()));
                obs.create_dataset("_index")
                    .with_vlen_strings(&["rna_cell_1", "rna_cell_2"]);
                obs.create_dataset("assay")
                    .with_strings(&["scRNA-seq", "scRNA-seq"])?;
                Ok(())
            })?;
            Ok(())
        })?;
        Ok(())
    })
    .unwrap();

    fb.finish().unwrap()
}

fn build_compound_h5_bytes() -> Vec<u8> {
    use hdf5_pure::{CharacterSet, CompoundTypeBuilder, Datatype, FileBuilder, StringPadding};

    let dt = CompoundTypeBuilder::new()
        .i64_field("id")
        .f64_field("score")
        .field(
            "label",
            Datatype::String {
                size: 16,
                padding: StringPadding::NullPad,
                charset: CharacterSet::Utf8,
            },
        )
        .build()
        .unwrap();

    let mut raw = Vec::new();
    let rows: &[(i64, f64, &str)] = &[(101, 4.5, "alpha_hit"), (202, 9.25, "beta_miss")];
    for &(id, score, label) in rows {
        raw.extend_from_slice(&id.to_le_bytes());
        raw.extend_from_slice(&score.to_le_bytes());
        let mut buf = [0u8; 16];
        let bytes = label.as_bytes();
        buf[..bytes.len()].copy_from_slice(bytes);
        raw.extend_from_slice(&buf);
    }

    let mut fb = FileBuilder::new();
    fb.create_dataset("events")
        .with_compound_data(dt, raw, rows.len() as u64);
    fb.finish().unwrap()
}

#[test]
fn hdf5_anndata_search_schema_tables_metadata_values_and_filters() {
    let dir = tempdir().unwrap();
    let h5ad_path = dir.path().join("pbmc.h5ad");
    fs::write(&h5ad_path, build_anndata_sample_bytes()).unwrap();

    // Default value search finds categorical label, deflate string, legacy categorical, and nested mod/rna/obs
    let mut cfg = SearchConfig::new("T-cell|berlin|C1_beta|scRNA", vec![h5ad_path.clone()]);
    let evs = collect_events(&cfg);

    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 0, column, value, .. },
                ..
            } if t == "obs" && column == "cell_type" && value == "T-cell"
        )),
        "expected categorical value hit in obs.cell_type: {evs:?}"
    );
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 2, column, value, .. },
                ..
            } if t == "obs" && column == "sample_id" && value == "s3_berlin"
        )),
        "expected deflate-chunked string hit in obs.sample_id: {evs:?}"
    );
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 1, column, value, .. },
                ..
            } if t == "obs" && column == "legacy_cluster" && value == "C1_beta"
        )),
        "expected legacy __categories hit in obs.legacy_cluster: {evs:?}"
    );
    assert!(
        evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { column, value, .. },
                ..
            } if t == "mod/rna/obs" && column == "assay" && value == "scRNA-seq"
        )),
        "expected nested mod/rna/obs hit: {evs:?}"
    );

    // Dense 2D matrix X values are skipped by default unless --all-types is set
    let default_num_cfg = SearchConfig::new("4\\.75|1500", vec![h5ad_path.clone()]);
    let default_num_evs = collect_events(&default_num_cfg);
    assert!(
        !default_num_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                kind: MatchKind::Value { .. },
                ..
            }
        )),
        "numeric matrix/column values should be skipped without --all-types: {default_num_evs:?}"
    );

    let mut all_types_cfg = SearchConfig::new("4\\.75|1500", vec![h5ad_path.clone()]);
    all_types_cfg.all_types = true;
    let all_types_evs = collect_events(&all_types_cfg);
    assert!(
        all_types_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { value, .. },
                ..
            } if t == "X" && value == "4.75"
        )),
        "expected 2D matrix X hit with --all-types: {all_types_evs:?}"
    );
    assert!(
        all_types_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Value { row: 1, column, value, .. },
                ..
            } if t == "obs" && column == "n_genes" && value == "1500"
        )),
        "expected LZF-chunked i32 hit in obs.n_genes with --all-types: {all_types_evs:?}"
    );

    // Schema-only, tables-only, and metadata-only scopes
    let mut schema_cfg = SearchConfig::new("cell_type|gene_symbol", vec![h5ad_path.clone()]);
    schema_cfg.scope = SearchScope::schema_only();
    let schema_evs = collect_events(&schema_cfg);
    assert!(
        schema_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Schema { column, data_type, .. },
                ..
            } if t == "obs" && column == "cell_type" && data_type == "categorical"
        )),
        "expected schema match for obs.cell_type: {schema_evs:?}"
    );
    assert!(
        schema_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Schema { column, .. },
                ..
            } if t == "var" && column == "gene_symbol"
        )),
        "expected schema match for var.gene_symbol: {schema_evs:?}"
    );

    let mut table_cfg = SearchConfig::new("mod/rna/obs|^X$", vec![h5ad_path.clone()]);
    table_cfg.scope = SearchScope::tables_only();
    let table_evs = collect_events(&table_cfg);
    assert!(
        table_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Table { object_type, .. },
                ..
            } if t == "mod/rna/obs" && object_type == "group"
        )),
        "expected group table match for mod/rna/obs: {table_evs:?}"
    );
    assert!(
        table_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Table { object_type, .. },
                ..
            } if t == "X" && object_type == "dataset"
        )),
        "expected dataset table match for X: {table_evs:?}"
    );

    let mut meta_cfg = SearchConfig::new("PBMC Atlas|10x-v3", vec![h5ad_path.clone()]);
    meta_cfg.scope = SearchScope::metadata_only();
    let meta_evs = collect_events(&meta_cfg);
    assert!(
        meta_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: None,
                kind: MatchKind::Metadata { key, value, .. },
                ..
            } if key == "title" && value == "PBMC Atlas"
        )),
        "expected root metadata match: {meta_evs:?}"
    );
    assert!(
        meta_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Metadata { key, value, .. },
                ..
            } if t == "uns" && key == "protocol" && value == "10x-v3-chemistry"
        )),
        "expected uns group metadata match: {meta_evs:?}"
    );

    // Column filtering (-c / --icolumn)
    cfg.icolumns = vec!["CELL_TYPE".to_owned()];
    let filtered_evs = collect_events(&cfg);
    let value_cols: Vec<String> = filtered_evs
        .iter()
        .filter_map(|ev| match ev {
            SearchEvent::Match {
                kind: MatchKind::Value { column, .. },
                ..
            } => Some(column.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(value_cols, vec!["cell_type".to_owned()]);

    // Typed --where multi-predicate same-row AND + categorical/int matching
    let where_out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args([
            "--where",
            "cell_type:T-cell",
            "--where",
            "n_genes:1200",
            "--json",
            h5ad_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(where_out.status.success());
    let where_stdout = String::from_utf8(where_out.stdout).unwrap();
    assert!(where_stdout.contains("T-cell"));
    assert!(where_stdout.contains("1200"));
    assert!(!where_stdout.contains("B-cell"));

    // Typed --where zero-row skip when required column is missing or contradicts
    let zero_out = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args([
            "--where",
            "cell_type:T-cell",
            "--where",
            "n_genes:1500",
            "--json",
            h5ad_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert_eq!(zero_out.status.code(), Some(1));
    let zero_matches: Vec<Value> = String::from_utf8(zero_out.stdout)
        .unwrap()
        .lines()
        .filter_map(|l| serde_json::from_str::<Value>(l).ok())
        .filter(|v| v["type"] == "match")
        .collect();
    assert!(zero_matches.is_empty(), "expected zero hits for non-matching row AND");

    // -m limit + -j 1 vs -j 4 parity
    let mut lim_cfg = SearchConfig::new("berlin", vec![h5ad_path.clone()]);
    lim_cfg.max_count = Some(1);
    lim_cfg.threads = 1;
    let lim_j1 = collect_events(&lim_cfg);
    let j1_matches = lim_j1
        .iter()
        .filter(|ev| matches!(ev, SearchEvent::Match { .. }))
        .count();
    assert_eq!(j1_matches, 1);

    let mut full_j1 = SearchConfig::new("T-cell|berlin|CD3D", vec![h5ad_path.clone()]);
    full_j1.threads = 1;
    let mut full_j4 = full_j1.clone();
    full_j4.threads = 4;
    assert_eq!(collect_events(&full_j1).len(), collect_events(&full_j4).len());
}

#[test]
fn hdf5_compound_netcdf4_corrupt_and_zip_archive() {
    let dir = tempdir().unwrap();

    // 1. Compound dataset (.h5)
    let comp_path = dir.path().join("telemetry.h5");
    fs::write(&comp_path, build_compound_h5_bytes()).unwrap();

    let mut comp_schema = SearchConfig::new("score|label", vec![comp_path.clone()]);
    comp_schema.scope = SearchScope::schema_only();
    let comp_schema_evs = collect_events(&comp_schema);
    assert!(
        comp_schema_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                table: Some(t),
                kind: MatchKind::Schema { column, data_type, .. },
                ..
            } if t == "events" && column == "score" && data_type == "float64"
        )),
        "expected compound schema match: {comp_schema_evs:?}"
    );

    let comp_where = Command::new(env!("CARGO_BIN_EXE_dripgrep"))
        .args([
            "--where",
            "id:101",
            "--where",
            "label:alpha_hit",
            "--json",
            comp_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(comp_where.status.success());
    let comp_stdout = String::from_utf8(comp_where.stdout).unwrap();
    assert!(comp_stdout.contains("alpha_hit"));
    assert!(!comp_stdout.contains("beta_miss"));

    // 2. NetCDF-4 (HDF5 magic .nc) works while classic NetCDF-3 (CDF\x01 .nc) is cleanly skipped
    let nc4_path = dir.path().join("climate_v4.nc");
    fs::write(&nc4_path, build_anndata_sample_bytes()).unwrap();
    let nc3_path = dir.path().join("climate_v3.nc");
    fs::write(&nc3_path, b"CDF\x01\x00\x00\x00\x00classic_netcdf3_bytes").unwrap();

    let nc_evs = collect_events(&SearchConfig::new("berlin", vec![nc4_path.clone(), nc3_path]));
    assert!(
        nc_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match { path, kind: MatchKind::Value { value, .. }, .. }
                if path == &nc4_path && value == "s1_berlin"
        )),
        "expected NetCDF-4 HDF5 match: {nc_evs:?}"
    );
    assert!(
        !nc_evs
            .iter()
            .any(|ev| matches!(ev, SearchEvent::Warning { .. })),
        "classic NetCDF-3 .nc should be skipped without corrupt warning: {nc_evs:?}"
    );

    // 3. Corrupt .h5 emits non-fatal WarningCode::Corrupt
    let corrupt_path = dir.path().join("broken.h5");
    fs::write(&corrupt_path, b"not-an-hdf5-file-header").unwrap();
    let corrupt_evs = collect_events(&SearchConfig::new("anything", vec![corrupt_path]));
    assert!(
        corrupt_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Warning {
                code: Some(WarningCode::Corrupt),
                ..
            }
        )),
        "expected non-fatal WarningCode::Corrupt for broken .h5: {corrupt_evs:?}"
    );

    // 4. .h5ad inside a .zip archive (-t hdf5 / default search) preserves archive_path
    let zip_path = dir.path().join("bundle.zip");
    fs::write(
        &zip_path,
        build_stored_zip(&[("nested/experiment.h5ad", &build_anndata_sample_bytes())]),
    )
    .unwrap();
    let zip_evs = collect_events(&SearchConfig::new("T-cell|PBMC Atlas", vec![zip_path.clone()]));
    assert!(
        zip_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                path,
                archive_path,
                table: Some(t),
                kind: MatchKind::Value { value, .. },
            } if path == &zip_path
                && archive_path == &vec!["nested/experiment.h5ad".to_owned()]
                && t == "obs"
                && value == "T-cell"
        )),
        "expected archived .h5ad value match with archive_path: {zip_evs:?}"
    );
    assert!(
        zip_evs.iter().any(|ev| matches!(
            ev,
            SearchEvent::Match {
                path,
                archive_path,
                kind: MatchKind::Metadata { key, value, .. },
                ..
            } if path == &zip_path
                && archive_path == &vec!["nested/experiment.h5ad".to_owned()]
                && key == "title"
                && value == "PBMC Atlas"
        )),
        "expected archived .h5ad metadata match with archive_path: {zip_evs:?}"
    );
}

#[test]
fn binary_as_utf8_searches_valid_utf8_and_skips_invalid_across_engines() {
    use arrow_array::builder::{FixedSizeBinaryBuilder, StructBuilder};
    use arrow_array::{BinaryArray, LargeBinaryArray};
    use arrow_ipc::writer::FileWriter as IpcFileWriter;

    let dir = tempdir().unwrap();

    // 1. Parquet with Binary, LargeBinary, FixedSizeBinary(4), and nested Struct<Binary>
    let inner_fields = arrow_schema::Fields::from(vec![Field::new("blob", DataType::Binary, false)]);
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
        conn.execute(
            "CREATE TABLE items (id INTEGER, payload BLOB)",
            [],
        )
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
        let mut cfg = SearchConfig::new("needle|TAG1", vec![pq_path.clone(), ipc_path.clone(), sqlite_path.clone()]);
        cfg.all_types = all_types;
        let evs = collect_events(&cfg);
        assert!(
            !evs.iter().any(|ev| matches!(
                ev,
                SearchEvent::Match { kind: MatchKind::Value { .. }, .. }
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

    assert!(matches.iter().any(|m| m["column"] == "raw_bin" && m["value"] == "alpha_needle"));
    assert!(matches.iter().any(|m| m["column"] == "large_bin" && m["value"] == "large_needle_ok"));
    assert!(matches.iter().any(|m| m["column"] == "fixed_bin" && m["value"] == "TAG1"));
    assert!(matches.iter().any(|m| {
        m["column"] == "nested" && m["field_path"] == "blob" && m["value"] == "nested_needle"
    }));
    assert!(matches.iter().any(|m| m["column"] == "payload" && m["value"] == "ipc_needle_hit"));
    assert!(matches.iter().any(|m| m["column"] == "payload" && m["value"] == "sqlite_needle_hit"));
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
        &SearchConfig::new_where(vec!["notes:sparse_note_hit".to_owned()], vec![stats_path.clone()]),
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

    let fb_evs = collect_events(&SearchConfig::new("fallback_page_needle_target", vec![fb_path]));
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



