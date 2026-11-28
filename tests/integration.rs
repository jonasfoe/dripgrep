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

use dripgrep::format::SearchScope;
use dripgrep::matcher::MatcherOptions;
use dripgrep::model::{Format, MatchKind, SearchEvent};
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
    cfg.scope = SearchScope {
        schema: false,
        values: true,
    };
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
    cfg.scope = SearchScope {
        schema: false,
        values: true,
    };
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
    cfg.scope = SearchScope {
        schema: true,
        values: false,
    };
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
            .any(|ev| matches!(ev, SearchEvent::Warning { .. }))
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
