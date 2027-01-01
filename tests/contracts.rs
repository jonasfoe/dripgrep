mod common;
use common::*;

fn dripgrep_bin() -> &'static str {
    env!("CARGO_BIN_EXE_dripgrep")
}

#[test]
fn contract_type_list_json_schema_and_core_formats() {
    let out = Command::new(dripgrep_bin())
        .args(["--type-list", "--json"])
        .output()
        .expect("run dripgrep --type-list --json");
    assert!(
        out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&out.stderr)
    );

    let specs: Vec<Value> =
        serde_json::from_slice(&out.stdout).expect("parse --type-list --json array");
    assert!(!specs.is_empty(), "type list must be non-empty");

    let mut ids = Vec::new();
    for spec in &specs {
        let obj = spec
            .as_object()
            .expect("each format spec must be an object");
        for key in [
            "id",
            "label",
            "aliases",
            "extensions",
            "hasPlainText",
            "defaultEnabled",
        ] {
            assert!(obj.contains_key(key), "missing key '{key}' in {spec}");
        }
        assert!(obj["id"].is_string());
        assert!(obj["label"].is_string());
        assert!(obj["aliases"].is_array());
        assert!(obj["extensions"].is_array());
        assert!(obj["hasPlainText"].is_boolean());
        assert!(obj["defaultEnabled"].is_boolean());
        ids.push(obj["id"].as_str().unwrap().to_owned());
    }

    for required in [
        "parquet",
        "arrow_ipc",
        "csv",
        "tsv",
        "jsonl",
        "json",
        "sqlite",
        "xlsx",
        "hdf5",
    ] {
        assert!(
            ids.iter().any(|id| id == required),
            "missing required format id '{required}' in {ids:?}"
        );
    }
    #[cfg(feature = "duckdb")]
    assert!(
        ids.iter().any(|id| id == "duckdb"),
        "missing duckdb format id when duckdb feature is enabled"
    );
}

#[test]
fn contract_ndjson_event_schema_for_parquet_csv_zip_and_warning() {
    let dir = tempdir().unwrap();
    let pq_path = dir.path().join("sample.parquet");
    let csv_path = dir.path().join("users.csv");
    let zip_path = dir.path().join("bundle.zip");

    write_parquet(&pq_path, &build_fixture_batch());
    fs::write(
        &csv_path,
        "id,name,note\n1,alice,hello_contract\n2,bob,world\n",
    )
    .unwrap();
    let zip_bytes = build_stored_zip(&[(
        "nested/events.jsonl",
        b"{\"meta\":{\"msg\":\"hello_contract\"}}\n",
    )]);
    fs::write(&zip_path, zip_bytes).unwrap();
    let corrupt_path = dir.path().join("corrupt.parquet");
    fs::write(&corrupt_path, b"not a valid parquet file").unwrap();

    let out = Command::new(dripgrep_bin())
        .args(["--json", "--stats", "-z", "hello_contract"])
        .arg(dir.path())
        .output()
        .expect("run dripgrep --json");

    let stdout = String::from_utf8(out.stdout).expect("utf8 stdout");
    let events: Vec<Value> = stdout
        .lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).expect("valid NDJSON event"))
        .collect();

    let mut saw_begin = false;
    let mut saw_csv_match = false;
    let mut saw_zip_nested_match = false;
    let mut saw_warning = false;
    let mut saw_end = false;
    let mut saw_summary = false;

    for ev in &events {
        let obj = ev.as_object().expect("event must be JSON object");
        match obj.get("type").and_then(Value::as_str) {
            Some("begin") => {
                saw_begin = true;
                assert!(obj["path"].is_string(), "begin.path must be string: {ev}");
                assert!(
                    obj["format"].is_string(),
                    "begin.format must be string: {ev}"
                );
            }
            Some("match") => {
                assert!(obj["path"].is_string(), "match.path: {ev}");
                let kind = obj["kind"].as_str().expect("match.kind string");
                if kind == "value" {
                    assert!(obj["column"].is_string(), "value match.column: {ev}");
                    assert!(obj["row"].is_u64(), "value match.row: {ev}");
                    assert!(obj["value"].is_string(), "value match.value: {ev}");
                    let spans = obj["spans"].as_array().expect("value match.spans array");
                    assert!(!spans.is_empty(), "spans non-empty: {ev}");
                    for sp in spans {
                        assert!(sp["start"].is_u64() && sp["end"].is_u64());
                    }
                    if obj["path"].as_str().unwrap().ends_with("users.csv") {
                        saw_csv_match = true;
                    }
                    if let Some(ap) = obj.get("archive_path") {
                        assert!(ap.is_array(), "archive_path must be array: {ev}");
                        if obj.get("column").and_then(Value::as_str) == Some("meta")
                            && obj.get("field_path").and_then(Value::as_str) == Some("msg")
                        {
                            saw_zip_nested_match = true;
                        }
                    }
                }
            }
            Some("warning") => {
                saw_warning = true;
                assert!(obj["path"].is_string(), "warning.path: {ev}");
                assert!(obj["message"].is_string(), "warning.message: {ev}");
                if let Some(code) = obj.get("code") {
                    assert!(code.is_string(), "warning.code must be string: {ev}");
                }
            }
            Some("end") => {
                saw_end = true;
                assert!(obj["path"].is_string(), "end.path: {ev}");
                let stats = obj["stats"].as_object().expect("end.stats object");
                for key in [
                    "schema_matches",
                    "value_matches",
                    "metadata_matches",
                    "rows_scanned",
                    "columns_scanned",
                ] {
                    assert!(stats.contains_key(key), "missing end.stats.{key}: {ev}");
                }
            }
            Some("summary") => {
                saw_summary = true;
                for key in [
                    "files_scanned",
                    "matches",
                    "rows_scanned",
                    "warnings",
                    "scanned_by_format",
                    "skipped",
                ] {
                    assert!(obj.contains_key(key), "missing summary.{key}: {ev}");
                }
            }
            other => panic!("unexpected event type: {other:?} in {ev}"),
        }
    }

    assert!(saw_begin, "expected begin event");
    assert!(saw_csv_match, "expected CSV value match");
    assert!(
        saw_zip_nested_match,
        "expected nested ZIP JSONL match with archive_path & field_path"
    );
    assert!(saw_warning, "expected warning event for missing path");
    assert!(saw_end, "expected end event");
    assert!(saw_summary, "expected summary event");
}
