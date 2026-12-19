mod common;

use std::io::{Cursor, Write};

use common::*;
use dripgrep::mcp::run_mcp_server;
use serde_json::json;

fn build_mcp_fixture() -> (tempfile::TempDir, tempfile::TempDir) {
    let ws = tempdir().expect("workspace tempdir");
    let outside = tempdir().expect("outside tempdir");

    write_parquet(&ws.path().join("users.parquet"), &build_fixture_batch());

    let long_note = "x".repeat(800);
    fs::write(
        ws.path().join("notes.csv"),
        format!("id,tag,body\n1,alpha,hello world\n2,beta,findme {long_note}\n"),
    )
    .expect("write csv");

    let conn = rusqlite::Connection::open(ws.path().join("store.sqlite")).expect("open sqlite");
    conn.execute_batch(
        "CREATE TABLE orders (order_id INTEGER PRIMARY KEY, user_id INTEGER, status TEXT);
         INSERT INTO orders VALUES (10, 101, 'failed'), (11, 102, 'ok');",
    )
    .expect("seed sqlite");

    // Corrupt parquet to verify warning surfacing
    fs::write(ws.path().join("broken.parquet"), b"not a parquet file").expect("write corrupt");

    // Outside file for traversal / symlink escape tests
    fs::write(outside.path().join("secret.csv"), "k,v\nsecret,123\n").expect("write secret");

    #[cfg(unix)]
    std::os::unix::fs::symlink(
        outside.path().join("secret.csv"),
        ws.path().join("escape_link.csv"),
    )
    .expect("create escape symlink");

    (ws, outside)
}

fn send_requests(roots: Vec<PathBuf>, requests: &[String]) -> Vec<Value> {
    let mut input = String::new();
    for line in requests {
        input.push_str(line);
        input.push('\n');
    }
    let mut out = Vec::new();
    run_mcp_server(roots, Cursor::new(input.into_bytes()), &mut out).expect("mcp loop succeeds");
    String::from_utf8(out)
        .expect("utf8 output")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid json-rpc response"))
        .collect()
}

#[test]
fn mcp_lifecycle_tools_and_error_codes() {
    let (ws, _outside) = build_mcp_fixture();
    let reqs = vec![
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-03-26", "capabilities": {} }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        })
        .to_string(),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "ping" }).to_string(),
        json!({ "jsonrpc": "2.0", "id": 3, "method": "tools/list" }).to_string(),
        json!({ "jsonrpc": "2.0", "id": 4, "method": "unknown/method" }).to_string(),
        "{not valid json".to_owned(),
        json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "does_not_exist", "arguments": {} }
        })
        .to_string(),
    ];

    let resps = send_requests(vec![ws.path().to_path_buf()], &reqs);
    // Notification produces no response -> 6 responses for 7 lines
    assert_eq!(resps.len(), 6);

    assert_eq!(resps[0]["id"], 1);
    assert_eq!(resps[0]["result"]["protocolVersion"], "2025-03-26");
    assert_eq!(resps[0]["result"]["serverInfo"]["name"], "dripgrep");
    assert!(
        resps[0]["result"]["instructions"]
            .as_str()
            .is_some_and(|s| s.contains("catalog"))
    );

    assert_eq!(resps[1]["id"], 2);
    assert_eq!(resps[1]["result"], json!({}));

    assert_eq!(resps[2]["id"], 3);
    let tools = resps[2]["result"]["tools"].as_array().expect("tools array");
    let names: Vec<&str> = tools.iter().filter_map(|t| t["name"].as_str()).collect();
    assert_eq!(names, vec!["catalog", "search", "where"]);
    for tool in tools {
        assert_eq!(tool["annotations"]["readOnlyHint"], true);
        assert_eq!(tool["annotations"]["destructiveHint"], false);
        assert_eq!(tool["annotations"]["openWorldHint"], false);
    }

    assert_eq!(resps[3]["id"], 4);
    assert_eq!(resps[3]["error"]["code"], -32601);

    assert_eq!(resps[4]["id"], Value::Null);
    assert_eq!(resps[4]["error"]["code"], -32700);

    assert_eq!(resps[5]["id"], 5);
    assert_eq!(resps[5]["error"]["code"], -32602);
}

#[test]
fn mcp_catalog_search_where_and_confinement() {
    let (ws, outside) = build_mcp_fixture();
    let outside_secret = outside.path().join("secret.csv");
    let traversal = format!(
        "../{}/secret.csv",
        outside.path().file_name().unwrap().to_string_lossy()
    );

    let reqs = vec![
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "catalog",
                "arguments": { "max_columns_per_table": 2 }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "search",
                "arguments": { "pattern": "findme", "paths": ["notes.csv"] }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "where",
                "arguments": { "clauses": ["user_id:101", "status:failed"] }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "search",
                "arguments": { "pattern": "secret", "paths": [outside_secret] }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "search",
                "arguments": { "pattern": "secret", "paths": [traversal] }
            }
        })
        .to_string(),
        #[cfg(unix)]
        json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": {
                "name": "search",
                "arguments": { "pattern": "secret", "paths": ["escape_link.csv"] }
            }
        })
        .to_string(),
    ];

    let resps = send_requests(vec![ws.path().to_path_buf()], &reqs);

    // 1. catalog
    assert_eq!(resps[0]["result"]["isError"], false);
    let cat_text = resps[0]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(cat_text.contains("users.parquet:[parquet,"));
    assert!(cat_text.contains("4 rows]:"));
    assert!(cat_text.contains("... (+4 more)"));
    assert!(cat_text.contains("store.sqlite:orders:[table, sqlite,"));
    assert!(cat_text.contains("Warnings:"));
    assert!(cat_text.contains("broken.parquet"));
    // Relative paths only (no absolute tempdir path leaked in normal entries)
    assert!(!cat_text.contains(&ws.path().display().to_string()));

    // 2. search truncates long cell values
    assert_eq!(resps[1]["result"]["isError"], false);
    let search_text = resps[1]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(search_text.contains("notes.csv:1:body: findme"));
    assert!(search_text.contains('…'));
    assert!(search_text.len() < 600);

    // 3. where
    assert_eq!(resps[2]["result"]["isError"], false);
    let where_text = resps[2]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(where_text.contains("store.sqlite:orders:0:user_id: 101"));
    assert!(where_text.contains("store.sqlite:orders:0:status: failed"));

    // 4. absolute outside path rejected
    assert_eq!(resps[3]["result"]["isError"], true);
    assert!(
        resps[3]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("outside allowed MCP workspace root")
    );

    // 5. traversal path rejected
    assert_eq!(resps[4]["result"]["isError"], true);
    assert!(
        resps[4]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("outside allowed MCP workspace root")
    );

    // 6. symlink escape rejected
    #[cfg(unix)]
    {
        assert_eq!(resps[5]["result"]["isError"], true);
        assert!(
            resps[5]["result"]["content"][0]["text"]
                .as_str()
                .unwrap()
                .contains("outside allowed MCP workspace root")
        );
    }
}

#[test]
fn mcp_cli_subprocess_smoke_test() {
    let (ws, _outside) = build_mcp_fixture();
    let bin = env!("CARGO_BIN_EXE_dripgrep");
    let mut child = Command::new(bin)
        .args(["--mcp", "--mcp-root"])
        .arg(ws.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dripgrep --mcp");

    {
        let stdin = child.stdin.as_mut().expect("child stdin");
        writeln!(
            stdin,
            "{}",
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "initialize",
                "params": { "protocolVersion": "2025-03-26", "capabilities": {} }
            })
        )
        .unwrap();
        writeln!(
            stdin,
            "{}",
            json!({
                "jsonrpc": "2.0",
                "id": 2,
                "method": "tools/call",
                "params": { "name": "catalog", "arguments": { "tables_only": true } }
            })
        )
        .unwrap();
    }

    let output = child.wait_with_output().expect("wait for mcp child");
    assert!(output.status.success(), "stderr: {}", String::from_utf8_lossy(&output.stderr));
    let lines: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["result"]["serverInfo"]["name"], "dripgrep");
    let text = lines[1]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("users.parquet:[parquet,"));
    assert!(!text.contains("email (Utf8)"));
}
