mod common;

use std::io::{Cursor, Write};

use common::*;
use dripgrep::mcp::{McpRootPolicy, run_mcp_server, run_mcp_server_with_policy};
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
    assert_eq!(names, vec!["catalog", "head", "search", "where"]);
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
    let notes_pos = cat_text.find("notes.csv [csv,").unwrap();
    let sqlite_pos = cat_text.find("store.sqlite [sqlite,").unwrap();
    let parquet_pos = cat_text.find("users.parquet [parquet,").unwrap();
    assert!(notes_pos < sqlite_pos && sqlite_pos < parquet_pos);
    assert!(cat_text.contains("4 rows]"));
    assert!(cat_text.contains("... (+4 more)"));
    assert!(cat_text.contains("  [table] orders:"));
    assert!(cat_text.contains("Warnings:"));
    assert!(cat_text.contains("broken.parquet"));
    // Relative paths only (no absolute tempdir path leaked in normal entries)
    assert!(!cat_text.contains(&ws.path().display().to_string()));

    // 2. search truncates long cell values
    assert_eq!(resps[1]["result"]["isError"], false);
    let search_text = resps[1]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(search_text.contains("notes.csv\n  row 1: body=findme"));
    assert!(search_text.contains('…'));
    assert!(search_text.len() < 600);

    // 3. where
    assert_eq!(resps[2]["result"]["isError"], false);
    let where_text = resps[2]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        where_text.starts_with("store.sqlite\n  orders:\n    row 0: user_id=101 | status=failed")
    );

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
    assert!(
        output.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let lines: Vec<Value> = String::from_utf8(output.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(lines.len(), 2);
    assert_eq!(lines[0]["result"]["serverInfo"]["name"], "dripgrep");
    let text = lines[1]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text.contains("users.parquet [parquet,"));
    assert!(!text.contains("email (Utf8)"));
}

#[test]
fn mcp_output_is_sorted_grouped_and_row_merged() {
    let ws = tempdir().expect("workspace tempdir");

    fs::write(
        ws.path().join("z_events.csv"),
        "event,status\nlogin,ok\ncheckout,failed\n",
    )
    .unwrap();
    fs::write(
        ws.path().join("a_alerts.csv"),
        "code,msg\nE1,status check failed\n",
    )
    .unwrap();

    let conn = rusqlite::Connection::open(ws.path().join("m_app.sqlite")).expect("open sqlite");
    conn.execute_batch(
        "CREATE TABLE payments (payment_id INTEGER PRIMARY KEY, status TEXT, note TEXT);
         INSERT INTO payments VALUES (1, 'failed', 'status failed on retry');
         CREATE TABLE refunds (refund_id INTEGER PRIMARY KEY, status TEXT, note TEXT);
         INSERT INTO refunds VALUES (9, 'failed', 'ok');",
    )
    .expect("seed sqlite");

    let reqs = vec![
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "catalog", "arguments": {} }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "status|failed|payments" } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "where", "arguments": { "clauses": ["status:failed", "note:*retry*"] } }
        })
        .to_string(),
    ];

    let resps = send_requests(vec![ws.path().to_path_buf()], &reqs);

    // catalog is sorted by path and groups multi-table sqlite under one header
    let cat = resps[0]["result"]["content"][0]["text"].as_str().unwrap();
    let a_pos = cat.find("a_alerts.csv [csv,").unwrap();
    let m_pos = cat.find("m_app.sqlite [sqlite,").unwrap();
    let z_pos = cat.find("z_events.csv [csv,").unwrap();
    assert!(a_pos < m_pos && m_pos < z_pos);
    assert_eq!(cat.matches("m_app.sqlite [sqlite,").count(), 1);
    assert!(cat.contains("  [table] payments:"));
    assert!(cat.contains("  [table] refunds:"));

    // search is sorted, grouped by file/table, places [table] and [schema] before values, and merges same-row hits
    let search = resps[1]["result"]["content"][0]["text"].as_str().unwrap();
    assert_eq!(
        search,
        "\
a_alerts.csv
  row 0: msg=status check failed

m_app.sqlite
  [table] payments
  payments:
    [schema] status (TEXT)
    row 0: status=failed | note=status failed on retry
  refunds:
    [schema] status (TEXT)
    row 0: status=failed

z_events.csv
  [schema] status (Utf8)
  row 1: status=failed
[scanned 3 files (2 csv, 1 sqlite)]"
    );

    // where merges matching columns on the same row
    let where_out = resps[2]["result"]["content"][0]["text"].as_str().unwrap();
    assert_eq!(
        where_out,
        "m_app.sqlite\n  payments:\n    row 0: status=failed | note=status failed on retry\n[scanned 3 files (2 csv, 1 sqlite)]"
    );

    // tables filter works across catalog, search, and where (excluding refunds and CSVs)
    let table_reqs = vec![
        json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": { "name": "catalog", "arguments": { "tables": ["payments"] } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 11,
            "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "status|failed", "tables": ["payments"] } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 12,
            "method": "tools/call",
            "params": { "name": "where", "arguments": { "clauses": ["status:failed"], "tables": ["payments"] } }
        })
        .to_string(),
    ];
    let tbl_resps = send_requests(vec![ws.path().to_path_buf()], &table_reqs);
    let t_cat = tbl_resps[0]["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(t_cat.contains("payments"));
    assert!(!t_cat.contains("refunds"));
    assert!(!t_cat.contains("a_alerts.csv"));
    let t_search = tbl_resps[1]["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert!(t_search.contains("payments:"));
    assert!(!t_search.contains("refunds"));
    assert!(!t_search.contains("z_events.csv"));
    let t_where = tbl_resps[2]["result"]["content"][0]["text"]
        .as_str()
        .unwrap();
    assert_eq!(
        t_where,
        "m_app.sqlite\n  payments:\n    row 0: status=failed\n[scanned 3 files (2 csv, 1 sqlite)]"
    );
}

#[test]
fn mcp_head_tool_filters_caps_and_confinement() {
    let (ws, outside) = build_mcp_fixture();
    let outside_secret = outside.path().join("secret.csv");

    let reqs = vec![
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "head",
                "arguments": {
                    "paths": ["notes.csv", "users.parquet"],
                    "limit": 2,
                    "max_columns": 2
                }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "head",
                "arguments": {
                    "paths": ["store.sqlite"],
                    "tables": ["order*"],
                    "columns": ["order_id", "status"],
                    "limit": 1
                }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "head",
                "arguments": { "paths": [outside_secret] }
            }
        })
        .to_string(),
    ];

    let resps = send_requests(vec![ws.path().to_path_buf()], &reqs);

    // 1. sorted notes.csv + users.parquet with limit + max_columns cap + cell truncation
    assert_eq!(resps[0]["result"]["isError"], false);
    let text = resps[0]["result"]["content"][0]["text"].as_str().unwrap();
    let notes_pos = text.find("notes.csv (2 rows; +1 more cols)").unwrap();
    let pq_pos = text
        .find("users.parquet (showing 2 of 4 rows; +4 more cols)")
        .unwrap();
    assert!(notes_pos < pq_pos);
    assert!(text.contains("id\ttag\n  1\talpha\n  2\tbeta"));
    assert!(text.contains("id\tscore\n  101\t1.5\n  102\t2.5"));

    // 2. sqlite table + column filter + limit
    assert_eq!(resps[1]["result"]["isError"], false);
    let sq = resps[1]["result"]["content"][0]["text"].as_str().unwrap();
    assert_eq!(
        sq,
        "store.sqlite\n  orders (first 1+ rows):\n    order_id\tstatus\n    10\tfailed\n[scanned 1 file (1 sqlite)]"
    );

    // 3. confinement rejects outside path
    assert_eq!(resps[2]["result"]["isError"], true);
    assert!(
        resps[2]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("outside allowed MCP workspace root")
    );
}

fn path_to_file_uri(path: &std::path::Path) -> String {
    let s = path.to_string_lossy().replace('\\', "/");
    if s.starts_with('/') {
        format!("file://{s}")
    } else {
        format!("file:///{s}")
    }
}

struct InteractiveMcpClient {
    tx: std::sync::mpsc::Sender<String>,
    rx: std::sync::mpsc::Receiver<Value>,
    handle: Option<std::thread::JoinHandle<()>>,
}

struct ChanBufRead(std::sync::mpsc::Receiver<String>);

impl std::io::Read for ChanBufRead {
    fn read(&mut self, _buf: &mut [u8]) -> std::io::Result<usize> {
        Ok(0)
    }
}

impl std::io::BufRead for ChanBufRead {
    fn fill_buf(&mut self) -> std::io::Result<&[u8]> {
        Ok(&[])
    }
    fn consume(&mut self, _amt: usize) {}
    fn read_line(&mut self, buf: &mut String) -> std::io::Result<usize> {
        match self.0.recv() {
            Ok(mut line) => {
                if !line.ends_with('\n') {
                    line.push('\n');
                }
                let n = line.len();
                buf.push_str(&line);
                Ok(n)
            }
            Err(_) => Ok(0),
        }
    }
}

struct ChanLineWriter {
    tx: std::sync::mpsc::Sender<Value>,
    pending: Vec<u8>,
}

impl Write for ChanLineWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.pending.extend_from_slice(buf);
        while let Some(pos) = self.pending.iter().position(|&b| b == b'\n') {
            let line = self.pending.drain(..=pos).collect::<Vec<_>>();
            let val: Value = serde_json::from_slice(&line)
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;
            let _ = self.tx.send(val);
        }
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl InteractiveMcpClient {
    fn spawn(policy: McpRootPolicy) -> Self {
        let (in_tx, in_rx) = std::sync::mpsc::channel::<String>();
        let (out_tx, out_rx) = std::sync::mpsc::channel::<Value>();
        let handle = std::thread::spawn(move || {
            let reader = ChanBufRead(in_rx);
            let writer = ChanLineWriter {
                tx: out_tx,
                pending: Vec::new(),
            };
            run_mcp_server_with_policy(policy, reader, writer).expect("mcp loop succeeds");
        });
        Self {
            tx: in_tx,
            rx: out_rx,
            handle: Some(handle),
        }
    }

    fn send(&self, msg: Value) {
        self.tx.send(msg.to_string()).expect("send message");
    }

    fn recv(&self) -> Value {
        self.rx
            .recv_timeout(std::time::Duration::from_secs(5))
            .expect("receive message")
    }

    fn close(mut self) {
        drop(self.tx);
        if let Some(h) = self.handle.take() {
            h.join().expect("server thread exits cleanly");
        }
    }
}

#[test]
fn mcp_dynamic_roots_list_and_refresh() {
    let fallback = tempdir().expect("fallback tempdir");
    let root_a = tempdir().expect("root_a tempdir");
    let root_b = tempdir().expect("root_b tempdir");

    fs::write(fallback.path().join("fallback.csv"), "k,v\nfb,0\n").unwrap();
    fs::write(root_a.path().join("alpha.csv"), "k,v\nalpha_hit,1\n").unwrap();
    fs::write(root_b.path().join("beta.csv"), "k,v\nbeta_hit,2\n").unwrap();

    let client = InteractiveMcpClient::spawn(McpRootPolicy::Dynamic {
        fallback_cwd: fallback.path().to_path_buf(),
    });

    client.send(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "protocolVersion": "2025-03-26",
            "capabilities": { "roots": { "listChanged": true } }
        }
    }));
    let init_resp = client.recv();
    assert_eq!(init_resp["id"], 1);

    client.send(json!({
        "jsonrpc": "2.0",
        "method": "notifications/initialized"
    }));
    let roots_req = client.recv();
    assert_eq!(roots_req["method"], "roots/list");
    let roots_req_id = roots_req["id"].clone();

    client.send(json!({
        "jsonrpc": "2.0",
        "id": roots_req_id,
        "result": {
            "roots": [{ "uri": path_to_file_uri(root_a.path()), "name": "A" }]
        }
    }));

    // Catalog sees root_a only, not fallback.
    client.send(json!({
        "jsonrpc": "2.0",
        "id": 2,
        "method": "tools/call",
        "params": { "name": "catalog", "arguments": { "tables_only": true } }
    }));
    let cat_a = client.recv();
    let text_a = cat_a["result"]["content"][0]["text"].as_str().unwrap();
    assert!(text_a.contains("alpha.csv"));
    assert!(!text_a.contains("fallback.csv"));

    // Accessing root_b before refresh is rejected.
    client.send(json!({
        "jsonrpc": "2.0",
        "id": 3,
        "method": "tools/call",
        "params": {
            "name": "search",
            "arguments": { "pattern": "beta_hit", "paths": [root_b.path().to_string_lossy()] }
        }
    }));
    let denied = client.recv();
    assert_eq!(denied["result"]["isError"], true);
    assert!(
        denied["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("outside allowed MCP workspace root")
    );

    // Refresh roots -> root_b.
    client.send(json!({
        "jsonrpc": "2.0",
        "method": "notifications/roots/list_changed"
    }));
    let roots_req_2 = client.recv();
    assert_eq!(roots_req_2["method"], "roots/list");
    client.send(json!({
        "jsonrpc": "2.0",
        "id": roots_req_2["id"],
        "result": {
            "roots": [{ "uri": path_to_file_uri(root_b.path()), "name": "B" }]
        }
    }));

    client.send(json!({
        "jsonrpc": "2.0",
        "id": 4,
        "method": "tools/call",
        "params": { "name": "search", "arguments": { "pattern": "beta_hit" } }
    }));
    let search_b = client.recv();
    assert_eq!(search_b["result"]["isError"], false);
    assert!(
        search_b["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("beta_hit")
    );

    // Empty roots returns a clear tool error.
    client.send(json!({
        "jsonrpc": "2.0",
        "method": "notifications/roots/list_changed"
    }));
    let roots_req_3 = client.recv();
    client.send(json!({
        "jsonrpc": "2.0",
        "id": roots_req_3["id"],
        "result": { "roots": [] }
    }));
    client.send(json!({
        "jsonrpc": "2.0",
        "id": 5,
        "method": "tools/call",
        "params": { "name": "catalog", "arguments": {} }
    }));
    let empty_err = client.recv();
    assert_eq!(empty_err["result"]["isError"], true);
    assert!(
        empty_err["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("No workspace roots")
    );

    client.close();
}

#[test]
fn mcp_pinned_mode_ignores_client_roots_capability() {
    let pinned = tempdir().expect("pinned tempdir");
    fs::write(pinned.path().join("pinned.csv"), "k,v\npinned_val,1\n").unwrap();

    let reqs = vec![
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": { "roots": { "listChanged": true } }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "catalog", "arguments": { "tables_only": true } }
        })
        .to_string(),
    ];

    let resps = send_requests(vec![pinned.path().to_path_buf()], &reqs);
    assert_eq!(resps.len(), 2);
    assert_eq!(resps[0]["id"], 1);
    assert_eq!(resps[1]["id"], 2);
    assert!(
        resps[1]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("pinned.csv")
    );
}

#[test]
fn mcp_dynamic_mode_without_client_roots_uses_fallback_cwd() {
    let fallback = tempdir().expect("fallback tempdir");
    fs::write(fallback.path().join("fallback.csv"), "k,v\nfb_val,1\n").unwrap();

    let mut input = String::new();
    for msg in [
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": { "protocolVersion": "2025-03-26", "capabilities": {} }
        }),
        json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "catalog", "arguments": { "tables_only": true } }
        }),
    ] {
        input.push_str(&msg.to_string());
        input.push('\n');
    }

    let mut out = Vec::new();
    run_mcp_server_with_policy(
        McpRootPolicy::Dynamic {
            fallback_cwd: fallback.path().to_path_buf(),
        },
        Cursor::new(input.into_bytes()),
        &mut out,
    )
    .expect("mcp loop succeeds");

    let resps: Vec<Value> = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(resps.len(), 2);
    assert_eq!(resps[0]["id"], 1);
    assert_eq!(resps[1]["id"], 2);
    assert!(
        resps[1]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("fallback.csv")
    );
}

#[test]
fn mcp_schema_clarifications_and_self_correcting_hints() {
    let (ws, _outside) = build_mcp_fixture();
    let reqs = vec![
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }).to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "head",
                "arguments": { "paths": ["notes.csv"], "tables": ["notes"] }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "catalog",
                "arguments": { "paths": ["notes.csv"], "tables": ["notes"] }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": {
                "name": "search",
                "arguments": { "paths": ["notes.csv"], "pattern": "alpha", "tables": ["notes"] }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": {
                "name": "head",
                "arguments": { "paths": ["archives/data.zip!/member.csv"] }
            }
        })
        .to_string(),
    ];

    let resps = send_requests(vec![ws.path().to_path_buf()], &reqs);
    assert_eq!(resps.len(), 5);

    // 1. tools/list documents multi-table-only `tables` and virtual `archive!/member` `paths`
    let tools = resps[0]["result"]["tools"].as_array().expect("tools array");
    for tool in tools {
        let props = &tool["inputSchema"]["properties"];
        let paths_desc = props["paths"]["description"].as_str().unwrap();
        assert!(
            paths_desc.contains("archive!/member"),
            "{} paths description missing archive!/member note",
            tool["name"]
        );
        let tables_desc = props["tables"]["description"].as_str().unwrap();
        assert!(
            tables_desc.contains("multi-table containers"),
            "{} tables description missing multi-table caveat",
            tool["name"]
        );
    }

    // 2-4. empty results with `tables` active emit self-correcting hint
    for (idx, resp) in resps.iter().enumerate().take(4).skip(1) {
        assert_eq!(resp["result"]["isError"], false);
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            text.contains("multi-table containers"),
            "response {idx} missing table filter hint: {text}"
        );
    }

    // 5. virtual archive!/member path resolves cleanly (missing member -> warning, not rejection)
    assert_eq!(resps[4]["result"]["isError"], true);
    let err_text = resps[4]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        err_text.contains("could not be resolved"),
        "unexpected error: {err_text}"
    );
}

#[test]
fn mcp_virtual_archive_member_paths_and_confinement() {
    let ws = tempdir().expect("workspace tempdir");
    let outside = tempdir().expect("outside tempdir");

    // Build Deflate .zip inside workspace with target + sibling
    let zip_path = ws.path().join("bundle.zip");
    {
        let mut cursor = Cursor::new(Vec::new());
        let mut zw = zip::ZipWriter::new(&mut cursor);
        let deflated = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Deflated);
        zw.start_file("target.csv", deflated).unwrap();
        zw.write_all(b"id,city\n1,Berlin\n").unwrap();
        zw.start_file("sibling.csv", deflated).unwrap();
        zw.write_all(b"id,city\n2,Berlin sibling\n").unwrap();
        zw.finish().unwrap();
        fs::write(&zip_path, cursor.into_inner()).unwrap();
    }

    // Build nested outer.tar!/inner.zip!/deep.csv
    let inner_zip = build_stored_zip(&[
        ("deep.csv", b"id,city\n9,Berlin deep\n"),
        ("other.csv", b"id,city\n10,Berlin other\n"),
    ]);
    let outer_tar = ws.path().join("outer.tar");
    {
        let mut builder = tar::Builder::new(Vec::new());
        add_tar_bytes(&mut builder, "inner.zip", &inner_zip);
        add_tar_bytes(&mut builder, "outer_skip.csv", b"id,city\n11,Berlin skip\n");
        fs::write(&outer_tar, builder.into_inner().unwrap()).unwrap();
    }

    // Build outside archive + symlink escape inside workspace
    let outside_zip = outside.path().join("secret.zip");
    fs::write(
        &outside_zip,
        build_stored_zip(&[("secret.csv", b"k,v\nsecret,1\n")]),
    )
    .unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(&outside_zip, ws.path().join("link_escape.zip")).unwrap();

    let traversal_arch = format!(
        "../{}/secret.zip!/secret.csv",
        outside.path().file_name().unwrap().to_string_lossy()
    );

    let reqs = vec![
        json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": "catalog", "arguments": { "paths": ["bundle.zip!/target.csv"] } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": { "name": "head", "arguments": { "paths": ["bundle.zip!/target.csv"] } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "Berlin", "paths": ["bundle.zip!/target.csv"] } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 4, "method": "tools/call",
            "params": { "name": "where", "arguments": { "clauses": ["id:1"], "paths": ["bundle.zip!/target.csv"] } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 5, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "Berlin", "paths": ["outer.tar!/inner.zip!/deep.csv"] } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 6, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "Berlin", "paths": ["bundle.zip!/missing.csv"] } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "secret", "paths": [format!("{}!/secret.csv", outside_zip.display())] } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 8, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "secret", "paths": [traversal_arch] } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 9, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "Berlin", "paths": ["bundle.zip!/../escape.csv"] } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 10, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "Berlin", "paths": ["bundle.zip!/"] } }
        })
        .to_string(),
        #[cfg(unix)]
        json!({
            "jsonrpc": "2.0", "id": 11, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "secret", "paths": ["link_escape.zip!/secret.csv"] } }
        })
        .to_string(),
    ];

    let resps = send_requests(vec![ws.path().to_path_buf()], &reqs);

    // 1-4. catalog, head, search, where on Deflate archive without search_zip: true, zero sibling leakage
    for (idx, resp) in resps.iter().enumerate().take(4) {
        assert_eq!(resp["result"]["isError"], false, "resp {idx}: {resp}");
        let text = resp["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            text.contains("bundle.zip!/target.csv"),
            "resp {idx}: {text}"
        );
        assert!(
            !text.contains("sibling.csv"),
            "resp {idx} leaked sibling: {text}"
        );
    }

    // 5. nested outer.tar!/inner.zip!/deep.csv
    assert_eq!(resps[4]["result"]["isError"], false);
    let nested_txt = resps[4]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(nested_txt.contains("outer.tar!/inner.zip!/deep.csv"));
    assert!(!nested_txt.contains("other.csv"));
    assert!(!nested_txt.contains("outer_skip.csv"));

    // 6. missing member emits warning
    assert_eq!(resps[5]["result"]["isError"], false);
    let miss_txt = resps[5]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        miss_txt.contains("archive member not found"),
        "miss: {miss_txt}"
    );

    // 7-8. outside absolute and traversal archive paths rejected
    for idx in [6, 7] {
        assert_eq!(resps[idx]["result"]["isError"], true);
        let t = resps[idx]["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            t.contains("outside allowed MCP workspace root"),
            "resp {idx}: {t}"
        );
    }

    // 9-10. `..` and empty member segments rejected
    for idx in [8, 9] {
        assert_eq!(resps[idx]["result"]["isError"], true);
        let t = resps[idx]["result"]["content"][0]["text"].as_str().unwrap();
        assert!(t.contains("invalid archive member path"), "resp {idx}: {t}");
    }

    // 11. symlink escape archive rejected
    #[cfg(unix)]
    {
        assert_eq!(resps[10]["result"]["isError"], true);
        let t = resps[10]["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            t.contains("outside allowed MCP workspace root"),
            "symlink: {t}"
        );
    }
}

#[test]
fn mcp_output_mode_files_and_count_and_instructions() {
    let ws = tempdir().expect("workspace tempdir");

    // Create a CSV with > 25 matches (30 rows) so we verify count mode ignores the default 25-per-file cap.
    let mut big_csv = String::from("status,id\n");
    for i in 0..30 {
        big_csv.push_str(&format!("failed,{i}\n"));
    }
    fs::write(ws.path().join("many.csv"), big_csv).unwrap();
    fs::write(ws.path().join("miss.csv"), "status,id\nok,1\n").unwrap();
    fs::write(ws.path().join("broken.parquet"), b"not parquet").unwrap();
    fs::write(
        ws.path().join("pack.zip"),
        build_stored_zip(&[("inner.csv", b"status,id\nfailed,1\nfailed,2\n")]),
    )
    .unwrap();

    // Seed a Parquet file with 30 matching rows so we verify Parquet row-group fan-out + cap+1 probing.
    let pq_schema = Arc::new(Schema::new(vec![
        Field::new("status", DataType::Utf8, false),
        Field::new("id", DataType::Int64, false),
    ]));
    let pq_batch = RecordBatch::try_new(
        pq_schema,
        vec![
            Arc::new(StringArray::from(vec!["failed"; 30])),
            Arc::new(Int64Array::from((0..30).collect::<Vec<i64>>())),
        ],
    )
    .unwrap();
    write_parquet(&ws.path().join("events.parquet"), &pq_batch);

    let reqs = vec![
        json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": { "protocolVersion": "2025-03-26", "capabilities": {} }
        })
        .to_string(),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }).to_string(),
        json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {
                "name": "search",
                "arguments": { "pattern": "failed", "output_mode": "files" }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 4, "method": "tools/call",
            "params": {
                "name": "where",
                "arguments": { "clauses": ["status:failed"], "output_mode": "files", "max_total_matches": 1 }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 5, "method": "tools/call",
            "params": {
                "name": "search",
                "arguments": { "pattern": "failed", "output_mode": "count" }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 6, "method": "tools/call",
            "params": {
                "name": "where",
                "arguments": {
                    "clauses": ["status:failed"],
                    "output_mode": "count",
                    "max_matches_per_file": 10
                }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 7, "method": "tools/call",
            "params": {
                "name": "search",
                "arguments": { "pattern": "failed", "output_mode": "bogus" }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 8, "method": "tools/call",
            "params": {
                "name": "where",
                "arguments": {
                    "clauses": ["status:failed"],
                    "output_mode": "count",
                    "max_matches_per_file": 30
                }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 9, "method": "tools/call",
            "params": {
                "name": "where",
                "arguments": {
                    "clauses": ["status:failed"],
                    "output_mode": "matches"
                }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 10, "method": "tools/call",
            "params": {
                "name": "where",
                "arguments": {
                    "clauses": ["status:failed"],
                    "paths": ["events.parquet"],
                    "output_mode": "count"
                }
            }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 11, "method": "tools/call",
            "params": {
                "name": "where",
                "arguments": {
                    "clauses": ["status:failed"],
                    "paths": ["events.parquet"],
                    "output_mode": "count",
                    "max_matches_per_file": 10
                }
            }
        })
        .to_string(),
    ];

    let resps = send_requests(vec![ws.path().to_path_buf()], &reqs);

    // 1. initialize instructions mention archive!/member and output_mode
    let instr = resps[0]["result"]["instructions"].as_str().unwrap();
    assert!(
        instr.contains("archive!/member"),
        "instructions missing archive!/member: {instr}"
    );
    assert!(
        instr.contains("output_mode"),
        "instructions missing output_mode: {instr}"
    );

    // 2. tools/list exposes output_mode enum on search and where and schema-less CSV note on catalog
    let tools = resps[1]["result"]["tools"].as_array().unwrap();
    let catalog_desc = tools.iter().find(|t| t["name"] == "catalog").unwrap()["description"]
        .as_str()
        .unwrap();
    assert!(
        catalog_desc.contains("utf8"),
        "catalog desc: {catalog_desc}"
    );
    for name in ["search", "where"] {
        let tool = tools.iter().find(|t| t["name"] == name).unwrap();
        let mode_enum = tool["inputSchema"]["properties"]["output_mode"]["enum"]
            .as_array()
            .unwrap();
        assert_eq!(
            mode_enum,
            &vec![json!("matches"), json!("files"), json!("count")]
        );
    }

    // 3. search output_mode: "files" returns sorted relative paths + archive!/member, omits miss.csv, includes warning
    assert_eq!(resps[2]["result"]["isError"], false);
    let files_txt = resps[2]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        files_txt.starts_with("events.parquet\nmany.csv\npack.zip!/inner.csv\n"),
        "files: {files_txt}"
    );
    assert!(!files_txt.contains("miss.csv"));
    assert!(files_txt.contains("Warnings:"));
    assert!(files_txt.contains("broken.parquet"));

    // 4. where output_mode: "files" honors max_total_matches
    assert_eq!(resps[3]["result"]["isError"], false);
    let files_trunc = resps[3]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        files_trunc.contains("[truncated at 1 files;"),
        "trunc: {files_trunc}"
    );

    // 5. search output_mode: "count" reports full uncapped count (30 > 25) and archive count (2)
    assert_eq!(resps[4]["result"]["isError"], false);
    let count_txt = resps[4]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        count_txt.starts_with("events.parquet: 30\nmany.csv: 30\npack.zip!/inner.csv: 2\n"),
        "count: {count_txt}"
    );
    assert!(
        !count_txt.contains(">="),
        "uncapped count should not mark >=: {count_txt}"
    );
    assert!(!count_txt.contains("miss.csv"));
    assert!(count_txt.contains("broken.parquet"));

    // 6. where output_mode: "count" marks capped files as lower bounds (>=N) with footer guidance
    assert_eq!(resps[5]["result"]["isError"], false);
    let count_cap = resps[5]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        count_cap.starts_with("events.parquet: >=10\nmany.csv: >=10\npack.zip!/inner.csv: 2\n"),
        "cap: {count_cap}"
    );
    assert!(
        count_cap.contains(
            "[counts marked '>=' hit max_matches_per_file=10; omit max_matches_per_file for exact counts]"
        ),
        "missing cap footer: {count_cap}"
    );

    // 7. invalid output_mode returns clear tool error
    assert_eq!(resps[6]["result"]["isError"], true);
    let err_txt = resps[6]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(err_txt.contains("invalid output_mode"), "err: {err_txt}");

    // 8. exact-boundary max_matches_per_file=30 does NOT mark >= or emit cap footer
    assert_eq!(resps[7]["result"]["isError"], false);
    let exact_txt = resps[7]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        exact_txt.starts_with("events.parquet: 30\nmany.csv: 30\npack.zip!/inner.csv: 2\n"),
        "exact: {exact_txt}"
    );
    assert!(
        !exact_txt.contains(">="),
        "exact boundary falsely flagged: {exact_txt}"
    );
    assert!(
        !exact_txt.contains("counts marked"),
        "exact boundary emitted footer: {exact_txt}"
    );

    // 9. matches mode annotates capped file headers and emits footer while leaving small files clean
    assert_eq!(resps[8]["result"]["isError"], false);
    let matches_txt = resps[8]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        matches_txt.contains("events.parquet [capped at 25 matches; more exist]"),
        "missing parquet cap header: {matches_txt}"
    );
    assert!(
        matches_txt.contains("many.csv [capped at 25 matches; more exist]"),
        "missing csv cap header: {matches_txt}"
    );
    assert!(
        matches_txt.contains("\npack.zip!/inner.csv\n"),
        "small archive should remain unannotated: {matches_txt}"
    );
    assert!(
        matches_txt.contains(
            "[2 files hit max_matches_per_file=25; raise max_matches_per_file or use output_mode=\"count\" for exact totals]"
        ),
        "missing matches cap footer: {matches_txt}"
    );

    // 10. Parquet where output_mode: "count" uncapped returns exact 30
    assert_eq!(resps[9]["result"]["isError"], false);
    let pq_exact = resps[9]["result"]["content"][0]["text"].as_str().unwrap();
    assert_eq!(pq_exact, "events.parquet: 30\n[scanned 1 file (1 parquet)]");

    // 11. Parquet where output_mode: "count" capped at 10 returns >=10 + footer
    assert_eq!(resps[10]["result"]["isError"], false);
    let pq_cap = resps[10]["result"]["content"][0]["text"].as_str().unwrap();
    assert_eq!(
        pq_cap,
        "events.parquet: >=10\n[counts marked '>=' hit max_matches_per_file=10; omit max_matches_per_file for exact counts]\n[scanned 1 file (1 parquet)]"
    );
}

#[test]
fn mcp_advertises_all_formats_enums_neutral_language_and_coverage() {
    use dripgrep::model::{ArchiveKind, Format};

    let ws = tempdir().expect("workspace tempdir");
    fs::write(ws.path().join("users.csv"), "id,name\n1,alice\n").unwrap();
    fs::write(
        ws.path().join("items.json"),
        r#"[{"id":20,"city":"berlin"},{"id":21,"city":"munich"}]"#,
    )
    .unwrap();
    fs::write(ws.path().join("legacy.xls"), b"fake xls bytes").unwrap();

    // Numeric-only parquet (no text columns)
    let num_schema = Arc::new(Schema::new(vec![Field::new(
        "code",
        DataType::Int64,
        false,
    )]));
    let num_batch = RecordBatch::try_new(
        num_schema,
        vec![Arc::new(Int64Array::from(vec![1001, 1002]))],
    )
    .unwrap();
    write_parquet(&ws.path().join("nums.parquet"), &num_batch);

    // Top-level compressed .tar.gz
    {
        let mut tar_buf = Vec::new();
        {
            let mut builder = tar::Builder::new(&mut tar_buf);
            let data = b"id,city\n1,berlin\n";
            let mut header = tar::Header::new_gnu();
            header.set_size(data.len() as u64);
            header.set_mode(0o644);
            header.set_cksum();
            builder
                .append_data(&mut header, "inner.csv", &data[..])
                .unwrap();
            builder.finish().unwrap();
        }
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
        gz.write_all(&tar_buf).unwrap();
        fs::write(ws.path().join("bundle.tar.gz"), gz.finish().unwrap()).unwrap();
    }

    let reqs = vec![
        // 0: tools/list
        json!({ "jsonrpc": "2.0", "id": 1, "method": "tools/list" }).to_string(),
        // 1: directory walk search (skips .json, warns on .tar.gz with search_zip hint, reports .xls)
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "alice" } }
        })
        .to_string(),
        // 2: explicit .json auto-enables in search
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "berlin", "paths": ["items.json"] } }
        })
        .to_string(),
        // 3: explicit .json auto-enables in catalog
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "catalog", "arguments": { "paths": ["items.json"] } }
        })
        .to_string(),
        // 4: explicit .json auto-enables in head
        json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "head", "arguments": { "paths": ["items.json"], "limit": 1 } }
        })
        .to_string(),
        // 5: explicit .json auto-enables in where
        json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": { "name": "where", "arguments": { "clauses": ["id:20"], "paths": ["items.json"] } }
        })
        .to_string(),
        // 6: explicit unsupported .xls emits warning
        json!({
            "jsonrpc": "2.0",
            "id": 7,
            "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "anything", "paths": ["legacy.xls"] } }
        })
        .to_string(),
        // 7: explicit filtered .csv with no_text emits MCP-translated warning
        json!({
            "jsonrpc": "2.0",
            "id": 8,
            "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "alice", "paths": ["users.csv"], "no_text": true } }
        })
        .to_string(),
        // 8: numeric-only parquet 0-match pattern search emits all_types hint
        json!({
            "jsonrpc": "2.0",
            "id": 9,
            "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "1001", "paths": ["nums.parquet"] } }
        })
        .to_string(),
        // 9: truncated catalog reports stopped early
        json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/call",
            "params": { "name": "catalog", "arguments": { "max_files": 1 } }
        })
        .to_string(),
    ];

    let resps = send_requests(vec![ws.path().to_path_buf()], &reqs);

    // 1. Validate tools/list descriptions & enums
    let tools = resps[0]["result"]["tools"].as_array().unwrap();
    let expected_ids: Vec<&str> = Format::all_specs().iter().map(|s| s.id).collect();
    assert_eq!(tools.len(), 4);
    for tool in tools {
        let name = tool["name"].as_str().unwrap();
        let desc = tool["description"].as_str().unwrap();
        assert!(
            !desc.to_ascii_lowercase().contains("prefer over"),
            "tool {name} should use neutral framing: {desc}"
        );
        for spec in Format::all_specs() {
            for ext in spec.extensions {
                assert!(
                    desc.contains(ext),
                    "tool {name} description missing extension {ext}: {desc}"
                );
            }
        }
        for ext in ArchiveKind::DEFAULT_EXTENSIONS
            .iter()
            .chain(ArchiveKind::COMPRESSED_EXTENSIONS.iter())
        {
            assert!(
                desc.contains(ext),
                "tool {name} description missing archive extension {ext}: {desc}"
            );
        }
        for key in ["types", "exclude_types"] {
            let enum_vals: Vec<&str> = tool["inputSchema"]["properties"][key]["items"]["enum"]
                .as_array()
                .unwrap_or_else(|| panic!("tool {name}.{key} missing enum"))
                .iter()
                .map(|v| v.as_str().unwrap())
                .collect();
            assert_eq!(enum_vals, expected_ids, "tool {name}.{key} enum mismatch");
        }
    }

    // 2. Directory walk coverage footer & MCP-native compressed archive hint
    let walk_txt = resps[1]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        walk_txt.contains("search_zip: true"),
        "missing search_zip hint: {walk_txt}"
    );
    assert!(
        walk_txt.contains("1 json (types:[\"json\"])"),
        "missing json skip: {walk_txt}"
    );
    assert!(
        walk_txt.contains("1 compressed archive (search_zip:true)"),
        "missing archive skip: {walk_txt}"
    );
    assert!(
        walk_txt.contains("1 unsupported (.xls: 1)"),
        "missing xls unsupported: {walk_txt}"
    );

    // 3. Explicit .json auto-enables across all 4 tools
    assert!(
        resps[2]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("berlin")
    );
    assert!(
        resps[3]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("items.json [json")
    );
    assert!(
        resps[4]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("items.json")
    );
    assert!(
        resps[5]["result"]["content"][0]["text"]
            .as_str()
            .unwrap()
            .contains("id=20")
    );

    // 4. Explicit unsupported .xls warns cleanly without CLI flags
    let xls_txt = resps[6]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        xls_txt.contains("legacy.xls: unsupported file format"),
        "unexpected xls warning: {xls_txt}"
    );
    assert!(
        !xls_txt.contains("--type-list"),
        "CLI flag leaked into MCP warning: {xls_txt}"
    );

    // 5. Explicit filtered .csv translates --no-text -> no_text: true
    let filt_txt = resps[7]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        filt_txt.contains("no_text: true"),
        "missing MCP param hint: {filt_txt}"
    );
    assert!(
        !filt_txt.contains("--no-text"),
        "CLI flag leaked into MCP warning: {filt_txt}"
    );

    // 6. Numeric-only parquet 0-match emits all_types hint
    let num_txt = resps[8]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(num_txt.contains("No matches found."));
    assert!(
        num_txt.contains("all_types: true"),
        "missing all_types hint: {num_txt}"
    );

    // 7. Truncated catalog marks stopped early
    let trunc_cat = resps[9]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        trunc_cat.contains("stopped early"),
        "missing stopped early marker: {trunc_cat}"
    );
}

#[test]
fn mcp_supports_glob_hidden_max_depth_and_word_regexp() {
    let ws = tempdir().expect("workspace tempdir");
    fs::write(
        ws.path().join("keep.csv"),
        "id,code,note\n1,US,Region: US\n2,AUSTRALIA,miss\n",
    )
    .unwrap();
    fs::write(ws.path().join("skip.csv"), "id,code,note\n1,US,skipfile\n").unwrap();
    fs::write(ws.path().join(".hidden.csv"), "id,city\n1,oslo\n").unwrap();
    fs::create_dir_all(ws.path().join(".git")).unwrap();
    fs::write(
        ws.path().join(".git").join("secret.csv"),
        "id,city\n1,gitsecret\n",
    )
    .unwrap();
    fs::create_dir_all(ws.path().join("a").join("b")).unwrap();
    fs::write(
        ws.path().join("a").join("b").join("deep.csv"),
        "id,city\n1,tokyo\n",
    )
    .unwrap();

    let reqs = vec![
        // 0: glob include + negate
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "US", "glob": ["*.csv", "!skip*"] } }
        })
        .to_string(),
        // 1: hidden false skips .hidden.csv
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "oslo|gitsecret" } }
        })
        .to_string(),
        // 2: hidden true includes .hidden.csv and still skips .git/
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "oslo|gitsecret", "hidden": true } }
        })
        .to_string(),
        // 3: max_depth 1 excludes a/b/deep.csv
        json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "tokyo", "max_depth": 1 } }
        })
        .to_string(),
        // 4: word_regexp matches US without matching AUSTRALIA
        json!({
            "jsonrpc": "2.0",
            "id": 5,
            "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "US", "word_regexp": true, "paths": ["keep.csv"] } }
        })
        .to_string(),
        // 5: invalid glob returns isError: true
        json!({
            "jsonrpc": "2.0",
            "id": 6,
            "method": "tools/call",
            "params": { "name": "catalog", "arguments": { "glob": ["[unclosed"] } }
        })
        .to_string(),
    ];

    let resps = send_requests(vec![ws.path().to_path_buf()], &reqs);

    let g_txt = resps[0]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(g_txt.contains("keep.csv"), "{g_txt}");
    assert!(!g_txt.contains("skip.csv"), "{g_txt}");

    let h_off = resps[1]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(h_off.contains("No matches found."), "{h_off}");

    let h_on = resps[2]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(h_on.contains(".hidden.csv"), "{h_on}");
    assert!(
        !h_on.contains("secret.csv"),
        ".git/ must remain skipped: {h_on}"
    );

    let depth_txt = resps[3]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(depth_txt.contains("No matches found."), "{depth_txt}");

    let w_txt = resps[4]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(w_txt.contains("code=US"), "{w_txt}");
    assert!(!w_txt.contains("AUSTRALIA"), "{w_txt}");

    assert_eq!(resps[5]["result"]["isError"], true);
}

#[test]
fn mcp_multi_root_round_trip_duplicate_basenames_and_uniform_outside_error() {
    let base = tempdir().expect("base tempdir");
    let root_a = base.path().join("proj-a").join("data");
    let root_b = base.path().join("proj-b").join("data");
    let outside = base.path().join("outside");
    fs::create_dir_all(&root_a).unwrap();
    fs::create_dir_all(&root_b).unwrap();
    fs::create_dir_all(&outside).unwrap();

    fs::write(root_a.join("items.csv"), "id,name\n1,alpha_hit\n").unwrap();
    fs::write(root_b.join("items.csv"), "id,name\n2,beta_hit\n").unwrap();
    let outside_exists = outside.join("exists.csv");
    fs::write(&outside_exists, "id,name\n9,secret\n").unwrap();
    let outside_missing = outside.join("does_not_exist.csv");

    let reqs = vec![
        // 0: search across both roots -> expects disambiguated labels proj-a/data and proj-b/data
        json!({
            "jsonrpc": "2.0", "id": 1, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "hit" } }
        })
        .to_string(),
        // 1: round-trip proj-b/data/items.csv directly into head
        json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": { "name": "head", "arguments": { "paths": ["proj-b/data/items.csv"] } }
        })
        .to_string(),
        // 2: outside existing absolute path -> OutsideRoot
        json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "secret", "paths": [outside_exists] } }
        })
        .to_string(),
        // 3: outside nonexistent absolute path -> SAME OutsideRoot error (no existence oracle)
        json!({
            "jsonrpc": "2.0", "id": 4, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "secret", "paths": [outside_missing] } }
        })
        .to_string(),
        // 4: catalog rejects max_columns_per_table: 0
        json!({
            "jsonrpc": "2.0", "id": 5, "method": "tools/call",
            "params": { "name": "catalog", "arguments": { "max_columns_per_table": 0 } }
        })
        .to_string(),
        // 5: tools/list includes hidden, glob, max_depth on head
        json!({ "jsonrpc": "2.0", "id": 6, "method": "tools/list" }).to_string(),
        // 6: initialize lists both pinned root labels in instructions
        json!({
            "jsonrpc": "2.0", "id": 7, "method": "initialize",
            "params": { "protocolVersion": "2025-03-26", "capabilities": {} }
        })
        .to_string(),
    ];

    let resps = send_requests(vec![root_a, root_b], &reqs);

    let search_txt = resps[0]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        search_txt.contains("proj-a/data/items.csv"),
        "got: {search_txt}"
    );
    assert!(
        search_txt.contains("proj-b/data/items.csv"),
        "got: {search_txt}"
    );

    let head_txt = resps[1]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(head_txt.contains("beta_hit"), "got: {head_txt}");
    assert!(!head_txt.contains("alpha_hit"), "got: {head_txt}");

    for idx in [2, 3] {
        assert_eq!(resps[idx]["result"]["isError"], true);
        let t = resps[idx]["result"]["content"][0]["text"].as_str().unwrap();
        assert!(
            t.contains("outside allowed MCP workspace root"),
            "resp {idx}: {t}"
        );
    }

    assert_eq!(resps[4]["result"]["isError"], true);
    let cat_err = resps[4]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(cat_err.contains("max_columns_per_table"), "got: {cat_err}");

    let tools = resps[5]["result"]["tools"].as_array().unwrap();
    let head_tool = tools.iter().find(|t| t["name"] == "head").unwrap();
    let props = head_tool["inputSchema"]["properties"].as_object().unwrap();
    assert!(props.contains_key("hidden"));
    assert!(props.contains_key("glob"));
    assert!(props.contains_key("max_depth"));

    let instructions = resps[6]["result"]["instructions"].as_str().unwrap();
    assert!(
        instructions.contains("workspace-confined"),
        "got: {instructions}"
    );
    assert!(instructions.contains("proj-a/data"), "got: {instructions}");
    assert!(instructions.contains("proj-b/data"), "got: {instructions}");
}

#[test]
fn mcp_allow_any_path_permits_explicit_outside_paths_while_defaulting_to_root() {
    let ws = tempdir().expect("ws tempdir");
    let outside = tempdir().expect("outside tempdir");
    fs::write(ws.path().join("inside.csv"), "k,v\nin_marker,1\n").unwrap();
    let ext_csv = outside.path().join("ext.csv");
    fs::write(&ext_csv, "k,v\nout_marker,2\n").unwrap();

    let input = [
        json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": { "protocolVersion": "2025-03-26", "capabilities": {} }
        })
        .to_string(),
        json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }).to_string(),
        json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "marker" } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": 4, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "marker", "paths": [ext_csv] } }
        })
        .to_string(),
    ]
    .join("\n")
        + "\n";

    let mut out = Vec::new();
    dripgrep::mcp::run_mcp_server_with_options(
        dripgrep::mcp::McpServerOptions {
            policy: McpRootPolicy::Pinned(vec![ws.path().to_path_buf()]),
            allow_any_path: true,
        },
        Cursor::new(input.into_bytes()),
        &mut out,
    )
    .expect("mcp loop succeeds");

    let resps: Vec<Value> = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();

    let instructions = resps[0]["result"]["instructions"].as_str().unwrap();
    assert!(
        instructions.contains("any readable filesystem path"),
        "got: {instructions}"
    );
    assert!(
        !instructions.contains("workspace-confined"),
        "got: {instructions}"
    );

    let tools = resps[1]["result"]["tools"].as_array().unwrap();
    for tool in tools {
        let paths_desc = tool["inputSchema"]["properties"]["paths"]["description"]
            .as_str()
            .unwrap();
        assert!(
            paths_desc.contains("any readable path"),
            "tool {}: {paths_desc}",
            tool["name"]
        );
        assert!(
            !paths_desc.contains("inside allowed workspace root"),
            "tool {}: {paths_desc}",
            tool["name"]
        );
    }

    let def_txt = resps[2]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        def_txt.contains("in_marker"),
        "default omitted paths should stay at root: {def_txt}"
    );
    assert!(!def_txt.contains("out_marker"));

    let ext_txt = resps[3]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        ext_txt.contains("out_marker"),
        "explicit outside path should work with allow_any_path: {ext_txt}"
    );
}

#[test]
fn mcp_initialize_requires_roots_capability_to_be_object() {
    let ws = tempdir().expect("ws tempdir");
    let input = [
        json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": { "protocolVersion": "2025-03-26", "capabilities": { "roots": false } }
        })
        .to_string(),
        json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }).to_string(),
    ]
    .join("\n")
        + "\n";

    let mut out = Vec::new();
    run_mcp_server_with_policy(
        McpRootPolicy::Dynamic {
            fallback_cwd: ws.path().to_path_buf(),
        },
        Cursor::new(input.into_bytes()),
        &mut out,
    )
    .expect("mcp loop succeeds");

    let lines: Vec<String> = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(str::to_owned)
        .collect();
    // Should contain only the initialize response, NOT a server->client roots/list request.
    assert_eq!(lines.len(), 1, "unexpected roots/list request: {lines:?}");
}

#[test]
fn mcp_defers_pipelined_tools_call_until_roots_list_response() {
    let fallback = tempdir().expect("fallback tempdir");
    let client_root = tempdir().expect("client root tempdir");
    fs::write(fallback.path().join("fallback.csv"), "k\nfallback_marker\n").unwrap();
    fs::write(client_root.path().join("client.csv"), "k\nclient_marker\n").unwrap();

    let client_uri = path_to_file_uri(client_root.path());
    let input = [
        json!({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": { "protocolVersion": "2025-03-26", "capabilities": { "roots": {} } }
        })
        .to_string(),
        json!({ "jsonrpc": "2.0", "method": "notifications/initialized" }).to_string(),
        // Pipelined tools/call arrives BEFORE the client replies to `roots/list`.
        json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": { "name": "search", "arguments": { "pattern": "marker" } }
        })
        .to_string(),
        json!({
            "jsonrpc": "2.0", "id": "dripgrep-roots-1",
            "result": { "roots": [{ "uri": client_uri, "name": "client" }] }
        })
        .to_string(),
    ]
    .join("\n")
        + "\n";

    let mut out = Vec::new();
    run_mcp_server_with_policy(
        McpRootPolicy::Dynamic {
            fallback_cwd: fallback.path().to_path_buf(),
        },
        Cursor::new(input.into_bytes()),
        &mut out,
    )
    .expect("mcp loop succeeds");

    let msgs: Vec<Value> = String::from_utf8(out)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(
        msgs.len(),
        3,
        "expected initialize, roots/list, deferred tools/call: {msgs:?}"
    );
    assert_eq!(msgs[0]["id"], 1);
    assert_eq!(msgs[1]["method"], "roots/list");
    assert_eq!(msgs[2]["id"], 2);
    let txt = msgs[2]["result"]["content"][0]["text"].as_str().unwrap();
    assert!(
        txt.contains("client_marker"),
        "expected match from dynamic client root: {txt}"
    );
    assert!(
        !txt.contains("fallback_marker"),
        "must not search fallback cwd: {txt}"
    );
}
