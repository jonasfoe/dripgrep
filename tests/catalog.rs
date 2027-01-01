mod common;

use common::*;
use dripgrep::catalog::{CatalogEntry, CatalogEvent, catalog_paths};

fn build_mixed_catalog_dir() -> tempfile::TempDir {
    let dir = tempdir().expect("tempdir");
    let root = dir.path();

    // Parquet (4 rows)
    write_parquet(&root.join("users.parquet"), &build_fixture_batch());

    // CSV (header + 2 rows; catalog must NOT scan row bodies so rows == None)
    fs::write(
        root.join("events.csv"),
        "event_id,user_email,kind\n1,a@example.com,click\n2,b@example.com,view\n",
    )
    .expect("write csv");

    // JSONL
    fs::write(
        root.join("logs.jsonl"),
        "{\"id\":1,\"meta\":{\"service\":\"auth\"}}\n",
    )
    .expect("write jsonl");

    // SQLite (2 tables)
    let sqlite_path = root.join("app.sqlite");
    {
        let conn = rusqlite::Connection::open(&sqlite_path).expect("open sqlite");
        conn.execute_batch(
            "CREATE TABLE accounts (id INTEGER PRIMARY KEY, email TEXT);
             INSERT INTO accounts VALUES (1, 'alice@example.org');
             CREATE TABLE invoices (inv_id INTEGER PRIMARY KEY, total REAL);",
        )
        .expect("seed sqlite");
    }

    // Stored ZIP containing a Parquet member
    let pq_bytes = {
        let tmp_pq = root.join("inner_tmp.parquet");
        write_parquet(&tmp_pq, &build_fixture_batch());
        let bytes = fs::read(&tmp_pq).expect("read inner parquet");
        fs::remove_file(&tmp_pq).expect("remove tmp parquet");
        bytes
    };
    {
        let zip_file = File::create(root.join("bundle.zip")).expect("create zip");
        let mut zip = zip::ZipWriter::new(zip_file);
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        zip.start_file("nested/members.parquet", opts)
            .expect("start zip entry");
        std::io::Write::write_all(&mut zip, &pq_bytes).expect("write zip entry");
        zip.finish().expect("finish zip");
    }

    // DuckDB (when feature enabled)
    #[cfg(feature = "duckdb")]
    {
        let conn = duckdb::Connection::open(root.join("warehouse.duckdb")).expect("open duckdb");
        conn.execute_batch(
            "CREATE TABLE orders (order_id BIGINT, status VARCHAR);
             INSERT INTO orders VALUES (1, 'ok'), (2, 'pending'), (3, 'ok');
             CREATE SCHEMA analytics;
             CREATE TABLE analytics.metrics (metric VARCHAR, val DOUBLE);
             INSERT INTO analytics.metrics VALUES ('latency', 12.5);",
        )
        .expect("seed duckdb");
    }

    dir
}

fn collect_catalog(cfg: &SearchConfig) -> Vec<CatalogEvent> {
    let mut events = Vec::new();
    catalog_paths(cfg, &mut |ev| events.push(ev)).expect("catalog succeeds");
    events
}

fn entries_by_key(events: &[CatalogEvent]) -> HashMap<String, &CatalogEntry> {
    events
        .iter()
        .filter_map(|ev| match ev {
            CatalogEvent::Catalog(entry) => {
                let key = dripgrep::model::format_event_path(&entry.path, &entry.archive_path);
                Some((key, entry))
            }
            CatalogEvent::Warning { .. } => None,
        })
        .collect()
}

#[test]
fn catalog_reports_metadata_fast_rows_sizes_and_schemas() {
    let dir = build_mixed_catalog_dir();
    let cfg = SearchConfig::new("", vec![dir.path().to_path_buf()]);
    let events = collect_catalog(&cfg);
    let by_key = entries_by_key(&events);

    let pq_key = dir.path().join("users.parquet").display().to_string();
    let pq = by_key.get(&pq_key).expect("users.parquet cataloged");
    assert_eq!(pq.format, Format::Parquet);
    assert!(pq.size_bytes.is_some_and(|s| s > 0));
    assert_eq!(pq.tables.len(), 1);
    assert_eq!(pq.tables[0].name, None);
    assert_eq!(pq.tables[0].rows, Some(4));
    assert!(pq.tables[0].columns.iter().any(|c| c.column == "email"));

    let csv_key = dir.path().join("events.csv").display().to_string();
    let csv = by_key.get(&csv_key).expect("events.csv cataloged");
    assert_eq!(csv.format, Format::Csv);
    assert_eq!(csv.tables[0].rows, None);
    let csv_cols: Vec<&str> = csv.tables[0]
        .columns
        .iter()
        .map(|c| c.column.as_str())
        .collect();
    assert_eq!(csv_cols, vec!["event_id", "user_email", "kind"]);

    let sq_key = dir.path().join("app.sqlite").display().to_string();
    let sq = by_key.get(&sq_key).expect("app.sqlite cataloged");
    assert_eq!(sq.tables.len(), 2);
    assert!(
        sq.tables
            .iter()
            .any(|t| t.name.as_deref() == Some("accounts")
                && t.object_type.as_deref() == Some("table")
                && t.columns.iter().any(|c| c.column == "email"))
    );

    let zip_key = format!(
        "{}!/nested/members.parquet",
        dir.path().join("bundle.zip").display()
    );
    let zipped = by_key.get(&zip_key).expect("zip member cataloged");
    assert_eq!(zipped.format, Format::Parquet);
    assert_eq!(zipped.size_bytes, None);
    assert_eq!(zipped.tables[0].rows, Some(4));

    #[cfg(feature = "duckdb")]
    {
        let ddb_key = dir.path().join("warehouse.duckdb").display().to_string();
        let ddb = by_key.get(&ddb_key).expect("warehouse.duckdb cataloged");
        let orders = ddb
            .tables
            .iter()
            .find(|t| t.name.as_deref() == Some("orders"))
            .expect("orders table");
        assert_eq!(orders.rows, Some(3));
        assert!(
            ddb.tables
                .iter()
                .any(|t| t.name.as_deref() == Some("analytics.metrics"))
        );
    }
}

#[test]
fn catalog_scope_tables_and_column_filter_and_max_count_cap() {
    let dir = build_mixed_catalog_dir();

    // --scope tables omits columns
    let mut tables_cfg = SearchConfig::new("", vec![dir.path().to_path_buf()]);
    tables_cfg.scope = SearchScope::tables_only();
    let tables_events = collect_catalog(&tables_cfg);
    for ev in &tables_events {
        if let CatalogEvent::Catalog(entry) = ev {
            assert!(!entry.tables.is_empty());
            for tbl in &entry.tables {
                assert!(tbl.columns.is_empty());
            }
        }
    }

    // -c / --icolumn filters to matching tables & files only
    let mut col_cfg = SearchConfig::new("", vec![dir.path().to_path_buf()]);
    col_cfg.icolumns = vec!["inv_id".to_owned()];
    let col_events = collect_catalog(&col_cfg);
    let col_by_key = entries_by_key(&col_events);
    assert_eq!(col_by_key.len(), 1);
    let sq_key = dir.path().join("app.sqlite").display().to_string();
    let sq = col_by_key.get(&sq_key).expect("sqlite matched inv_id");
    assert_eq!(sq.tables.len(), 1);
    assert_eq!(sq.tables[0].name.as_deref(), Some("invoices"));
    assert_eq!(sq.tables[0].columns.len(), 1);
    assert_eq!(sq.tables[0].columns[0].column, "inv_id");

    // -m 2 caps columns per table without dropping tables
    let mut cap_cfg = SearchConfig::new("", vec![dir.path().to_path_buf()]);
    cap_cfg.max_count = Some(2);
    let cap_events = collect_catalog(&cap_cfg);
    let cap_by_key = entries_by_key(&cap_events);
    let pq_key = dir.path().join("users.parquet").display().to_string();
    let pq = cap_by_key.get(&pq_key).expect("users.parquet present");
    assert_eq!(pq.tables[0].columns.len(), 2);
    assert_eq!(pq.tables[0].columns_truncated, Some(4));
}

#[test]
fn catalog_parallel_parity_matches_sequential() {
    let dir = build_mixed_catalog_dir();
    let mut seq = SearchConfig::new("", vec![dir.path().to_path_buf()]);
    seq.threads = 1;
    let mut par = SearchConfig::new("", vec![dir.path().to_path_buf()]);
    par.threads = 4;

    let mut seq_entries: Vec<_> = collect_catalog(&seq)
        .into_iter()
        .filter_map(|e| match e {
            CatalogEvent::Catalog(c) => Some(c),
            CatalogEvent::Warning { .. } => None,
        })
        .collect();
    let mut par_entries: Vec<_> = collect_catalog(&par)
        .into_iter()
        .filter_map(|e| match e {
            CatalogEvent::Catalog(c) => Some(c),
            CatalogEvent::Warning { .. } => None,
        })
        .collect();

    seq_entries.sort_by(|a, b| (&a.path, &a.archive_path).cmp(&(&b.path, &b.archive_path)));
    par_entries.sort_by(|a, b| (&a.path, &a.archive_path).cmp(&(&b.path, &b.archive_path)));
    assert_eq!(seq_entries, par_entries);
}

#[test]
fn catalog_cli_modes_and_exit_codes() {
    let dir = build_mixed_catalog_dir();
    let bin = env!("CARGO_BIN_EXE_dripgrep");

    // --catalog --no-heading
    let pipe = Command::new(bin)
        .args(["--catalog", "--no-heading", "--no-text", "-m", "2"])
        .arg(dir.path())
        .output()
        .expect("run dripgrep --catalog");
    assert_eq!(pipe.status.code(), Some(0));
    let stdout = String::from_utf8(pipe.stdout).expect("utf8");
    assert!(stdout.contains("users.parquet:[parquet,"));
    assert!(stdout.contains("4 rows]:"));
    assert!(stdout.contains("... (+4 more)"));
    assert!(!stdout.contains("events.csv"));

    // --catalog --heading
    let head = Command::new(bin)
        .args(["--catalog", "--heading", "--scope", "tables"])
        .arg(dir.path())
        .output()
        .expect("run dripgrep --catalog --heading");
    assert_eq!(head.status.code(), Some(0));
    let head_out = String::from_utf8(head.stdout).expect("utf8");
    assert!(head_out.contains("[table] accounts"));
    assert!(head_out.contains("[table] invoices"));
    assert!(!head_out.contains("user_email"));

    // --catalog --json
    let json = Command::new(bin)
        .args(["--catalog", "--json"])
        .arg(dir.path())
        .output()
        .expect("run dripgrep --catalog --json");
    assert_eq!(json.status.code(), Some(0));
    let lines: Vec<Value> = String::from_utf8(json.stdout)
        .expect("utf8")
        .lines()
        .map(|l| serde_json::from_str(l).expect("valid ndjson"))
        .collect();
    assert!(!lines.is_empty());
    assert!(
        lines
            .iter()
            .all(|v| v["type"] == "catalog" || v["type"] == "warning")
    );
    let pq_json = lines
        .iter()
        .find(|v| {
            v["type"] == "catalog"
                && v["path"]
                    .as_str()
                    .is_some_and(|p| p.ends_with("users.parquet"))
        })
        .expect("users.parquet json entry");
    assert_eq!(pq_json["tables"][0]["rows"], 4);

    // Empty dir -> exit code 1
    let empty = tempdir().expect("empty dir");
    let miss = Command::new(bin)
        .args(["--catalog"])
        .arg(empty.path())
        .output()
        .expect("run dripgrep --catalog on empty dir");
    assert_eq!(miss.status.code(), Some(1));

    // Normal search JSON output must NOT emit `rows` / `rows_total`
    let search_json = Command::new(bin)
        .args(["--schema-only", "--json", "accounts"])
        .arg(dir.path().join("app.sqlite"))
        .output()
        .expect("run normal search json");
    assert_eq!(search_json.status.code(), Some(0));
    let search_out = String::from_utf8(search_json.stdout).expect("utf8");
    assert!(!search_out.contains("\"rows\""));
    assert!(!search_out.contains("\"rows_total\""));
}

#[test]
fn catalog_clears_patterns_preserves_metadata_with_column_filter_and_tables_only() {
    let dir = build_mixed_catalog_dir();
    let root = dir.path();

    // 1. `patterns` must be cleared in catalog mode
    let mut cfg_pat = SearchConfig::new("ignored_pattern", vec![root.join("users.parquet")]);
    cfg_pat.patterns = vec!["also_ignored_pattern".to_owned()];
    let mut pat_entries = Vec::new();
    catalog_paths(&cfg_pat, &mut |ev| {
        if let CatalogEvent::Catalog(e) = ev {
            pat_entries.push(e);
        }
    })
    .expect("catalog with patterns");
    assert_eq!(pat_entries.len(), 1);
    assert!(!pat_entries[0].tables[0].columns.is_empty());

    // 2. Single-table Parquet with `-c` preserves `rows: Some(4)`
    let mut cfg_pq = SearchConfig::new("", vec![root.join("users.parquet")]);
    cfg_pq.columns = vec!["em*".to_owned()];
    let mut pq_entries = Vec::new();
    catalog_paths(&cfg_pq, &mut |ev| {
        if let CatalogEvent::Catalog(e) = ev {
            pq_entries.push(e);
        }
    })
    .expect("catalog parquet with -c");
    assert_eq!(pq_entries.len(), 1);
    assert_eq!(pq_entries[0].tables.len(), 1);
    assert_eq!(pq_entries[0].tables[0].rows, Some(4));
    assert_eq!(pq_entries[0].tables[0].columns.len(), 1);
    assert_eq!(pq_entries[0].tables[0].columns[0].column, "email");

    // 3. Multi-table SQLite with `-c` preserves `object_type` and drops non-matching tables
    let mut cfg_db = SearchConfig::new("", vec![root.join("app.sqlite")]);
    cfg_db.columns = vec!["email".to_owned()];
    let mut db_entries = Vec::new();
    catalog_paths(&cfg_db, &mut |ev| {
        if let CatalogEvent::Catalog(e) = ev {
            db_entries.push(e);
        }
    })
    .expect("catalog sqlite with -c");
    assert_eq!(db_entries.len(), 1);
    assert_eq!(db_entries[0].tables.len(), 1);
    assert_eq!(db_entries[0].tables[0].name.as_deref(), Some("accounts"));
    assert_eq!(
        db_entries[0].tables[0].object_type.as_deref(),
        Some("table")
    );
    assert_eq!(db_entries[0].tables[0].columns.len(), 1);
    assert_eq!(db_entries[0].tables[0].columns[0].column, "email");

    // 4. `--scope tables` combined with `-c` keeps matching tables with empty `columns`
    let mut cfg_tables = SearchConfig::new("", vec![root.join("app.sqlite")]);
    cfg_tables.scope = SearchScope::tables_only();
    cfg_tables.columns = vec!["email".to_owned()];
    let mut tbl_entries = Vec::new();
    catalog_paths(&cfg_tables, &mut |ev| {
        if let CatalogEvent::Catalog(e) = ev {
            tbl_entries.push(e);
        }
    })
    .expect("catalog sqlite tables_only with -c");
    assert_eq!(tbl_entries.len(), 1);
    assert_eq!(tbl_entries[0].tables.len(), 1);
    assert_eq!(tbl_entries[0].tables[0].name.as_deref(), Some("accounts"));
    assert_eq!(
        tbl_entries[0].tables[0].object_type.as_deref(),
        Some("table")
    );
    assert!(tbl_entries[0].tables[0].columns.is_empty());
}
