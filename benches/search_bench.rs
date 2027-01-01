use std::fs;
use std::io::Write;
use std::path::PathBuf;
use std::sync::Arc;

use arrow_array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use divan::{AllocProfiler, Bencher};
use parquet::arrow::ArrowWriter;
use parquet::file::properties::WriterProperties;
use tempfile::TempDir;

use dripgrep::catalog::catalog_paths;
use dripgrep::format::SearchScope;
use dripgrep::{SearchConfig, search_paths};

#[global_allocator]
static ALLOC: AllocProfiler = AllocProfiler::system();

struct BenchFixtures {
    _dir: TempDir,
    parquet_path: PathBuf,
    jsonl_path: PathBuf,
    zip_path: PathBuf,
}

fn build_fixtures() -> BenchFixtures {
    let dir = tempfile::tempdir().expect("tempdir");

    // 1. Multi-row-group Parquet (8 row groups × 512 rows = 4,096 rows)
    let parquet_path = dir.path().join("events.parquet");
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("region", DataType::Utf8, false),
        Field::new("payload", DataType::Utf8, false),
    ]));
    let props = WriterProperties::builder()
        .set_max_row_group_bytes(Some(16 * 1024))
        .set_bloom_filter_enabled(true)
        .build();
    let file = fs::File::create(&parquet_path).expect("create parquet");
    let mut writer = ArrowWriter::try_new(file, schema.clone(), Some(props)).expect("arrow writer");
    for rg in 0..8i64 {
        let ids: Vec<i64> = (0..512).map(|i| rg * 512 + i).collect();
        let regions: Vec<&str> = (0..512)
            .map(|i| {
                if rg == 6 && i == 250 {
                    "antarctica-special"
                } else {
                    match i % 4 {
                        0 => "us-east",
                        1 => "eu-west",
                        2 => "ap-south",
                        _ => "us-west",
                    }
                }
            })
            .collect();
        let payloads: Vec<String> = (0..512)
            .map(|i| {
                if rg == 5 && i == 100 {
                    format!("needle_token_{rg}_{i}")
                } else {
                    format!("normal_event_payload_{rg}_{i}")
                }
            })
            .collect();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from(ids)) as ArrayRef,
                Arc::new(StringArray::from(regions)) as ArrayRef,
                Arc::new(StringArray::from(payloads)) as ArrayRef,
            ],
        )
        .expect("record batch");
        writer.write(&batch).expect("write rg");
    }
    writer.close().expect("close parquet");

    // 2. Nested JSONL (2,000 rows)
    let jsonl_path = dir.path().join("traces.jsonl");
    {
        let mut f = fs::File::create(&jsonl_path).expect("create jsonl");
        for i in 0..2000 {
            let env = if i == 1877 { "staging-canary" } else { "prod" };
            writeln!(
                f,
                "{{\"id\":{i},\"meta\":{{\"env\":\"{env}\",\"service\":\"svc-{}\"}},\"tags\":[\"t1\",\"t2\"]}}",
                i % 7
            )
            .expect("write jsonl");
        }
    }

    // 3. Uncompressed stored ZIP containing Parquet + CSV
    let zip_path = dir.path().join("bundle.zip");
    {
        let f = fs::File::create(&zip_path).expect("create zip");
        let mut zip = zip::ZipWriter::new(f);
        let opts = zip::write::SimpleFileOptions::default()
            .compression_method(zip::CompressionMethod::Stored);
        zip.start_file("events.parquet", opts).expect("start pq");
        zip.write_all(&fs::read(&parquet_path).expect("read pq"))
            .expect("write pq");
        zip.start_file("labels.csv", opts).expect("start csv");
        let mut csv = String::from("id,label\n");
        for i in 0..1000 {
            csv.push_str(&format!("{i},item_{i}\n"));
        }
        zip.write_all(csv.as_bytes()).expect("write csv");
        zip.finish().expect("finish zip");
    }

    BenchFixtures {
        _dir: dir,
        parquet_path,
        jsonl_path,
        zip_path,
    }
}

#[divan::bench]
fn parquet_where_pruned(bencher: Bencher) {
    let fx = build_fixtures();
    let mut cfg = SearchConfig::new("", vec![fx.parquet_path.clone()]);
    cfg.where_clauses = vec!["region:antarctica-special".to_owned()];
    cfg.scope = SearchScope::values_only();
    cfg.threads = 1;

    bencher.bench(|| {
        let mut hits = 0u64;
        search_paths(&cfg, &mut |ev| {
            if matches!(ev, dripgrep::model::SearchEvent::Match { .. }) {
                hits += 1;
            }
        })
        .expect("search");
        divan::black_box(hits)
    });
}

#[divan::bench]
fn parquet_pattern_scan(bencher: Bencher) {
    let fx = build_fixtures();
    let mut cfg = SearchConfig::new("needle_token_\\d+", vec![fx.parquet_path.clone()]);
    cfg.scope = SearchScope::values_only();
    cfg.threads = 1;

    bencher.bench(|| {
        let mut hits = 0u64;
        search_paths(&cfg, &mut |ev| {
            if matches!(ev, dripgrep::model::SearchEvent::Match { .. }) {
                hits += 1;
            }
        })
        .expect("search");
        divan::black_box(hits)
    });
}

#[divan::bench]
fn jsonl_nested_where(bencher: Bencher) {
    let fx = build_fixtures();
    let mut cfg = SearchConfig::new("", vec![fx.jsonl_path.clone()]);
    cfg.where_clauses = vec!["meta.env:staging-canary".to_owned()];
    cfg.scope = SearchScope::values_only();
    cfg.threads = 1;

    bencher.bench(|| {
        let mut hits = 0u64;
        search_paths(&cfg, &mut |ev| {
            if matches!(ev, dripgrep::model::SearchEvent::Match { .. }) {
                hits += 1;
            }
        })
        .expect("search");
        divan::black_box(hits)
    });
}

#[divan::bench]
fn zip_uncompressed_scan(bencher: Bencher) {
    let fx = build_fixtures();
    let mut cfg = SearchConfig::new("needle_token_5", vec![fx.zip_path.clone()]);
    cfg.scope = SearchScope::values_only();
    cfg.threads = 1;

    bencher.bench(|| {
        let mut hits = 0u64;
        search_paths(&cfg, &mut |ev| {
            if matches!(ev, dripgrep::model::SearchEvent::Match { .. }) {
                hits += 1;
            }
        })
        .expect("search");
        divan::black_box(hits)
    });
}

#[divan::bench]
fn catalog_metadata_fast(bencher: Bencher) {
    let fx = build_fixtures();
    let cfg = SearchConfig::new(
        "",
        vec![
            fx.parquet_path.clone(),
            fx.jsonl_path.clone(),
            fx.zip_path.clone(),
        ],
    );

    bencher.bench(|| {
        let mut entries = 0u64;
        catalog_paths(&cfg, &mut |_| {
            entries += 1;
        })
        .expect("catalog");
        divan::black_box(entries)
    });
}

fn main() {
    divan::main();
}
