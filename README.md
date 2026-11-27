# dripgrep (`dg`)

`ripgrep`-inspired search for structured columnar data.

## Current Scope

- **Formats:** Apache Parquet (`.parquet`) and Apache Arrow IPC (`.arrow`, `.arrows`, `.ipc`, `.feather`)
- **Search targets:** Schema column names + UTF-8 text columns (`Utf8`, `LargeUtf8`, `Utf8View`, and `Dictionary<_, Utf8|LargeUtf8|Utf8View>`)
- **Regex engine:** Full Rust `regex` syntax, plus `--ignore-case`, `--smart-case`, and `--fixed-strings`
- **Parallelism:** Shared `rayon` worker pool across files and Parquet row-group chunks (`-j` / `--threads`, default auto; `-j 1` for sequential deterministic order)
- **Defaults:** Searches both schema and text values together; does **not** respect `.gitignore` by default (use `--respect-gitignore` to opt in)

## Usage

```bash
# Search schema and text values in the current directory
dg "email"

# Case-insensitive regex search on a specific directory using 4 threads
dg -j 4 -i "germany|france" ./testdata

# Schema-only search (decodes metadata only for Parquet)
dg --schema-only "first_name" ./testdata

# Streaming NDJSON output for editor/tool integrations
dg --json -m 5 "gmail" ./testdata
```

## Planned Backlog

- Additional formats: CSV/TSV, JSONL, DuckDB
- Format filtering: `--no-text` (skip uncompressed plain-text formats) and `-t`/`-T` format include/exclude flags
- Opt-in `--binary-as-utf8` flag for raw `Binary` columns
- Nested text traversal (`List`, `Struct`, `Map`)
- Parquet micro-optimizations (row-group min/max stats pruning, dictionary-page scanning)
