<div align="center">
  <img src="assets/logo.svg" alt="dripgrep logo" width="80" />
  <h1>dripgrep (<code>dg</code>)</h1>
  <p>
    <code>ripgrep</code>-class search for structured data — dripping with speed. Wring schema and value matches out of Parquet, Arrow, and DuckDB in milliseconds.
  </p>
  <p>
    <a href="#ai-native-development">
      <img src="https://img.shields.io/badge/development-AI--native-06B6D4?style=flat-square" alt="AI-Native Development" />
    </a>
  </p>
</div>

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

## AI-Native Development

This project is built using an **AI-native workflow**: AI coding agents write a large share of the implementation, while architecture, design decisions, review, and automated verification are human-directed. Every change is still expected to meet normal engineering standards — clean architecture, strict typing, tests, and real verification against actual data files.

**Contributions:** AI-assisted PRs and issues are explicitly welcome (see [CONTRIBUTING.md](CONTRIBUTING.md)). The bar is the same regardless of how the code was written: keep changes focused, make sure tests and checks pass, and be able to explain and stand behind what you submit.

If you prefer software developed strictly without AI assistance, this probably isn't the project for you — no hard feelings.
