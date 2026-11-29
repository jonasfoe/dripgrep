# Changelog

All notable changes to `dripgrep` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.0] - 2026-11-29

### Added
- **Multi-format structured search:** Apache Parquet (`.parquet`), Apache Arrow IPC / Feather (`.arrow`, `.arrows`, `.ipc`, `.feather`), DuckDB (`.duckdb`, `.ddb`, magic-sniffed `.db` behind default-enabled `duckdb` Cargo feature), SQLite (`.sqlite`, `.sqlite3`, magic-sniffed `.db` with `?mode=ro&immutable=1` busy-lock fallback), Excel (`.xlsx` multi-sheet workbooks), streaming CSV/TSV (`.csv`, `.tsv`, `.csv.gz`, `.tsv.gz`), streaming JSONL/NDJSON (`.jsonl`, `.ndjson`, `.jsonl.gz`, `.ndjson.gz`), and opt-in JSON (`.json`, `.json.gz`, `-t json`), including multi-member / BGZF `.gz` streams.
- **Scopes & coordinates:** Simultaneous schema, metadata (`--metadata-only`), and UTF-8 text value search (flat and nested `Struct`/`List`/`Map`/`VARIANT` structures) with structured `(file, table, row, column, field_path, spans)` coordinates.
- **Typed `--where` & `--all-types`:** Repeatable `COLUMN_GLOB:VALUE` predicates with same-row `AND` semantics and zero-row schema skipping, plus `--all-types` for pattern-searching non-text scalars.
- **Regex & filtering:** Rust `regex` engine with `-i`/`--ignore-case`, `-S`/`--smart-case`, `-F`/`--fixed-strings`, `-c`/`--column`, `-m`/`--max-count`, `--no-text`, `-t`/`-T`, `--type-list` (`--json`), and opt-in `--respect-gitignore`.
- **Parallelism & output:** Streaming parallel directory walk (`ignore`), LPT priority scheduler (`-j`/`--threads`), Parquet row-group fan-out, `EngineBudget` concurrency gating, TTY `--heading` / piped `--no-heading` output, streaming `--json` NDJSON events, and `ripgrep`-compatible exit codes (`0`/`1`/`2`) + `BrokenPipe` handling.
- **Packaging:** Cargo crates.io & `cargo-binstall` metadata, Maturin `bindings = "bin"` (`pyproject.toml`) for `uvx`/`pip` wheels, and `THIRD_PARTY_NOTICES.md`.
