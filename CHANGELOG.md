# Changelog

All notable changes to `dripgrep` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.0] - 2026-12-01

### Added
- **Canonical coordinate & nesting specification ([`docs/SPEC.md`](docs/SPEC.md)):** Documented `--json` NDJSON vs. human output guarantees, unified 2-primitive `field_path` rules, `table` naming conventions, column filtering, depth bounds, and the per-format capability matrix.
- **Path, glob & subtree `-c`/`--column` and `--icolumn`:** `-c`/`--column <GLOB>` (case-sensitive) and `--icolumn <GLOB>` (case-insensitive) now support nested paths (e.g., `-c address.city`, `-c "*.city"`, `-c "tags[].name"`), container subtree inheritance, glob patterns across all formats, and leaf-level Parquet I/O pruning via `ProjectionMask::leaves`.
- **Nested field depth guard (`--max-field-depth <N>`):** Added `--max-field-depth` (`0` = top-level columns only) with an implicit safety cap of `64` that emits one non-fatal `SearchEvent::Warning` per truncated file (silent when `--max-field-depth` is set explicitly).
- **DuckDB nested `STRUCT`/`LIST`/`ARRAY`/`MAP` parity:** DuckDB nested columns now stream via Arrow into the shared nested matching engine, producing identical `field_path`, schema matches, `-c`, `--icolumn`, `--where`, and `--all-types` behavior as Parquet, Arrow IPC, and JSONL.
- **Container `ChunkReader` slice foundation (`docs/SPEC.md` §9):** Added bounded `FileSlice` (`ChunkReader`), `ByteRange`, container table-path normalization, table-scoped metadata matching, and member-scoped Parquet scanning / row-group fan-out so future uncompressed Parquet-in-ZIP adapters (e.g., `mzPeak`) can reuse zero-extraction Parquet scanning.

### Changed
- **Unified Arrow `Map` `field_path` notation:** Switched `Map<K, V>` `field_path` segments from `key`/`value` to `[].key`/`[].value` (matching list/collection wildcard semantics so all within-row nesting collapses to `.name` and `[]`).
- **Stricter bracket join in `field_path` formatting:** Only `[]` segments attach without a separating `.` (so literal field names starting with `[` like `[weird]` render as `col.[weird]` rather than `col[weird]`).

## [0.1.0] - 2026-11-30

### Added
- **Multi-format structured search:** Apache Parquet (`.parquet`), Apache Arrow IPC / Feather (`.arrow`, `.arrows`, `.ipc`, `.feather`), DuckDB (`.duckdb`, `.ddb`, magic-sniffed `.db` behind default-enabled `duckdb` Cargo feature), SQLite (`.sqlite`, `.sqlite3`, magic-sniffed `.db` with `?mode=ro&immutable=1` busy-lock fallback), Excel (`.xlsx` multi-sheet workbooks), streaming CSV/TSV (`.csv`, `.tsv`, `.csv.gz`, `.tsv.gz`), streaming JSONL/NDJSON (`.jsonl`, `.ndjson`, `.jsonl.gz`, `.ndjson.gz`), and opt-in JSON (`.json`, `.json.gz`, `-t json`), including multi-member / BGZF `.gz` streams.
- **Scopes & coordinates:** Simultaneous schema, metadata (`--metadata-only`), and UTF-8 text value search (flat and nested `Struct`/`List`/`Map`/`VARIANT` structures) with structured `(file, table, row, column, field_path, spans)` coordinates.
- **Typed `--where` & `--all-types`:** Repeatable `COLUMN_GLOB:VALUE` predicates with same-row `AND` semantics and zero-row schema skipping, plus `--all-types` for pattern-searching non-text scalars.
- **Regex & filtering:** Rust `regex` engine with `-i`/`--ignore-case`, `-S`/`--smart-case`, `-F`/`--fixed-strings`, `-c`/`--column`, `-m`/`--max-count`, `--no-text`, `-t`/`-T`, `--type-list` (`--json`), and opt-in `--respect-gitignore`.
- **Parallelism & output:** Streaming parallel directory walk (`ignore`), LPT priority scheduler (`-j`/`--threads`), Parquet row-group fan-out, `EngineBudget` concurrency gating, TTY `--heading` / piped `--no-heading` output, streaming `--json` NDJSON events, and `ripgrep`-compatible exit codes (`0`/`1`/`2`) + `BrokenPipe` handling.
- **Packaging:** Cargo crates.io & `cargo-binstall` metadata, Maturin `bindings = "bin"` (`pyproject.toml`) for `uvx`/`pip` wheels, and `THIRD_PARTY_NOTICES.md`.
