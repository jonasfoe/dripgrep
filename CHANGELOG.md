# Changelog

All notable changes to `dripgrep` will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.9.1] - 2027-01-01

### Changed
- **Updated format parsers:** Upgraded `hdf5-pure` to 0.49, `arrow`/`parquet` to 60.3, `calamine` to 0.41, `sevenz-rust2` to 0.30, and `lzma-rust2` to 0.27.

### Fixed
- **Archive member size cap enforcement and manifest errors:** Enforced `--max-archive-member-size` uniformly across zero-copy `Stored` ZIP, uncompressed TAR, and nested archive members (no longer exempting oversized Parquet, Arrow IPC, or Excel entries), and reported `member_too_large` / read errors from `.mzpeak` and `.tacozip` JSON manifests instead of dropping them silently.
- **HDF5 datatype formatting, categorical head cap, and cyclic group bound:** Widened HDF5 bit-width formatting for `FixedPoint` and `FloatingPoint` types to 64-bit arithmetic to avoid overflow on large byte sizes, enforced the 1M-element safety cap on categorical `categories` datasets in `--head` / MCP `head`, and capped total visited HDF5 groups at 4,096 (with a `depth_truncated` warning) to prevent exponential hangs on cyclic hard links.
- **NUL byte rejection in virtual and container paths:** Rejected embedded NUL bytes in archive member paths, HDF5/container table paths, and MCP `paths` arguments before filesystem or virtual `!/` resolution.
- **MCP 64 KiB output budget and wide-table truncation:** Truncated oversized warning paths and messages, reserved warnings and footer space inside the 64 KiB MCP response limit across all tools, and avoided emitting orphan headers when the first line of a wide multi-byte table in `head` or `catalog` exceeds the budget.
- **Exact `--where` numeric matching:** Prevented finite `f64` values larger than `f32::MAX` from overflowing to `±Infinity` and falsely matching infinite `Float32` cells, and added exact `i128`/`u128` comparison (without lossy `f64` fallback) when matching text and `Decimal128`/`Decimal256` cells.

## [0.9.0] - 2026-12-29

### Added
- **`.geoparquet` file discovery:** Recognized `.geoparquet` files as Parquet across directory walks, archive members, and CLI/MCP tooling.
- **`-d` / `--maxdepth` aliases:** Added `-d` and hidden `--maxdepth` aliases for `--max-depth` to match `ripgrep`.
- **`--mcp-allow-any-path` flag:** Opt-in `--mcp` mode flag for externally sandboxed agents so explicit tool `paths` may access any filesystem path while omitted `paths` still default to configured roots/`cwd`. `initialize` instructions and `tools/list` schemas reflect `--mcp-allow-any-path` and list configured root labels when multiple roots are pinned.

### Security
- **Enforced `--max-archive-member-size` on inflated text members:** Bounded post-decompression bytes for `.gz` and `.zst` text members inside archives so highly compressible payloads cannot bypass the size cap.

### Fixed
- **Exact 64-bit integer `--where` matching:** Prevented `f64` precision-loss false matches above `2^53` in CSV/TSV, JSON/JSONL, SQLite, DuckDB, Excel, and HDF5 `--where` filters.
- **Parquet `--where` glob-prefix pruning:** Stopped case-sensitive prefix extraction at `[`, `]`, `{`, `}`, and `\` so patterns like `[A-Z]*` and `{prod,stage}*` are not falsely pruned.
- **DuckDB mixed nested + `DECIMAL`/`VARIANT` `--where`:** Supported Arrow `Decimal128`/`Decimal256` predicates and projected non-nested unstreamable columns as `VARCHAR` when multi-clause `--where` touches nested columns.
- **HDF5 search edge cases:** Honored `--schema-only` on `--where`, gated metadata emission on empty `-c`/`--column` filters, enforced the 1M-element safety limit on 1D datasets and DataFrame columns (after compound schema/metadata emission), avoided decoding categorical `codes` when no category matches, and preserved `float32` precision.
- **Encrypted ZIP `archive!/member` password lookup & cache isolation:** Matched `archive!/member` rules and enclosing archive rules accurately and scoped cached archive passwords by nested archive chain.
- **MCP multi-root round-tripping, schema, and confinement hardening:** Disambiguated duplicate root basenames (`<parent>/<name>` / `#N`), round-tripped displayed `<label>/...` paths in tool calls, rejected outside-root paths uniformly before canonicalization, verified `capabilities.roots` is an object, advertised `hidden`/`glob`/`max_depth` on `head`, and rejected `max_columns_per_table: 0` in `catalog`.
- **MCP 64 KiB truncation UTF-8 panic:** Clamped byte limits to valid UTF-8 character boundaries before searching for newlines when truncating oversized MCP output.
- **Parallel cancellation and nested-archive spill deadlocks:** Fixed external cancellation deadlocks in `WorkQueue`/`EngineBudget` (and added periodic cancellation polling in the parallel receiver loop) and prevented re-entrant `TempSpillBudget` deadlocks on nested archives.
- **Catalog filtering and metadata preservation:** Cleared `-e` patterns in `--catalog`, preserved table `object_type` and single-table row counts when filtering with `-c`/`--icolumn`, kept matching tables when combining `--scope tables` with `-c`, and retained pending entries across non-fatal in-scan warnings.
- **`--where` fixed-string and scope handling:** Treated `*` and `?` literally in `--where` when `-F`/`--fixed-strings` is set, and rejected `--where` combined with scopes that exclude values (`--schema-only`, `--metadata-only`, or `--scope` without `values`).
- **Early cancellation counts and path validation:** Reconciled single-threaded and parallel summary counts with delivered events on early cancellation, and replaced a TOCTOU path-existence check with a single metadata lookup.
- **MCP pipelined tool calls during dynamic root discovery:** Queued `tools/call` requests arriving while a `roots/list` request is in flight and executed them in order once the client's roots response arrives.
- **Encrypted `.7z` password probing:** Drained unverified entry streams and tracked CRC verification before caching passwords so wrong passwords against encrypted-content `.7z` archives do not trigger false corrupt warnings or poison the password cache.
- **DuckDB encryption error detection:** Stripped the database path and matched specific encryption error phrases so corrupt or locked files in paths containing `"encrypt"` are no longer misclassified as encrypted.
- **SQLite streaming and broken virtual tables:** Streamed SQLite matches directly instead of buffering an entire database in memory (while still falling back to immutable read-only mode on file locks), and emitted a per-table warning and continued when a single broken or missing-module virtual table fails.
- **Excel `--schema-only` and `--catalog` header streaming:** Streamed only the first non-empty worksheet row in schema-only and catalog modes instead of materializing entire sheets in memory.
- **Parquet pruning bounds safety:** Used checked arithmetic and conversions when inspecting dictionary pages and row-group row counts to prevent wraparound on corrupt footers.
- **HDF5 max group depth warning:** Emitted a `depth_truncated` warning instead of silently stopping when HDF5 groups are nested deeper than 32 levels.
- **HDF5 compound variable-length member warnings & classification:** Classified non-string compound variable-length sequences as `array` (instead of `string`) and emitted an `unsupported_format` warning whenever embedded variable-length compound members are skipped during search or `--where` filtering.

## [0.8.0] - 2026-12-28

### Added
- **`ripgrep`-aligned CLI & MCP flags:** Added repeatable `-e`/`--regexp` (OR patterns, leading-dash safe), `-w`/`--word-regexp` (plus MCP `word_regexp`), `-g`/`--glob` / `--iglob` (include and `!negated` path globs; plus MCP `glob`), `-.`/`--hidden` (includes dot-directories like `.cache`/`.dvc` while skipping `.git`; plus MCP `hidden`), `-L`/`--follow` (CLI symlink following), `--max-depth` (plus MCP `max_depth`), `-q`/`--quiet`, `--no-messages`, and `--sort path`.
- **CLI `--stats` & scan/skip coverage reporting:** Added opt-in `--stats` across search, `--where`, `--catalog`, `--head`, `-l`, and `--count` to print per-format scanned counts and skipped counts (opt-in `.json`, compressed archives/members, filtered files, and unsupported data extensions such as `.xls`, `.xlsb`, `.ods`, `.orc`, `.avro`, `.vortex`, `.rds`, `.rdata`, `.sav`, `.dta`, `.sas7bdat`, `.mat`, NetCDF-3 `.nc`, and unrecognized `.db`) to `stderr` in human mode or as a trailing `{"type":"summary",...}` NDJSON frame with `--json`.
- **No-silent-drop warning codes & guarantees:** Added `permission_denied`, `unsupported_format`, and `excluded_by_filter` warning codes. Explicit file paths that cannot be scanned (unsupported extensions, unrecognized `.db`, classic NetCDF-3 `.nc`, or files excluded by `--no-text`/`-t`/`-T`/`--no-archives`) now always warn, top-level compressed archives skipped in directory walks without `-z` emit `compressed_archive_skipped`, and directory-walk I/O errors (such as `EACCES`) are surfaced instead of swallowed.
- **Self-advertising MCP tool definitions & coverage footers:** Generated exhaustive format/extension lists and canonical `types`/`exclude_types` JSON Schema `enum` values directly from `FORMAT_SPECS` and `ArchiveKind` in every MCP tool description (`catalog`, `head`, `search`, `where`), translated warning hints to MCP parameter names (`search_zip: true`, `max_field_depth`), appended a compact scan/skip coverage footer to every MCP response, and added a 0-match `all_types: true` hint when scanned files had no text columns.

### Changed
- **Explicit `.json` file paths auto-enable JSON:** Passing a `.json`, `.json.gz`, or `.json.zst` file path explicitly (CLI `<PATHS>...` or MCP `paths`) now searches it automatically (matching explicit compressed archives) unless excluded by `-T json` or `--no-text`; directory walks still skip plain `.json` by default and report it in `--stats` / MCP coverage.

### Fixed
- **Nonexistent explicit CLI paths exit `2`:** Passing a nonexistent file or directory path on the CLI now reports an error on `stderr` and exits `2` (matching `ripgrep`) instead of exiting `1` like zero matches.
- **UTF-8 BOM handling in JSON and JSONL:** Stripped optional leading UTF-8 BOMs (`0xEF 0xBB 0xBF`) in `.json` and `.jsonl` readers across search, `--where`, `--catalog`, and `--head` to match CSV/TSV handling.

## [0.7.1] - 2026-12-21

### Fixed
- **MCP lower-bound labeling for capped `count` and `matches` results:** Probing `cap + 1` matches internally in `search` and `where` now marks files that hit `max_matches_per_file` as `path: >=N` in `output_mode: "count"` (leaving exact-boundary matches unflagged) and annotates truncated file headers in `output_mode: "matches"` with footer guidance, while clarifying that `output_mode: "count"` is exact/uncapped when `max_matches_per_file` is omitted and that CSV/TSV `catalog` entries report `utf8` without type inference.

## [0.7.0] - 2026-12-20

### Added
- **Pipeline output flags (`-l` / `--files-with-matches` & `--count`) & MCP `output_mode`:** Added `ripgrep`-style matching-file listing (`-l` / `--files-with-matches`, stopping after each file's first match) and per-file match counts (`--count`, long-only since `-c` remains `--column`) across human output (heading-invariant), streaming NDJSON (`type: "file"` and `type: "count"`), archives, and `--where` searches, plus `output_mode: "matches" | "files" | "count"` on the MCP `search` and `where` tools.
- **Direct `archive!/member` path targeting (CLI & MCP):** Pass virtual `archive!/member` (and nested `outer!/inner!/member`) paths directly in CLI `<PATHS>...` and MCP `paths` across `search`, `--where`, `--catalog`, and `--head` to inspect a single member without scanning sibling entries or passing `-z`. Checks real paths on disk first before splitting right-to-left on `!/`, rejects empty or `..` traversal segments, and verifies outer archive confinement against MCP workspace roots.

## [0.6.0] - 2026-12-20

### Added
- **First-N-rows preview (`--head` & MCP `head`) and universal `--table <GLOB>`:** Preview the first rows (default `5`; override with `-m <N>` or MCP `limit`) across all supported formats and archives — including Parquet projection/`with_limit`, Arrow IPC, DuckDB, SQLite, Excel (`.xlsx`), HDF5 tabular datasets (skipping dense 2D+ matrices), CSV/TSV, JSONL, and opt-in JSON — rendered as aligned tables on a TTY, single-line TSV when piped or via MCP, and lossless NDJSON (`type: "head"`, preserving JSON `null` vs `""`) with `--json`. Also added repeatable case-insensitive `--table <GLOB>` (and MCP `tables`) filtering across `search`, `--where`, `--catalog`, and `--head`.
- **Read-only stdio MCP server (`--mcp` / `--mcp-root`) & Agent Skill:** Added a zero-dependency stdio JSON-RPC 2.0 MCP server exposing workspace-confined `catalog`, `head`, `search`, and `where` tools (with `readOnlyHint: true`, path canonicalization, dynamic MCP `roots/list` tracking when `--mcp-root` is omitted, grouped/sorted row-merged output for token efficiency, and output/match caps), plus an installable CLI agent skill at `skills/dripgrep/SKILL.md`.
- **Metadata-fast schema catalog (`--catalog`):** Print a compact overview of files, tables/sheets, sizes, zero-scan row counts (Parquet, DuckDB, HDF5), and column schemas without scanning row values, integrated across `--heading`, `--no-heading`, and `--json` (`type: "catalog"`). Composes with `--scope tables`, `-c`/`--icolumn`, `-t`/`-T`, `--no-text`, `-z`, and `-m <N>` (per-table column cap).
- **`.7z`, `.tar.bz2`, and `.tar.xz` archive support:** Added pure-Rust decompression (zero C dependencies) for `.7z` (including AES-256 encrypted headers and content via `--password`, `--password-file`, and `--try-default-passwords`), `.tar.bz2`/`.tbz2`/`.tbz`, and `.tar.xz`/`.txz` archives behind `-z` or explicit file paths.

## [0.5.0] - 2026-12-16

### Added
- **Opt-in binary/BLOB text search (`--binary-as-utf8`):** Search raw binary and BLOB columns (`Binary`, `LargeBinary`, `BinaryView`, `FixedSizeBinary`, SQLite/DuckDB `BLOB`) as strict UTF-8 text in both pattern and `--where` modes while skipping non-UTF-8 payloads.
- **Pure-Rust HDF5 support (`.h5`, `.hdf5`, `.h5ad`, `.h5mu`, `.loom`, `.nc`):** Added zero-C-dependency HDF5 searching via `hdf5-pure`, covering groups, AnnData/MuData DataFrames (categorical `{categories, codes}` and legacy `__categories`), Compound datasets, attributes (`--metadata-only`), and Deflate/LZF chunks (dense numeric matrices skipped by default unless `--all-types`).
- **TACO (`.tacozip`) container support:** Added `.tacozip` to zero-extraction ZIP container traversal alongside `.mzpeak`, searching inner Parquet/tabular entries and `COLLECTION.json` metadata by default.

### Changed
- **Parquet row-group pruning:** Added row-group skipping via all-null chunk detection, min/max column statistics and Bloom filters (`--where`), and dictionary-page scanning (for all-dictionary chunks), avoiding unnecessary data-page decoding across multi-row-group Parquet files.

## [0.4.0] - 2026-12-09

### Added
- **Composable `--scope <SCOPE>` flag:** Select one or more target scopes (`all`, `schema`, `tables`, `values`, `metadata`; repeatable or comma-separated such as `--scope schema,metadata` or `--scope tables`), with `--schema-only`, `--values-only`, and `--metadata-only` kept as convenience shorthands.

### Changed
- **First-class table/sheet schema matches emitted before columns (`kind: "table"`):** SQLite table names, DuckDB table names, and Excel worksheet names now match under `schema` / `tables` scope (instead of `metadata`) and are emitted in a first pass ahead of columns so multi-sheet workbooks and large databases always list all tables/sheets within `-m` / `--max-count` limits. `--metadata-only` is now scoped strictly to file/container key-value metadata.

## [0.3.3] - 2026-12-07

### Fixed
- **`serde_json` security update (`RUSTSEC-2026-0649` / `RUSTSEC-2026-0650`):** Upgraded `serde_json` to `>=1.0.157` to patch untrusted JSON parsing vulnerabilities.

## [0.3.2] - 2026-12-05

### Added
- **Terminal ANSI color output & `--color <WHEN>`:** Human-readable output now automatically highlights file paths, tables/sheets, row numbers, columns, `[schema]`/`[metadata]` tags, dim data types, warnings, and matched text spans when writing to a terminal (`--color auto`, honoring `NO_COLOR` and `TERM=dumb`). Pass `--color always` (or `ansi`) to force colors when piping, or `--color never` to disable; `--json` NDJSON output is always uncolored.

## [0.3.1] - 2026-12-04

### Fixed
- **Bundled SQLite security update (`CVE-2026-119375` / `RUSTSEC-2026-0459`):** Upgraded `rusqlite` to `0.43.0` (`libsqlite3-sys` `0.40.0`) to patch the medium-severity vulnerability in bundled C SQLite.

## [0.3.0] - 2026-12-02

### Added
- **Systematic archive exploration & Zstandard (`.zst`) streams:** Uncompressed containers (`.tar`, `Stored` `.zip`, `.mzpeak` with `mzpeak_index.json` metadata) are explored by default using zero-extraction reads, while `-z`/`--search-zip` (or passing a compressed archive file directly on the CLI) explores `Deflate`/`Zstd` `.zip`, encrypted ZipCrypto/AES `.zip`, `.tar.gz`/`.tgz`, and `.tar.zst`/`.tzst` archives. Single-file `.zst` streams (`.csv.zst`, `.tsv.zst`, `.jsonl.zst`, `.ndjson.zst`, `.json.zst`) are enabled by default.
- **Archive safety guardrails & breadth-first concurrency:** Added `--no-archives`, `--max-archive-member-size <SIZE>` (default `512M`, `0` = unlimited; zero-copy `Stored` Parquet/Arrow/XLSX exempt), and `--max-archive-depth <N>` (default `1`) plus a `2 GiB` concurrent temporary-spill ceiling and automatic skipping of non-data ZIP disguises (`.jar`, `.whl`, `.vsix`, `.docx`, `.pptx`, `.apk`, `.epub`), symlinks, and `..` traversal paths. Random-access `.zip`/`.mzpeak`/`.tar` members fan out across idle workers using a breadth-first 4-tier priority scheduler so queued filesystem files always run ahead of archive traversal.
- **Archive-ready password supply for encrypted `.zip`, `.xlsx`, and `.duckdb`:** Added `--password <RULE>` (`<GLOB>:<PASSWORD>` or fallback `<PASSWORD>`), `--password-file <FILE>`, `DRIPGREP_PASSWORD_FILE` / `DRIPGREP_PASSWORDS` environment support, and opt-in `--try-default-passwords` (conservative built-in defaults: Excel's `VelvetSweatshop`, `""`, `password`, `1234`, `123456`) to transparently decrypt encrypted ZIP entries, OOXML `.xlsx` workbooks (Agile and Office 2007 Standard), and encrypted `.duckdb` databases while caching verified archive passwords across concurrent workers.
- **Archive coordinate & warning-code contract (`--json` / `docs/SPEC.md`):** Added optional `archive_path` (`string[]`) on NDJSON events (omitted for non-archive files, cleanly separated from intra-file `table`), `!/` human output archive path rendering, and machine-readable `code` tags on warning events across all seven active codes (`encrypted`, `depth_truncated`, `locked`, `corrupt`, `compressed_archive_skipped`, `member_too_large`, and `archive_depth_exceeded`).

### Changed
- **`--no-text` binary-only behavior:** `--no-text` now skips all text-based formats (`csv`, `tsv`, `jsonl`, `json`) uniformly — including `.gz`/`.zst` compressed streams and archived copies — acting as a clean fast-path guard to search binary formats only.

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
