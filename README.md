<div align="center">
  <img src="https://raw.githubusercontent.com/jonasfoe/dripgrep/main/assets/logo.svg" alt="dripgrep logo" width="80" />
  <h1>dripgrep</h1>
  <p>
    <code>ripgrep</code>-class search for structured data — dripping with speed. Wring schema and value matches out of Parquet, Arrow, DuckDB, SQLite, Excel, and text streams in milliseconds.
  </p>
  <p>
    <a href="#current-scope"><img src="https://img.shields.io/badge/Parquet-50ABF1?style=flat-square" alt="Apache Parquet" /></a>
    <a href="#current-scope"><img src="https://img.shields.io/badge/Arrow_%2F_Feather-1E293B?style=flat-square" alt="Apache Arrow / Feather" /></a>
    <a href="#current-scope"><img src="https://img.shields.io/badge/DuckDB-FFF000?style=flat-square" alt="DuckDB" /></a>
    <a href="#current-scope"><img src="https://img.shields.io/badge/SQLite-003B57?style=flat-square" alt="SQLite" /></a>
    <a href="#current-scope"><img src="https://img.shields.io/badge/Excel_(.xlsx)-217346?style=flat-square" alt="Excel (.xlsx)" /></a>
    <a href="#current-scope"><img src="https://img.shields.io/badge/CSV_%2F_TSV-475569?style=flat-square" alt="CSV / TSV" /></a>
    <a href="#current-scope"><img src="https://img.shields.io/badge/JSONL_%2F_JSON-334155?style=flat-square" alt="JSONL / JSON" /></a>
    <a href="#current-scope"><img src="https://img.shields.io/badge/.gz_Streams-64748B?style=flat-square" alt="Gzip Streams" /></a>
    <a href="#current-scope"><img src="https://img.shields.io/badge/%2B_more…-06B6D4?style=flat-square" alt="and many more" /></a>
  </p>
  <p>
    <a href="#ai-native-development"><img src="https://img.shields.io/badge/development-AI--native-06B6D4?style=flat-square" alt="AI-Native Development" /></a>
    <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-0F172A?style=flat-square" alt="MIT License" /></a>
  </p>
</div>

<p align="center">
  <img src="https://raw.githubusercontent.com/jonasfoe/dripgrep/main/assets/demo-cli.gif" alt="dripgrep CLI demo — cross-format search, instant schema discovery, and typed --where tracing inside archives" width="860" />
  <br />
  <sub><em>Searching Parquet, Arrow/Feather, DuckDB, SQLite, Excel, CSV, <code>.zst</code> streams, and <code>.tar</code>/<code>.zip</code> archives in one pass — cross-format grep, <code>--schema-only</code> schema mapping, and typed <code>--where</code> tracing.</em></sub>
</p>

## Installation

### Python (`uvx` / `pip`, no Rust toolchain required)

```bash
# Run directly without installing
uvx dripgrep "email" ./testdata

# Or install globally
uv tool install dripgrep
# or: pip install dripgrep
```

### Cargo / Rust

```bash
# Install from crates.io (includes bundled DuckDB, SQLite, Parquet, Arrow, Excel, CSV/JSONL)
cargo install dripgrep

# Or download a prebuilt binary from GitHub Releases via cargo-binstall
cargo binstall dripgrep

# Lightweight pure-Rust build (skips compiling bundled libduckdb C++)
cargo install dripgrep --no-default-features
```

### From GitHub / Local Source

Requires a Rust toolchain (`rustup` / `cargo`, MSRV 1.89, edition 2024).

```bash
# Install directly from GitHub
cargo install --git https://github.com/jonasfoe/dripgrep

# Or install from a local clone
git clone https://github.com/jonasfoe/dripgrep.git
cd dripgrep
cargo install --path .
```

To try it out without installing:

```bash
cargo run --release -- --help
cargo run --release -- "email" ./testdata
```

## Current Scope

- **Formats:** Apache Parquet (`.parquet`), Apache Arrow IPC (`.arrow`, `.arrows`, `.ipc`, `.feather`), DuckDB (`.duckdb`, `.ddb`, magic-sniffed `.db`, plus encrypted DuckDB via `ENCRYPTION_KEY`), SQLite (`.sqlite`, `.sqlite3`, magic-sniffed `.db` with `?mode=ro&immutable=1` busy fallback), Excel (`.xlsx` multi-sheet workbooks, including password-protected Agile / Office 2007 workbooks), streaming CSV/TSV (`.csv`, `.tsv`, `.csv.gz`/`.zst`, `.tsv.gz`/`.zst`), streaming JSONL/NDJSON (`.jsonl`, `.ndjson`, `.jsonl.gz`/`.zst`, `.ndjson.gz`/`.zst`), opt-in JSON (`.json`, `.json.gz`/`.zst`, off by default — enable with `-t json`) including multi-member / BGZF `.gz` and Zstandard `.zst` streams, plus systematic archive exploration: uncompressed archives (`.tar`, `Stored` `.zip`, `.mzpeak` with `mzpeak_index.json` metadata) enabled by default via zero-extraction reads, and opt-in compressed archives (`Deflate`/`Zstd`/encrypted `.zip`, `.tar.gz`/`.tgz`, `.tar.zst`/`.tzst`) via `-z`/`--search-zip` (or auto-enabled when passed as an explicit file argument).
- **Search targets:** Schema column and nested `Struct`/JSON object field names (`field_path`), file/container metadata (`key`/`value`, plus SQLite/DuckDB table names and `.xlsx` sheet names), UTF-8 text values (`Utf8`, `LargeUtf8`, `Utf8View`, `Dictionary`, SQLite/DuckDB `TEXT`/`VARCHAR`, DuckDB `VARIANT` text/object/array values, Excel strings) top-level and inside nested Parquet/Arrow/DuckDB (`Struct`, `List`, `LargeList`, `FixedSizeList`, `ListView`, `Map`) or nested JSONL structures using the unified `.name` / `[]` / `[].key` / `[].value` path model, opt-in non-text scalar pattern scanning (`--all-types` for numbers, booleans, dates, and scalar `VARIANT`), plus typed `COLUMN_GLOB:VALUE` predicates (`--where`, supporting integers, floats, booleans, SQLite `0/1` bools, `VARIANT`, and strings without brittle CSV type inference). See [docs/SPEC.md](docs/SPEC.md) for the full coordinate, filtering, and format matrix specification.
- **Regex engine:** Full Rust `regex` syntax, plus `--ignore-case`, `--smart-case`, and `--fixed-strings`
- **Concurrency & scheduling:** Streaming parallel directory traversal (`ignore::WalkBuilder::build_parallel`), a breadth-first 4-tier LPT priority work queue (`ParquetRowGroup` > loose filesystem files > open random-access archive members > unopened archives) across fixed worker threads (`-j` / `--threads`, default auto; `-j 1` for deterministic sequential order) so idle workers fan out inside `.zip`/`.mzpeak`/`.tar` containers without starving filesystem files, shared `ArrowReaderMetadata` Parquet row-group fan-out, `EngineBudget` concurrency permits for heavy engines, and concurrency-bounded temp spill guards (`2 GiB` global ceiling) with prompt cancellation / `BrokenPipe` propagation
- **Defaults:** Searches schema, metadata, text values, `.gz`/`.zst` streams, and uncompressed archives together; does **not** respect `.gitignore` by default (use `--respect-gitignore` to opt in); use `-z`/`--search-zip` to recurse into compressed archives, `--no-archives` to disable all archive exploration, `--no-text` to skip text-based formats (`.csv`, `.tsv`, `.jsonl`, `.json`, including `.gz`/`.zst` streams and archived copies) and search binary formats only, or `-t`/`-T` (`--type-list`) to filter formats

## Usage

```bash
# Search schema and text values in the current directory
dripgrep "email"

# Case-insensitive regex search on a specific directory using 4 threads
dripgrep -j 4 -i "germany|france" ./testdata

# Restrict search to specific columns or nested paths (values only)
dripgrep --values-only -c email -c address.city "berlin" ./testdata

# Schema-only search (decodes Parquet metadata without scanning row data)
dripgrep --schema-only "first_name" ./testdata

# Metadata-only search (Parquet/Arrow key-value metadata, no row scan)
dripgrep --metadata-only "author" ./testdata

# Typed column:value trace across mixed types (skips files lacking matching columns)
dripgrep --where "user_id*:1000" ./testdata

# Repeatable --where predicates (ANDed on the same row)
dripgrep --where "user_id*:1000" --where "status:failed" ./testdata

# Skip text-based formats (CSV/TSV/JSONL/JSON, including .gz/.zst streams and archived copies) and search binary formats only
dripgrep --no-text "email" ./testdata

# Also regex/literal-search non-text scalar columns (numbers, booleans, dates, scalar VARIANT)
dripgrep --all-types "^36$" ./testdata

# Inspect supported formats or filter by format type (-t / -T)
dripgrep --type-list
dripgrep -t parquet -t json "berlin" ./testdata
dripgrep -T csv "berlin" ./testdata

# Streaming NDJSON output capped at 5 matches per file
dripgrep --json -m 5 "gmail" ./testdata

# Also explore compressed archives (.zip Deflate/Zstd, .tar.gz, .tgz, .tar.zst)
dripgrep -z "email" ./backups

# Skip all archives (while keeping single-file .gz/.zst streams active)
dripgrep --no-archives "email" ./backups

# Search password-protected .zip, .xlsx, and .duckdb files via a password file or defaults
dripgrep -z --password-file ~/.config/dripgrep-passwords.txt --try-default-passwords "budget" ./finance
```

### Example Output

**Terminal (default when stdout is a TTY, or force with `--heading`):**

```text
data/users.parquet
  [schema] email (Utf8)
  2:email: bob+email@berlin.de
  41:notes: Contact via email
```

**Piped / bash-friendly (default when stdout is piped, or force with `--no-heading`):**

Every line is self-contained (with no blank separator lines and newlines escaped) so standard tools like `grep`, `awk`, `cut`, and `wc -l` work directly:

```text
data/users.parquet:[schema]:email (Utf8)
data/users.parquet:2:email: bob+email@berlin.de
data/users.parquet:41:notes: Contact via email
```

**Streaming NDJSON (`--json`):**

Each file emits a `begin` frame, zero or more `match` frames (`kind: "schema"` or `kind: "value"`), and an `end` summary frame (or a non-fatal `warning` frame if an individual file fails to parse):

```json
{"type":"begin","path":"data/users.parquet","format":"parquet"}
{"type":"match","path":"data/users.parquet","table":null,"kind":"schema","column":"email","data_type":"Utf8","spans":[{"start":0,"end":5}]}
{"type":"match","path":"data/users.parquet","table":null,"kind":"value","row":2,"column":"email","value":"bob+email@berlin.de","spans":[{"start":4,"end":9}]}
{"type":"end","path":"data/users.parquet","stats":{"schema_matches":1,"value_matches":1,"rows_scanned":1000,"columns_scanned":2}}
```

## Options & Exit Codes

| Flag | Description |
| --- | --- |
| `-i`, `--ignore-case` | Case-insensitive matching |
| `-S`, `--smart-case` | Case-insensitive unless pattern has uppercase characters |
| `-F`, `--fixed-strings` | Treat pattern as a literal string |
| `--scope <SCOPE>` | Composable search scopes (`all`, `schema`, `tables`, `values`, `metadata`; repeatable or comma-separated) |
| `--schema-only` | Shorthand for `--scope schema`: search table/sheet names and column/nested field names only |
| `--values-only` | Shorthand for `--scope values`: search text cell values only |
| `--metadata-only` | Shorthand for `--scope metadata`: search file/container KV metadata entries only |
| `--where <COL:VALUE>` | Typed `COLUMN_GLOB:VALUE` predicate (repeatable, ANDed per row; skips `PATTERN`) |
| `-c`, `--column <GLOB>` | Restrict search to columns matching `GLOB` (case-sensitive, supports nested paths like `address.city` and Parquet leaf pruning; repeatable) |
| `--icolumn <GLOB>` | Restrict search to columns matching `GLOB` (case-insensitive, supports nested paths; repeatable) |
| `-m`, `--max-count <N>` | Stop searching a file after `N` matches |
| `--max-field-depth <N>` | Maximum nested field depth to descend (`0` = top-level only; default safety cap `64` emits a warning when exceeded) |
| `--heading` | Group matches under file paths (default on a TTY) |
| `--no-heading` | Prefix every match line with its file path (default when piped) |
| `--color <WHEN>` | Controls ANSI color output (`auto`, `always`/`ansi`, `never`; defaults to `auto` on TTY, honors `NO_COLOR` and `TERM=dumb`, ignored with `--json`) |
| `--json` | Emit streaming NDJSON events |
| `--respect-gitignore` | Respect `.gitignore` / `.ignore` rules (disabled by default) |
| `--no-text` | Skip text-based formats (`.csv`, `.tsv`, `.jsonl`, `.json`), including compressed `.gz`/`.zst` streams and archived copies, searching binary formats only |
| `--all-types` | Also pattern-search non-text scalar values (numbers, booleans, dates, scalar `VARIANT`) |
| `-t`, `--type <TYPE>` | Search only files matching `TYPE` (repeatable; e.g. `-t parquet`, `-t json`) |
| `-T`, `--type-not <TYPE>` | Exclude files matching `TYPE` (repeatable; e.g. `-T csv`) |
| `--type-list` | Print all supported format types and extensions (combine with `--json` for machine output) |
| `-z`, `--search-zip` | Search inside compressed archives (`Deflate`/`Zstd`/encrypted `.zip`, `.tar.gz`/`.tgz`, `.tar.zst`/`.tzst`; uncompressed `.tar`/`Stored` `.zip`/`.mzpeak` and single-file `.gz`/`.zst` streams are searched by default) |
| `--no-archives` | Disable all archive container traversal (including default uncompressed `.tar`/`.zip`/`.mzpeak` and explicit archive paths; single-file `.gz`/`.zst` streams still run) |
| `--max-archive-member-size <SIZE>` | Maximum decompressed/extracted bytes per archive member (`512M` default, `0` = unlimited; zero-copy `Stored` Parquet/Arrow/XLSX exempt) |
| `--max-archive-depth <N>` | Maximum nested archive recursion depth (`1` default; inner `.gz`/`.zst` on a data file does not consume archive depth) |
| `--password <RULE>` | Password rule (`<GLOB>:<PASSWORD>` or fallback `<PASSWORD>`, repeatable; prefer `--password-file` for real secrets) |
| `--password-file <FILE>` | File with one password rule per line (`#` comments and blank lines ignored; repeatable; also via `DRIPGREP_PASSWORD_FILE` / `DRIPGREP_PASSWORDS`) |
| `--try-default-passwords` | Try conservative built-in default passwords (Excel's `VelvetSweatshop`, `""`, `password`, `1234`, `123456`) after user-supplied rules |
| `-j`, `--threads <NUM>` | Worker thread count (`0` = auto, `1` = sequential) |

**Exit codes** (matching `ripgrep`):
- `0`: One or more matches found (or clean exit on `BrokenPipe`, e.g. `dripgrep ... | head`)
- `1`: No matches found
- `2`: Invalid arguments/pattern or fatal I/O error

## VS Code / VSCodium Extensions (Drip Ecosystem)

Use `dripgrep` directly inside VS Code, VSCodium, or Cursor with the companion extensions (`code --install-extension dripgrep.drip-suite` for the all-in-one pack, or install individually):

<p align="center">
  <img src="https://raw.githubusercontent.com/jonasfoe/drip-suite/main/images/screenshot-suite.png" alt="Drip Suite — DripGrep Data Search, DripView + @dripview AI, and DripDB in VS Code" width="860" />
  <br />
  <sub><em>DripGrep searching formats and live databases (left), DripView inspecting tables and SQL with <code>@dripview</code> AI (center/right), and DripDB connecting live MySQL &amp; PostgreSQL.</em></sub>
</p>

<details>
<summary><strong>▶ Watch the 2-minute VS Code ecosystem walkthrough (DripGrep + DripView + DripDB)</strong></summary>

<p align="center">
  <a href="https://github.com/user-attachments/assets/18856807-bc88-4644-b72c-54ca81bec99d">
    <img src="https://raw.githubusercontent.com/jonasfoe/drip-suite/main/images/walkthrough-poster.png" alt="2-minute ecosystem walkthrough video (DripGrep + DripView + DripDB)" width="780" />
  </a>
  <br />
  <sub><em>2-minute walkthrough (1080p MP4) — Cross-format search in DripGrep, jump-to-row trace into DripView, <code>@dripview</code> AI Postgres join &amp; chart, and live DripDB browsing. Click the preview to watch.</em></sub>
</p>

</details>

| Project | Role | Links |
| --- | --- | --- |
| **`dripgrep` CLI** *(this package)* | Fast Rust CLI & Python (`uvx dripgrep`) search engine | [GitHub](https://github.com/jonasfoe/dripgrep) |
| **Drip Suite** | All-in-one VS Code Extension Pack (`dripgrep.drip-suite`) | [VS Code Marketplace](https://marketplace.visualstudio.com/items?itemName=dripgrep.drip-suite) · [Open VSX](https://open-vsx.org/extension/dripgrep/drip-suite) · [GitHub](https://github.com/jonasfoe/drip-suite) |
| **DripGrep** | `Ctrl+Shift+F`-style Data Search sidebar powered by `dripgrep` (`dripgrep.dripgrep`) | [VS Code Marketplace](https://marketplace.visualstudio.com/items?itemName=dripgrep.dripgrep) · [Open VSX](https://open-vsx.org/extension/dripgrep/dripgrep) · [GitHub](https://github.com/jonasfoe/dripgrep-vscode) |
| **DripView** | DuckDB, Parquet, Arrow, SQLite, Excel & CSV/TSV viewer + `@dripview` AI (`dripgrep.dripview`) | [VS Code Marketplace](https://marketplace.visualstudio.com/items?itemName=dripgrep.dripview) · [Open VSX](https://open-vsx.org/extension/dripgrep/dripview) · [GitHub](https://github.com/jonasfoe/dripview) |
| **DripDB** | Optional MySQL & PostgreSQL connection provider for DripGrep & DripView (`dripgrep.dripdb`) | [VS Code Marketplace](https://marketplace.visualstudio.com/items?itemName=dripgrep.dripdb) · [Open VSX](https://open-vsx.org/extension/dripgrep/dripdb) · [GitHub](https://github.com/jonasfoe/dripgrep-vscode-db) |

## Planned Backlog

- Additional formats: data-lake/Hadoop containers (Apache ORC `.orc` via `orc-rust`, Apache Avro `.avro`) and bioinformatics/scientific containers (`noodles`/`oxbow`, `zarrs`, `hdf5`)
- Opt-in `--binary-as-utf8` flag for raw `Binary` columns
- Parquet micro-optimizations (row-group min/max stats pruning, dictionary-page scanning)

## AI-Native Development

This project is built using an **AI-native workflow**: AI coding agents write a large share of the implementation, while architecture, design decisions, review, and automated verification are human-directed. Every change is still expected to meet normal engineering standards — clean architecture, strict typing, tests, and real verification against actual data files.

**Contributions:** AI-assisted PRs and issues are explicitly welcome (see [CONTRIBUTING.md](CONTRIBUTING.md)). The bar is the same regardless of how the code was written: keep changes focused, make sure tests and checks pass, and be able to explain and stand behind what you submit.

If you prefer software developed strictly without AI assistance, this probably isn't the project for you — no hard feelings.

## Acknowledgments & Licenses

`dripgrep` stands on the shoulders of these open-source projects:

- **[ripgrep](https://github.com/BurntSushi/ripgrep)** (Andrew Gallant / BurntSushi) — CLI ergonomics, exit codes, streaming `--json` event model, and direct reuse of `ignore`, `globset`, and `csv`.
- **[Apache Arrow® & Apache Parquet® (`arrow-rs`)](https://github.com/apache/arrow-rs)** — Native columnar, IPC/Feather, and Parquet readers (`Apache-2.0`).
- **[DuckDB](https://duckdb.org/)** (`duckdb-rs`) — Read-only embedded DuckDB database scanning (`MIT`).
- **[SQLite](https://www.sqlite.org/)** (`rusqlite`) — Read-only SQLite scanning (`MIT` / Public Domain).
- **[calamine](https://github.com/tafia/calamine)** — Pure-Rust Excel `.xlsx` reader (`MIT`).

Licensed under the [MIT License](LICENSE). See [THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md) for upstream attributions and Apache Arrow `NOTICE` notices.
