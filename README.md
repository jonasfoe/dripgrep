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
    <a href="#ai-coding-agents-mcp--skill"><img src="https://img.shields.io/badge/MCP_Server_(Read--Only)-10B981?style=flat-square" alt="Built-in Read-Only MCP Server" /></a>
    <a href="#current-scope"><img src="https://img.shields.io/badge/%2B_more…-06B6D4?style=flat-square" alt="and many more" /></a>
  </p>
  <p>
    <a href="https://github.com/jonasfoe/dripgrep/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/jonasfoe/dripgrep/ci.yml?branch=main&style=flat-square&label=CI" alt="CI" /></a>
    <a href="https://crates.io/crates/dripgrep"><img src="https://img.shields.io/crates/v/dripgrep?style=flat-square" alt="crates.io" /></a>
    <a href="https://pypi.org/project/dripgrep/"><img src="https://img.shields.io/pypi/v/dripgrep?style=flat-square" alt="PyPI" /></a>
    <a href="#ai-native-development"><img src="https://img.shields.io/badge/development-AI--native-06B6D4?style=flat-square" alt="AI-Native Development" /></a>
    <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-0F172A?style=flat-square" alt="MIT License" /></a>
  </p>
</div>

<p align="center">
  <img src="https://raw.githubusercontent.com/jonasfoe/dripgrep/main/assets/demo-cli.gif" alt="dripgrep CLI demo — cross-format search, instant schema discovery, --head table preview, and typed --where tracing inside archives" width="860" />
  <br />
  <sub><em>Searching Parquet, Arrow/Feather, DuckDB, SQLite, Excel, CSV, <code>.zst</code> streams, and <code>.tar</code>/<code>.zip</code> archives in one pass — cross-format grep, <code>--catalog</code> schema mapping, <code>--head</code> table preview, and typed <code>--where</code> tracing.</em></sub>
</p>

## Installation

| Method | Command |
| :--- | :--- |
| **Try instantly (`uvx`)** | `uvx dripgrep "email" ./testdata` |
| **Homebrew** *(macOS & Linux)* | `brew install jonasfoe/tap/dripgrep` |
| **winget** *(Windows)* | `winget install jonasfoe.dripgrep` |
| **Scoop** *(Windows)* | `scoop bucket add jonasfoe https://github.com/jonasfoe/scoop-bucket && scoop install dripgrep` |
| **Python (`uv` / `pip`)** | `uv tool install dripgrep` *(or `pip install dripgrep`)* |
| **Cargo** *(Rust)* | `cargo binstall dripgrep` *(or `cargo install dripgrep`)* |
| **MCP Server** *(Claude / Cursor / VS Code)* | `uvx dripgrep --mcp` *([setup →](#ai-coding-agents-mcp--skill))* |

<details>
<summary>Build from source, pure-Rust build (no DuckDB), or direct GitHub Releases binaries</summary>

- **Prebuilt archives:** Download `dripgrep-*.tar.gz` / `.zip` directly from [GitHub Releases](https://github.com/jonasfoe/dripgrep/releases).
- **Pure-Rust build (skips bundled `libduckdb` C++):**

```bash
cargo install dripgrep --no-default-features
```

- **From GitHub / local source** *(requires Rust MSRV 1.93, edition 2024)*:

```bash
# Directly from GitHub
cargo install --git https://github.com/jonasfoe/dripgrep

# Or from a local clone
git clone https://github.com/jonasfoe/dripgrep.git
cd dripgrep
cargo install --path .

# Try without installing
cargo run --release -- "email" ./testdata
```

</details>

## Current Scope

- **Formats:** Parquet, Arrow IPC / Feather, DuckDB, SQLite, Excel (`.xlsx`), HDF5 (`.h5`/`.h5ad`/`.h5mu`/`.loom`/NetCDF-4 `.nc`), CSV / TSV / JSONL, and `.json` (explicit paths auto-enabled; `-t json` in directory walks), including `.gz` / `.zst` streams.
- **Search targets:** Table/sheet names, schema column and nested field paths, file/container metadata, and text cell values (`--all-types` for scalars, `--binary-as-utf8` for raw binary/BLOB).
- **Filters & predicates:** Full Rust `regex` (`-i`, `-S`, `-F`), composable `--scope`, nested column globs (`-c` / `--icolumn`), and typed `--where` predicates.
- **Archives & encryption:** Zero-extraction reads for `.tar`, `Stored` `.zip`, `.mzpeak`, and `.tacozip`, opt-in compressed archives (`-z`), direct `archive!/member` targeting, and password support for encrypted `.zip`/`.7z`/`.xlsx`/`.duckdb`.
- **Speed & defaults:** Searches all scopes without `.gitignore` filtering by default via parallel scanning and Parquet row-group/column/Bloom/dictionary pruning; see [docs/SPEC.md](docs/SPEC.md) for the full format matrix.
- **AI agents (MCP & Skill):** Built-in read-only stdio MCP server (`--mcp`, exposing `catalog`, `head`, `search`, `where`) plus an installable CLI agent skill.

## Usage

```bash
# Search schema and text values in the current directory
dripgrep "email"

# Case-insensitive regex search on a specific directory using 4 threads
dripgrep -j 4 -i "germany|france" ./testdata

# Restrict search to specific columns or nested paths (values only)
dripgrep --values-only -c email -c address.city "berlin" ./testdata

# Print a metadata-fast schema catalog (file sizes, row counts where cheap, columns & types)
dripgrep --catalog ./testdata

# Table/sheet-only overview, or cap displayed columns per table with -m
dripgrep --catalog --scope tables ./testdata
dripgrep --catalog -m 10 ./testdata

# Preview the first 5 rows (or -m N / --table GLOB) across any format or archive
dripgrep --head -m 5 --table "Track" ./testdata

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

# Pipeline summary output: matching paths only (-l) or per-file match counts (--count)
dripgrep -l "email" ./testdata
dripgrep --count --where "status:failed" ./testdata

# Also explore compressed archives (.zip Deflate/Zstd, .tar.gz, .tgz, .tar.zst, .tar.bz2, .tar.xz, .7z)
dripgrep -z "email" ./backups

# Target a single archive member (including nested archives) without scanning siblings or passing -z
dripgrep --head "./backups/q4.zip!/analytics/users.parquet"
dripgrep "berlin" "./backups/outer.tar!/inner.zip!/events.csv"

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

## AI Coding Agents (MCP & Skill)

Give AI coding agents (Claude Code, Cursor, Codex, Copilot, Antigravity) fast, read-only access to structured data without ad-hoc Python scripts.

**Claude Code (via `uvx`):**

```bash
claude mcp add dripgrep -- uvx dripgrep --mcp --mcp-root .
```

**Generic `mcp.json` (Cursor, VS Code, Windsurf, etc.):**

```json
{
  "mcpServers": {
    "dripgrep": {
      "command": "uvx",
      "args": ["dripgrep", "--mcp", "--mcp-root", "/path/to/workspace"]
    }
  }
}
```

If you installed via Cargo or `cargo-binstall`, replace `"command": "uvx", "args": ["dripgrep", ...]` with `"command": "dripgrep", "args": ["--mcp", "--mcp-root", "/path/to/workspace"]`. Omit `--mcp-root` for clients that advertise MCP `roots/list` (e.g., VS Code / Agents window); `dripgrep` tracks them dynamically and falls back to the spawned process `cwd`.

- **Tools exposed:** Four read-only, workspace-confined tools (`catalog`, `head`, `search`, `where`) with zero network access and canonicalized path checks. **DripGrep — Data Search** for VS Code registers its bundled `dripgrep` binary automatically.
- **CLI Agent Skill:** Install [`skills/dripgrep/SKILL.md`](skills/dripgrep/SKILL.md) (e.g., `npx skills add jonasfoe/dripgrep`) when you prefer shell-based `dripgrep` / `uvx dripgrep` usage without MCP tool overhead.

## Options & Exit Codes

| Flag | Description |
| --- | --- |
| `-i`, `--ignore-case` | Case-insensitive matching |
| `-S`, `--smart-case` | Case-insensitive unless pattern has uppercase characters |
| `-F`, `--fixed-strings` | Treat pattern as a literal string |
| `-e`, `--regexp <PATTERN>` | Additional regex/literal pattern ORed with others (repeatable; supports patterns starting with `-`) |
| `-w`, `--word-regexp` | Match pattern only at word boundaries (`\b(?:...)\b`) |
| `--catalog` | Emit a metadata-fast schema catalog of files, tables, sizes, cheap row counts, and columns (no `<PATTERN>`; `-m` caps columns per table) |
| `--head` | Preview the first rows of files/tables (default `5`; use `-m <N>` to override; no `<PATTERN>`) |
| `--table <GLOB>` | Restrict search, `--where`, `--catalog`, or `--head` to tables/sheets/groups matching `GLOB` (case-insensitive; repeatable; skips unnamed flat files) |
| `--mcp` | Run a read-only stdio MCP server exposing `catalog`, `head`, `search`, and `where` tools |
| `--mcp-root <DIR>` | Allowed workspace root directory for `--mcp` (repeatable; defaults to current directory) |
| `--mcp-allow-any-path` | Allow explicit `--mcp` tool `paths` outside configured roots (for externally sandboxed agents; omitted `paths` still default to roots/`cwd`) |
| `--scope <SCOPE>` | Composable search scopes (`all`, `schema`, `tables`, `values`, `metadata`; repeatable or comma-separated) |
| `--schema-only` | Shorthand for `--scope schema`: search table/sheet names and column/nested field names only |
| `--values-only` | Shorthand for `--scope values`: search text cell values only |
| `--metadata-only` | Shorthand for `--scope metadata`: search file/container KV metadata entries only |
| `--where <COL:VALUE>` | Typed `COLUMN_GLOB:VALUE` predicate (repeatable, ANDed per row; skips `PATTERN`) |
| `-c`, `--column <GLOB>` | Restrict search to columns matching `GLOB` (case-sensitive, supports nested paths like `address.city` and Parquet leaf pruning; repeatable) |
| `--icolumn <GLOB>` | Restrict search to columns matching `GLOB` (case-insensitive, supports nested paths; repeatable) |
| `-m`, `--max-count <N>` | Limit matches/file (`search`/`--where`), columns/table (`--catalog`), or rows/table (`--head`) |
| `--max-field-depth <N>` | Maximum nested field depth to descend (`0` = top-level only; default safety cap `64` emits a warning when exceeded) |
| `--heading` | Group matches under file paths (default on a TTY) |
| `--no-heading` | Prefix every match line with its file path (default when piped) |
| `--color <WHEN>` | Controls ANSI color output (`auto`, `always`/`ansi`, `never`; defaults to `auto` on TTY, honors `NO_COLOR` and `TERM=dumb`, ignored with `--json`) |
| `--json` | Emit streaming NDJSON events |
| `-l`, `--files-with-matches` | Print only paths of matching files or archive members (mutually exclusive with `--count`, `--catalog`, `--head`, `--mcp`, `--type-list`; NDJSON emits `type: "file"`) |
| `--count` | Print `<path>:<count>` for each matching file or archive member (long-only, `-c` stays `--column`; NDJSON emits `type: "count"`) |
| `--stats` | Print scan and skip coverage statistics (to `stderr` in human mode, or trailing `type: "summary"` frame with `--json`) |
| `-q`, `--quiet` | Suppress stdout; exit `0` on first match, `1` if no matches, `2` on error |
| `--no-messages` | Suppress non-fatal warnings on `stderr` |
| `--sort <SORTBY>` | Sort output deterministically (`none` for parallel order, or `path`) |
| `--respect-gitignore` | Respect `.gitignore` / `.ignore` rules (disabled by default) |
| `-.`, `--hidden` | Also search hidden files and dot-directories (skips `.git` subdirectories) |
| `-L`, `--follow` | Follow symbolic links during directory traversal |
| `-d`, `--max-depth <NUM>` | Maximum directory traversal depth (`--maxdepth` alias) |
| `-g`, `--glob <GLOB>` | Include/exclude files matching `GLOB` (case-sensitive; `!` to negate; repeatable) |
| `--iglob <GLOB>` | Include/exclude files matching `GLOB` (case-insensitive; `!` to negate; repeatable) |
| `--no-text` | Skip text-based formats (`.csv`, `.tsv`, `.jsonl`, `.json`), including compressed `.gz`/`.zst` streams and archived copies, searching binary formats only |
| `--all-types` | Also pattern-search non-text scalar values (numbers, booleans, dates, scalar `VARIANT`) |
| `-t`, `--type <TYPE>` | Search only files matching `TYPE` (repeatable; e.g. `-t parquet`, `-t json`) |
| `-T`, `--type-not <TYPE>` | Exclude files matching `TYPE` (repeatable; e.g. `-T csv`) |
| `--type-list` | Print all supported format types and extensions (combine with `--json` for machine output) |
| `-z`, `--search-zip` | Search inside compressed archives (`Deflate`/`Zstd`/encrypted `.zip`, `.tar.gz`/`.tgz`, `.tar.zst`/`.tzst`, `.tar.bz2`/`.tbz2`/`.tbz`, `.tar.xz`/`.txz`, `.7z`; uncompressed `.tar`/`Stored` `.zip`/`.mzpeak`/`.tacozip` and single-file `.gz`/`.zst` streams are searched by default) |
| `--no-archives` | Disable all archive container traversal (including default uncompressed `.tar`/`.zip`/`.mzpeak`/`.tacozip` and explicit archive paths; single-file `.gz`/`.zst` streams still run) |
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
  <img src="https://raw.githubusercontent.com/jonasfoe/drip-suite/main/images/screenshot-suite.png" alt="Drip Suite — DripGrep Data Search, DripView + /dripview AI, and DripDB in VS Code" width="860" />
  <br />
  <sub><em>DripGrep searching formats and live databases (left), DripView inspecting tables and SQL with <code>/dripview</code> AI (center/right), and DripDB connecting live MySQL &amp; PostgreSQL.</em></sub>
</p>

<details>
<summary><strong>▶ Watch the 2-minute VS Code ecosystem walkthrough (DripGrep + DripView + DripDB)</strong></summary>

<p align="center">
  <a href="https://github.com/user-attachments/assets/18856807-bc88-4644-b72c-54ca81bec99d">
    <img src="https://raw.githubusercontent.com/jonasfoe/drip-suite/main/images/walkthrough-poster.png" alt="2-minute ecosystem walkthrough video (DripGrep + DripView + DripDB)" width="780" />
  </a>
  <br />
  <sub><em>2-minute walkthrough (1080p MP4) — Cross-format search in DripGrep, jump-to-row trace into DripView, <code>/dripview</code> AI Postgres join &amp; chart, and live DripDB browsing. Click the preview to watch.</em></sub>
</p>

</details>

| Project | Role | Links |
| --- | --- | --- |
| **`dripgrep` CLI** *(this package)* | Fast Rust CLI & Python (`uvx dripgrep`) search engine | [GitHub](https://github.com/jonasfoe/dripgrep) |
| **Drip Suite** | All-in-one VS Code Extension Pack (`dripgrep.drip-suite`) | [VS Code Marketplace](https://marketplace.visualstudio.com/items?itemName=dripgrep.drip-suite) · [Open VSX](https://open-vsx.org/extension/dripgrep/drip-suite) · [GitHub](https://github.com/jonasfoe/drip-suite) |
| **DripGrep** | `Ctrl+Shift+F`-style Data Search sidebar powered by `dripgrep` (`dripgrep.dripgrep`) | [VS Code Marketplace](https://marketplace.visualstudio.com/items?itemName=dripgrep.dripgrep) · [Open VSX](https://open-vsx.org/extension/dripgrep/dripgrep) · [GitHub](https://github.com/jonasfoe/dripgrep-vscode) |
| **DripView** | DuckDB, Parquet, Arrow, SQLite, Excel & CSV/TSV viewer + `/dripview` AI (`dripgrep.dripview`) | [VS Code Marketplace](https://marketplace.visualstudio.com/items?itemName=dripgrep.dripview) · [Open VSX](https://open-vsx.org/extension/dripgrep/dripview) · [GitHub](https://github.com/jonasfoe/dripview) |
| **DripDB** | Optional MySQL & PostgreSQL connection provider for DripGrep & DripView (`dripgrep.dripdb`) | [VS Code Marketplace](https://marketplace.visualstudio.com/items?itemName=dripgrep.dripdb) · [Open VSX](https://open-vsx.org/extension/dripgrep/dripdb) · [GitHub](https://github.com/jonasfoe/dripgrep-vscode-db) |
| **DripDB MCP** | Optional MySQL, MariaDB & PostgreSQL MCP server (`dripgrep.dripdb-mcp`) | [GitHub](https://github.com/jonasfoe/dripdb-mcp) |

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

<!-- mcp-name: io.github.jonasfoe/dripgrep -->
