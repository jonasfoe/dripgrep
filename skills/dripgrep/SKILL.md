---
name: dripgrep
description: ripgrep for structured data and schemas — fast, zero-setup recursive search and schema discovery across Parquet, Arrow/Feather, DuckDB, SQLite, Excel (.xlsx), HDF5/AnnData/NetCDF-4, CSV/TSV, JSONL/JSON, .gz/.zst streams, and archives. Use dripgrep (or uvx dripgrep) whenever you would reach for rg/grep on code, to map schemas and locate values in data files before writing Python or SQL scripts.
---

# dripgrep — Fast Search & Schema Discovery for Structured Data

Think of `dripgrep` as `ripgrep` (`rg`) for structured data files and schemas. Reach for it the same way you use `rg` in a codebase — before writing ad-hoc Python/pandas/DuckDB scripts — to map unknown data directories, find which table or file holds a column, and trace exact values or IDs across formats.

## Finding the Binary

Prefer `dripgrep` if it is on `PATH`; otherwise run via `uvx`:

```bash
command -v dripgrep >/dev/null 2>&1 && echo dripgrep || echo "uvx dripgrep"
```

## Core 4-Step Workflow

### 1. Map the folder first (`--catalog`, zero row scanning)

```bash
# Compact directory/schema map (format, size, cheap row counts, columns & types)
dripgrep --catalog ./data

# Large directory: tables/sheets/files only first
dripgrep --catalog --scope tables ./data

# Wide tables: cap displayed columns per table
dripgrep --catalog -m 15 ./data

# Machine-readable NDJSON (one object per file; great for jq / schema comparisons)
dripgrep --catalog --json ./data
```

### 2. Preview sample rows (`--head`)

```bash
# First 5 rows (default) across files, tables, or archive members
dripgrep --head ./data

# Specific table/sheet, row count, and column projection
dripgrep --head -m 10 --table "Track" -c TrackId -c Name ./data/chinook.duckdb

# Machine-readable NDJSON (JSON null vs empty string preserved)
dripgrep --head --json ./data/users.parquet
```

### 3. Search schema, tables, values, or metadata

```bash
# Case-insensitive regex across table names, column names, text values, and metadata
dripgrep -i -m 20 "customer|email" ./data

# Schema-only search (no row data decoded for Parquet)
dripgrep --schema-only "user_id" ./data

# Restrict to specific columns or nested paths (prunes Parquet leaves)
dripgrep --values-only -c email --icolumn "address.*" "berlin" ./data

# Literal string search (-F) or metadata-only (--metadata-only)
dripgrep -F -m 10 "GO:0008150" ./data
dripgrep --metadata-only "author" ./data
```

### 4. Trace exact IDs & foreign keys (`--where`)

Use `--where "COL_GLOB:VALUE"` to match across mixed numeric, boolean, and string types (repeatable; ANDed on the same row). Files lacking matching columns are skipped automatically.

```bash
dripgrep --where "user_id*:10042" ./data
dripgrep --where "user_id*:10042" --where "status:failed" ./data
```

## Important Defaults & Flags

- **`.gitignore` is NOT respected by default** (since datasets are often gitignored). Pass `--respect-gitignore` to opt in. Hidden files/dot-directories are skipped by default; pass `-.`/`--hidden` to include them (`.git/` stays skipped).
- **Traversal & filtering:** `-g`/`--glob` and `--iglob` filter paths (`!negation` supported), `-L`/`--follow` follows symlinks, and `--max-depth <N>` limits recursion.
- **Matching & scripting:** `-e`/`--regexp` ORs repeatable patterns (and handles leading `-`), `-w`/`--word-regexp` matches word boundaries, `-q`/`--quiet` exits `0` on the first match with no stdout, `--no-messages` silences non-fatal warnings, and `--sort path` produces deterministic path ordering.
- **Plain `.json` is skipped in directory walks by default** (`.jsonl`/`.ndjson` are enabled). Passing an explicit `.json` file path auto-enables it; pass `-t json` to include `.json` in directory walks.
- **Format & table filters:** `-t <type>` / `-T <type>` (see `dripgrep --type-list`), `--table <GLOB>` (case-insensitive table/sheet/group filter across all modes; skips unnamed flat files), or `--no-text` to skip CSV/TSV/JSONL/JSON and search binary formats only.
- **Scan coverage (`--stats`):** Pass `--stats` to print scanned format counts and skipped counts (`.json`, compressed archives, filtered files, and unsupported data formats like `.xls`/`.orc`) to `stderr` (or as a trailing `type: "summary"` frame with `--json`). Supported files that fail to read emit warnings, and explicit unsupported/excluded file paths always warn.
- **Archives:** Uncompressed `.tar`, `Stored` `.zip`, `.mzpeak`, `.tacozip`, and `.gz`/`.zst` streams are searched by default. Pass `-z` to search compressed/encrypted archives (`.zip`, `.tar.gz`, `.tar.zst`, `.tar.bz2`, `.tar.xz`, `.7z`), pass a virtual `archive!/member` (or `outer!/inner!/member`) path directly to target one member without scanning siblings or passing `-z`, or pass `--no-archives` to skip all containers.
- **Non-text values:** Regex/literal searches scan UTF-8 string columns by default. Pass `--all-types` to include numbers, booleans, dates, and scalar `VARIANT`; pass `--binary-as-utf8` to scan raw binary/BLOB columns as strict UTF-8.
- **Output & exit codes:** Piped output defaults to compact `--no-heading` (`path:...` per line). Use `-l` / `--files-with-matches` for matching paths only, `--count` for `<path>:<count>` summaries (`-c` stays `--column`), or `--json` for streaming NDJSON. Exit codes: `0` = matches/files found, `1` = no matches, `2` = error.
