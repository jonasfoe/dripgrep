# `dripgrep` Output, Coordinate & Nesting Specification

Canonical specification for `dripgrep`'s `--json` NDJSON event streams, human output formatting, exit codes, coordinate and nesting model (`archive_path`, `table`, `column`, `field_path`, `spans`), filtering/scoping (`--scope`, `-c`/`--icolumn`, `--table`, `--where`, `--max-field-depth`), archives and virtual `archive!/member` paths, and `--catalog` / `--head` / `-l` / `--count` / `--type-list` modes.

---

## 1. Machine vs. Human Output Stability Boundary & Exit Codes

- **`--json` (NDJSON)** is the machine-parseable contract. One JSON object is emitted per line; optional fields marked `skip_serializing_if` are omitted rather than emitted as `null` (except `table`, which is always present on `match` frames as `string | null`).
- **Human output** (`--heading` / `--no-heading`) is optimized for terminal readability and ad-hoc Unix piping (`grep`, `awk`, `cut`, `wc -l`), mirroring `ripgrep`. Archive targets render using the `!/` separator (`backups/q4.zip!/analytics/app.sqlite`, or `outer.tar!/inner.zip!/data.parquet` when nested), keeping `:` field splitting clean in `--no-heading` output. Embedded newlines (`\n`, `\r`) in values/metadata keys are escaped as `\n`/`\r` so every match stays on one line, while colons (`:`) or dots (`.`) inside paths, table names, or field names are **not** escaped into a formal grammar.
- **Exit codes** (matching `ripgrep`): `0` = matches/files found (or clean `BrokenPipe`), `1` = no matches/files found, `2` = invalid arguments/pattern/flag conflicts, nonexistent explicit CLI path, or fatal I/O error.
- **Format registry (`--type-list --json`):** Emits the canonical JSON array of `FormatSpec` objects (`id`, `label`, `aliases`, `extensions`, `hasPlainText`, `defaultEnabled`).

---

## 2. Streaming Event Lifecycle (`--json`)

Every discovered file or archive member emits frames in contiguous, non-interleaved per-target order (even under `-j N`):

1. `{"type":"begin","path":"...","archive_path":["..."],"format":"<format_id>"}` (`archive_path` omitted on regular non-archive files; for archive targets, `path` is the outer OS archive path, `archive_path` is the ordered normalized POSIX member chain from outermost to innermost, and `format` is the **inner** data format)
2. Zero or more match frames: `{"type":"match","path":"...","archive_path":["..."],"table":<string|null>,"kind":"table"|"schema"|"value"|"metadata", ...}`
3. Optional non-fatal warning frame: `{"type":"warning","path":"...","archive_path":["..."],"code":"<warning_code>","message":"..."}` (`archive_path` omitted on non-archive files and archive-level warnings; `code` omitted when uncategorized)
4. `{"type":"end","path":"...","archive_path":["..."],"stats":{"schema_matches":N,"value_matches":N,"metadata_matches":N,"rows_scanned":N,"columns_scanned":N}}`

If opening or parsing a file fails fatally, `begin` is followed directly by a `warning` frame (with no `end` frame) and the search continues across remaining files.

### Machine-Readable Warning Codes (`warning.code`)

| `code` | Meaning |
| --- | --- |
| `"depth_truncated"` | Nested fields exceeded the default `--max-field-depth` (`64`) safety cap |
| `"locked"` | Database file is locked or busy (e.g., open writer lock on `.duckdb` / `.sqlite`) |
| `"permission_denied"` | File or directory could not be read due to insufficient permissions |
| `"unsupported_format"` | Explicitly targeted file has an unsupported format or unrecognized header (e.g. classic NetCDF-3 `.nc`, unrecognized `.db`) |
| `"excluded_by_filter"` | Explicitly targeted file or archive was excluded by active filter flags (`--no-text`, `-t`/`-T`, `--no-archives`) |
| `"corrupt"` | File or archive is unreadable, truncated, or corrupt |
| `"encrypted"` | File or archive is encrypted and requires a password (or supplied passwords failed) |
| `"compressed_archive_skipped"` | Top-level compressed archive or compressed archive member skipped in default uncompressed mode (without `-z`) |
| `"member_too_large"` | Archive member exceeded the configured member-size safety cap (`--max-archive-member-size`) |
| `"archive_depth_exceeded"` | Nested archive exceeded the configured archive recursion depth cap (`--max-archive-depth`) |

### Opt-In `--stats` Summary Frame
When `--stats` is passed, human mode writes a scan/skip coverage block (`files scanned`, `rows scanned`, `matches`, `warnings`, `skipped`) to `stderr` while keeping `stdout` clean for pipes. With `--json --stats`, a trailing NDJSON summary frame is emitted on `stdout`:
`{"type":"summary","files_scanned":N,"matches":M,"rows_scanned":R,"warnings":W,"scanned_by_format":{...},"skipped":{"opt_in_json":N,"compressed_archives":N,"compressed_members":N,"filtered":N,"unsupported":{...}}}` (`matches` and `rows_scanned` are omitted for `--catalog` and `--head`; `unsupported` tracks unambiguous tabular/scientific data extensions such as `.xls`, `.xlsb`, `.ods`, `.orc`, `.avro`, `.vortex`, `.rds`, `.rdata`, `.sav`, `.dta`, `.sas7bdat`, `.mat`, classic NetCDF-3 `.nc`, and unrecognized `.db`).

---

## 3. Coordinate Model

### `MatchKind::Table` (`kind: "table"`)
- `table: string` — top-level frame field carrying the table, sheet, or dataset container name.
- `object_type: string` — container entry kind (e.g., `"table"` for SQLite/DuckDB, `"sheet"` for Excel, or `"group"` / `"dataset"` for HDF5).
- `spans: [{start, end}]` — UTF-8 byte offsets into `table`.
- `rows?: u64` — optional zero-scan row count (omitted when unavailable).
- In multi-table formats (`sqlite`, `duckdb`, `xlsx`, `hdf5`), table/sheet/group matches are emitted in Pass 1 before scanning per-table columns and cell values, ensuring later entries remain discoverable under `-m` / `--max-count` caps. Excluded when `-c` / `--icolumn` filters are active.

### `MatchKind::Schema` (`kind: "schema"`)
- `column: string` — top-level column name (for non-object JSON/JSONL root values, synthesized as `"value"`).
- `field_path?: string` — omitted at depth `0`; relative nested path inside `column` (see §4).
- `data_type: string` — Arrow `DataType` string (or format-native type label for SQLite/DuckDB/Excel/JSON).
- `spans: [{start, end}]` — UTF-8 byte offsets into the **joined display path** `format_column_path(column, field_path)`.
  - Schema pattern matching tests **only the leaf field name** (so matching a parent struct doesn't cascade duplicate matches onto every child field), then shifts the resulting byte spans by the prefix length into `format_column_path(column, field_path)`.
  - Synthetic container tokens (`[]`, Map `[].key` / `[].value`) do not trigger schema matches on their own names.

### `MatchKind::Value` (`kind: "value"`)
- `row: u64` — 0-based row index within the file or `table`.
- `column: string` — top-level column name.
- `field_path?: string` — omitted at depth `0`; relative nested path inside `column`.
- `value: string` — matched cell/leaf text (or formatted scalar under `--all-types`, or decoded UTF-8 bytes under `--binary-as-utf8`).
- `spans: [{start, end}]` — UTF-8 byte offsets into `value`.

### `MatchKind::Metadata` (`kind: "metadata"`)
- `key: string`, `value: string`, `key_spans?: [{start, end}]` (omitted when empty), `spans: [{start, end}]`.
- File-level metadata uses `table: null`; table/sheet/container-member metadata uses `table: "<member>"`.

---

## 4. Unified Within-Row Nesting (`field_path`)

Across all nested-capable formats (Parquet, Arrow IPC, DuckDB, JSONL, JSON), `field_path` uses **two universal primitives**:

| Construct | Segment | Example (`column` + `field_path`) | Joined Display (`format_column_path`) |
| --- | --- | --- | --- |
| Top-level scalar | *(none)* | `column: "email"`, `field_path` omitted | `email` |
| Struct / JSON Object child | `.name` | `column: "address"`, `field_path: "city"` | `address.city` |
| List / FixedSizeList / ListView / JSON Array element | `[]` | `column: "tags"`, `field_path: "[]"` | `tags[]` |
| Field inside list element | `[].name` | `column: "tags"`, `field_path: "[].name"` | `tags[].name` |
| Nested lists (2D array) | `[][]` | `column: "matrix"`, `field_path: "[][]"` | `matrix[][]` |
| Map key / value entry | `[].key` / `[].value` | `column: "attrs"`, `field_path: "[].value.city"` | `attrs[].value.city` |

- **No numeric array indices:** Lists, arrays, and maps always use wildcard `[]` (never `[0]`, `[1]`), keeping schema paths and value paths 1:1 identical and keeping `--where "tags[].name:Berlin"` stable.
- **Unescaped path policy:** Segments are joined verbatim without quoting/escaping literal `.` or `[` inside key names. `[]` is only attached without a preceding `.` when the segment is `[]` (or `[].key` / `[].value` for Maps) — so a literal key named `"[weird]"` under `meta` produces `field_path: "[weird]"` and joined display `meta.[weird]`.
- **Canonical join (`format_column_path`):**
  - If `field_path` is empty/absent → `{column}`
  - Else if `field_path` starts with `"[]"` → `{column}{field_path}`
  - Else → `{column}.{field_path}`
- **Arrow edge types:** `Dictionary` wrapping UTF-8 or printable scalar leaves is transparent. `Union` and `RunEndEncoded` columns are currently skipped.

---

## 5. Intra-File Table / Group Hierarchy (`table`)

`table` is strictly for **intra-file** tables, sheets, SQL schemas, or hierarchical dataset groups (`string | null`). Archive member paths live in `archive_path`, never in `table` — so a multi-table file inside an archive cleanly carries both coordinates (e.g., `archive_path: ["analytics/app.sqlite"]`, `table: "users"`):

| Container Class | `table` Convention | Examples |
| --- | --- | --- |
| Single-table files (Parquet, Arrow IPC, CSV/TSV, JSONL/JSON) | `null` | `null` |
| Flat multi-table (SQLite, Excel `.xlsx`, DuckDB `main` schema) | Bare table or sheet name | `"Artist"`, `"Sheet1"` |
| Namespaced SQL (DuckDB non-`main` schemas) | `schema.table` | `"analytics.events"` |
| Intra-file hierarchical containers (HDF5; reserved for Zarr) | Normalized POSIX `/` path, **no leading or trailing `/`** (`\` normalized to `/`) | `"obs"`, `"mod/rna/obs"` |

Human output renders `  [{object_type}] {table}`, `  {table}:[schema] {col} ({type})`, `  {table}:{row}:{col}: {val}`, and `  {table}:[metadata] {k}: {v}` under `--heading` (and `{display_path}:[{object_type}]:{table}`, `{display_path}:{table}:...` under `--no-heading`, where `{display_path}` is `path` or `path!/member1!/member2`).

---

## 6. Filtering, Scoping & `--where`

- **`--scope <SCOPE>`** narrows search targets (`all`, `schema`, `tables`, `values`, `metadata`; repeatable or comma-separated). `--schema-only` (`schema`), `--values-only` (`values`), and `--metadata-only` (`metadata`) are shorthands.
- **`--all-types`** additionally searches non-text scalar values (numbers, booleans, dates, scalar `VARIANT`).
- **`--binary-as-utf8`** searches raw binary/BLOB columns as strict UTF-8 text (skipping invalid UTF-8 payloads).
- **`-c <GLOB>` / `--column <GLOB>`** (case-sensitive) and **`--icolumn <GLOB>`** (case-insensitive) match against `format_column_path(column, field_path)` using `globset` syntax, with **subtree inheritance**:
  - `-c address` matches top-level `address` **and** every nested descendant (`address.city`, `address.zip`, …).
  - `-c address.city` matches only `address.city` (and its subtree if nested), pruning sibling leaves such as `address.raw_html` (using Parquet `ProjectionMask::leaves` and Arrow/DuckDB/JSON pruning).
  - `-c "*.city"` or `-c "tags[].name"` matches nested paths across containers.
  - Invalid glob syntax fails upfront with exit code `2`.
  - When any `-c`/`--icolumn` filter is active, file/table `metadata` matches are skipped.
- **`--table <GLOB>`** restricts `search`, `--where`, `--catalog`, and `--head` to named tables, sheets, or dataset groups matching `GLOB` case-insensitively (repeatable; skips unnamed single-table files when set).
- **`--where <COLUMN_GLOB:VALUE>`** matches `COLUMN_GLOB` **case-insensitively** against `format_column_path(column, field_path)` with same-row `AND` semantics across multiple `--where` flags.

---

## 7. Nesting Depth Bounds (`--max-field-depth`)

- **Depth counting:** `0` = top-level columns (`field_path: None`). Entering each container node (`Struct`, `List*`, `Map`, JSON `Object`, JSON `Array`) increments depth by `+1` (`a.b` / `a[]` / `attrs[].key` = depth `1`, `a[].b` = depth `2`).
- **Default safety cap (`64`):** When `--max-field-depth` is omitted and any non-filtered container exceeds depth `64`, `dripgrep` skips deeper fields and emits **one** `SearchEvent::Warning` per file (just before `SearchEvent::End`), incrementing `summary.warnings`.
- **Explicit `--max-field-depth <N>`:** Enforces depth `N` (`0` = top-level columns only) **silently** with no truncation warning.
- **Format-parser limits:** Underlying parsers enforce their own structural caps (`serde_json`'s 128-level JSON parser recursion limit and `arrow-ipc`/`parquet` Flatbuffers schema verification depth cap), which surface as non-fatal `warning` frames if exceeded.
- Note: `--max-depth` remains reserved for directory traversal depth (`WalkOptions`), matching `ripgrep`.

---

## 8. Format Capability & Behavior Matrix

| Format (`id`) | `table` Scope (`kind: "table"`) | Nested `field_path` | Metadata (`--metadata-only`) | Notes / Caveats |
| --- | --- | --- | --- | --- |
| `parquet` | `null` | Yes (`Struct`, `List*`, `Map`) | Arrow + Parquet KV metadata | Leaf-level I/O pruning (`ProjectionMask::leaves`) plus row-group min/max stats, Bloom filter, all-null, and dictionary-page pruning |
| `arrow_ipc` | `null` | Yes (`Struct`, `List*`, `Map`) | Arrow schema metadata | Supports IPC file and stream formats |
| `duckdb` | `"table"` (`main`) / `"schema.table"` (`object_type: "table"`) | Yes (`STRUCT`, `LIST`, `ARRAY`, `MAP`) | No | `VARIANT` scanned via SQL `CAST(... AS VARCHAR)` + `variant_typeof`; nested Arrow columns containing unsupported inner DuckDB types (e.g., `DECIMAL`/`UUID` inside `STRUCT`) fall back gracefully |
| `sqlite` | `"table"` (`object_type: "table"`) | No (flat SQL columns) | No | Automatic `?mode=ro&immutable=1` fallback on busy locks |
| `xlsx` | `"sheet"` (`object_type: "sheet"`) | No (flat sheet cells) | No | Pure-Rust `calamine` |
| `csv` / `tsv` | `null` | No (flat headers/cells) | No | Supports `.gz` and `.zst` streams; flexible extra columns named `column_<idx>`; skipped by `--no-text` everywhere |
| `jsonl` | `null` | Yes (`Object`, `Array`) | No | Supports `.gz` and `.zst` streams; strips optional leading UTF-8 BOM; `--schema-only` samples up to first `1000` records; skipped by `--no-text` everywhere |
| `json` | `null` | Yes (`Object`, `Array`) | No | Off in directory walks by default (`-t json`); auto-enabled when passed as an explicit file path (unless excluded by `-T`/`--no-text`); supports `.gz` and `.zst` streams; strips optional leading UTF-8 BOM; top-level array → rows, single object → row `0`; `--schema-only` samples up to `1000` array items; skipped by `--no-text` everywhere |
| `hdf5` | Normalized POSIX `/` path (`"obs"`, `"mod/rna/obs"`, `"dataset"`) | No (AnnData/MuData DataFrames, Compound & 1D datasets) | HDF5 attributes (`--metadata-only`) | Pure-Rust reader (`.h5`, `.hdf5`, `.h5ad`, `.h5mu`, `.loom`, NetCDF-4 `.nc`); handles Deflate/LZF chunks and AnnData categorical columns; dense 2D+ matrices skipped by default unless `--all-types` |

*Note:* Future hierarchical formats (e.g., `zarr`) are reserved under the same normalized POSIX `/` `table` convention per §5. `--no-text` skips all plain-text serialized formats (`csv`, `tsv`, `jsonl`, `json` — i.e., `Format::is_text_format()`), including compressed `.gz`/`.zst` streams and archived copies, searching binary formats only.

---

## 9. Containers, Archives & Virtual Paths

Archive and container handling keeps archive member paths in `SearchEvent.archive_path` (normalized POSIX `/`) and intra-file hierarchy in `Match.table` per §5:

- **Default uncompressed containers:** `.tar`, `Stored` `.zip`, `.mzpeak` (`mzpeak_index.json` manifest metadata), and `.tacozip` (`COLLECTION.json` manifest metadata) are traversed by default using zero-extraction random-access reads where supported (emitting the inner `format`, e.g. `"parquet"`, and `archive_path`).
- **Compressed & encrypted archives (`-z` / explicit path):** `Deflate`/`Zstd`/encrypted `.zip`, `.tar.gz`/`.tgz`, `.tar.zst`/`.tzst`, `.tar.bz2`/`.tbz2`/`.tbz`, `.tar.xz`/`.txz`, and `.7z` (including AES-256 encrypted headers and content) are traversed when `-z` is passed or when targeted directly via an explicit archive path or virtual `archive!/member` path. Extraction is bounded by `--max-archive-member-size` (default `512M`; `0` = unlimited) and `--max-archive-depth` (default `1`), emitting `compressed_archive_skipped`, `member_too_large`, or `archive_depth_exceeded` warnings as applicable.
- **Member path normalization & safety:** Converts `\` to `/`, strips leading/trailing `/` and `.` segments, rejects any path containing `..` traversal segments, and skips symlinks and non-data ZIP disguises (`.jar`, `.whl`, `.vsix`, `.docx`, `.pptx`, `.apk`, `.epub`, `.xlsx`).
- **Container metadata conventions:** Container-level manifests (`mzpeak_index.json`, `COLLECTION.json`) emit `MatchKind::Metadata` with `archive_path` identifying the manifest member and `table: null`, while intra-file schema/metadata/value matches set `table` when applicable.
- **Directory-based bundles (`QPX` folders):** Multi-file directory datasets remain file-centric by default (each `.parquet`/`.h5ad` file keeps its own `path`), preserving `--json` `path` compatibility.

### Direct Virtual `archive!/member` Path Targeting
CLI `<PATHS>...` and MCP `paths` accept virtual `archive!/member` paths (and nested `outer!/inner!/member` chains) as emitted by `--catalog`, `--head`, `search`, and `--where` to inspect a single archive member without scanning sibling members:

- **Resolution precedence:** Disk existence is checked **first** — if a path exists on disk, it is treated as a real file or directory without splitting on `!/`. Otherwise, the path is split right-to-left on `!/` to find the longest existing archive file prefix (so real directories named `dir!` still resolve `dir!/archive.zip!/member.csv`).
- **Normalization & safety:** Every member segment is normalized with `normalize_archive_member` (`\` → `/`, strip leading/trailing `/` and `.`). Empty segments or `..` traversal segments fail upfront (CLI exit code `2` / MCP tool error). In MCP mode, the outer archive path is canonicalized and verified against allowed workspace roots before dispatching.
- **Implicit compressed access:** Virtual archive paths implicitly enable compressed-archive traversal (matching explicit archive paths) without requiring `-z`; `--no-archives` still skips them.
- **Targeted semantics & missing members:** Sibling members are neither read nor warned about (including `compressed_archive_skipped`). Targeting a nested archive itself (`outer.tar!/inner.zip`) inspects all members of `inner.zip`. A missing member emits a non-fatal `warning` (`"archive member not found"`), with no `code`.

---

## 10. Catalog Mode (`--catalog`)

`dripgrep --catalog [PATHS...]` produces a metadata-fast directory/schema map without scanning row values. It takes no `<PATTERN>` (all positional arguments are paths), composes with `-t`/`-T`, `--no-text`, `-z`, `--no-archives`, `--respect-gitignore`, `--table`, `-c`/`--icolumn`, `--max-field-depth`, and password options, treats `--scope tables` as table-only, and treats `-m <N>` as a per-table displayed column cap (lossless by default).

- **TTY default (`--heading`):** File heading `{display_path} [{format}, {size}, {rows}]` followed by indented inline columns (`col1 (Type), col2 (Type)`), or `[table] {name} ({rows}): col1 (Type), ...` for multi-table containers.
- **Piped default (`--no-heading`):** One self-contained `{display_path}:[{format}, {size}, {rows}]:{cols}` line per single-table file (or `{display_path}:{table}:[{object_type}, {format}, {size}, {rows}]:{cols}` per table), with zero blank lines.
- **NDJSON (`--json`):** Emits one `{"type":"catalog","path":"...","archive_path":[...],"format":"...","size_bytes":N,"tables":[{"name":...,"object_type":...,"rows":N,"columns":[{"column":"...","field_path":"...","data_type":"..."}],"columns_truncated":K}]}` line per file (plus standard `{"type":"warning",...}` frames). Optional `archive_path`, `size_bytes`, `rows`, `field_path`, and `columns_truncated` fields are omitted when absent. Row counts are populated only from zero-scan metadata (Parquet footer, DuckDB `estimated_size`, HDF5 shape); CSV/TSV/JSONL/SQLite/XLSX omit `rows`.

---

## 11. Head Preview Mode (`--head`)

`dripgrep --head [PATHS...]` previews the first `N` rows per file/table (default `5`; override with `-m <N>`). It takes no `<PATTERN>` (all positional arguments are paths), composes with `--table <GLOB>` (case-insensitive table/sheet/group filter; skips unnamed single-table files when active), `-c`/`--icolumn`, `-t`/`-T`, `--no-text`, `-z`, `--no-archives`, `--respect-gitignore`, `--binary-as-utf8`, and password options.

- **TTY default (`--heading`):** File heading `{display_path} [{format}, {row_summary}]` (or `{display_path} [{format}]` with indented `[{object_type}] {name} ({row_summary})` sub-headers for multi-table containers) followed by an aligned table with 60-character cell display truncation, dim `NULL` markers, and an optional `... (+K more columns)` footer when capped.
- **Piped default (`--no-heading`):** Comment header `# {display_path} [{format}, {row_summary}]` (or `# {display_path}:{table} [{obj}, {format}, {row_summary}]`), followed by header + data rows in single-line TSV (`\t`, `\n`, `\r` escaped; `NULL` for nulls; no 60-character truncation).
- **NDJSON (`--json`):** Emits one `{"type":"head","path":"...","archive_path":[...],"format":"...","tables":[{"name":...,"object_type":...,"total_rows":N,"columns":[...],"columns_truncated":K,"rows":[[...]],"has_more_rows":true|false}]}` line per file (plus standard `{"type":"warning",...}` frames). Optional `archive_path`, `name`, `object_type`, `total_rows`, and `columns_truncated` fields are omitted when absent. SQL/Arrow/JSON nulls serialize as JSON `null`, distinct from `""`.
- **Format behavior:** Nested values (Parquet/Arrow `Struct`/`List`/`Map`, DuckDB nested types via `CAST(... AS VARCHAR)`, JSONL/JSON objects/arrays) render as compact single-line strings inside their top-level column. Binary/BLOB cells render as `<binary N B>` (or UTF-8 text under `--binary-as-utf8` when valid). HDF5 previews AnnData/MuData DataFrame groups, 1D Compound datasets, and 1D scalar datasets, skipping dense 2D+ matrices.

---

## 12. Pipeline Output Modes (`-l` / `--files-with-matches` & `--count`)

`-l` / `--files-with-matches` and `--count` (long-only; `-c` remains `--column`) provide `ripgrep`-style summary output across `<PATTERN>` and `--where` searches, composing with `--scope`, `--table`, `-c`/`--icolumn`, `-m`/`--max-count`, `-t`/`-T`, `--no-text`, `-z`, `--no-archives`, `archive!/member`, `--color`, `--json`, and `-j`. Both are mutually exclusive with each other and with `--catalog`, `--head`, `--mcp`, and `--type-list`.

- **`-l` / `--files-with-matches`:**
  - **Human output** (identical under `--heading` and `--no-heading`, no blank lines): `{display_path}\n` for each target with ≥ 1 match. Stops scanning each target after its first match (unless `-m 0` is explicitly set).
  - **NDJSON (`--json`):** One `{"type":"file","path":"...","archive_path":[...],"format":"..."}` frame per matching target (`archive_path` omitted when empty; `format` omitted if absent), plus standard `{"type":"warning",...}` frames.
- **`--count`:**
  - **Human output** (identical under `--heading` and `--no-heading`, no blank lines): `{display_path}:{count}\n` for each target with `stats.total_matches() > 0` (zero-match targets and fatal errors without `end` frames are omitted). Respects `-m <N>` per-file caps.
  - **NDJSON (`--json`):** One `{"type":"count","path":"...","archive_path":[...],"format":"...","count":N,"stats":{"schema_matches":...,"value_matches":...,"metadata_matches":...,"rows_scanned":...,"columns_scanned":...}}` frame per matching target (`archive_path` omitted when empty; `count == stats.total_matches() >= 1`), plus standard `{"type":"warning",...}` frames.
- **Exit codes:** Follow §1 (`0` if any target matched or clean `BrokenPipe`, `1` if zero matches, `2` on invalid flags/conflicts or fatal error).

### Additional `ripgrep`-Aligned Flags
- **Matching:** `-e`/`--regexp <PATTERN>` (repeatable OR patterns; positional arguments become paths) and `-w`/`--word-regexp` (word-boundary wrap `\b(?:...)\b`).
- **Traversal:** `-.`/`--hidden` (includes hidden files and dot-directories while skipping `.git` subdirectories during walks), `-L`/`--follow` (CLI symlink following; intentionally disabled in MCP for confinement), `--max-depth <NUM>`, and `-g`/`--glob` / `--iglob` (`OverrideBuilder` syntax with `!` negation; MCP exposes `glob`, `hidden`, and `max_depth`).
- **Output & control:** `-q`/`--quiet` (no stdout, stops on first match, exits `0`/`1`/`2`), `--no-messages` (suppresses non-fatal warnings on `stderr`), and `--sort path` (deterministic sorted path order).
