# `dripgrep` Output, Coordinate & Nesting Specification

Canonical specification for `dripgrep`'s `--json` NDJSON event stream, human output formatting, coordinate model (`table`, `column`, `field_path`, `spans`), column filtering (`-c` / `--icolumn`), `--where` predicates, and `--max-field-depth` bounds.

---

## 1. Machine vs. Human Output Stability Boundary

- **`--json` (NDJSON)** is the machine-parseable contract. One JSON object is emitted per line; optional fields marked `skip_serializing_if` are omitted rather than emitted as `null` (except `table`, which is always present on `match` frames as `string | null`).
- **Human output** (`--heading` / `--no-heading`) is optimized for terminal readability and ad-hoc Unix piping (`grep`, `awk`, `cut`, `wc -l`), mirroring `ripgrep`. Embedded newlines (`\n`, `\r`) in values/metadata keys are escaped as `\n`/`\r` so every match stays on one line, while colons (`:`) or dots (`.`) inside paths, table names, or field names are **not** escaped into a formal grammar.

---

## 2. Streaming Event Lifecycle (`--json`)

Every discovered file emits frames in contiguous, non-interleaved per-file order (even under `-j N`):

1. `{"type":"begin","path":"...","format":"<format_id>"}`
2. Zero or more match frames: `{"type":"match","path":"...","table":<string|null>,"kind":"schema"|"value"|"metadata", ...}`
3. Optional non-fatal warning frame (e.g., default `--max-field-depth` truncation): `{"type":"warning","path":"...","message":"..."}`
4. `{"type":"end","path":"...","stats":{"schema_matches":N,"value_matches":N,"metadata_matches":N,"rows_scanned":N,"columns_scanned":N}}`

If opening or parsing a file fails fatally, `begin` is followed directly by a `warning` frame (with no `end` frame) and the search continues across remaining files.

---

## 3. Coordinate Model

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
- `value: string` — matched cell/leaf text (or formatted scalar under `--all-types`).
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

## 5. Container / Table Hierarchy (`table`)

`table` is always a flat `string | null`:

| Container Class | `table` Convention | Examples |
| --- | --- | --- |
| Single-table files (Parquet, Arrow IPC, CSV/TSV, JSONL/JSON) | `null` | `null` |
| Flat multi-table (SQLite, Excel `.xlsx`, DuckDB `main` schema) | Bare table or sheet name | `"Artist"`, `"Sheet1"` |
| Namespaced SQL (DuckDB non-`main` schemas) | `schema.table` | `"analytics.events"` |
| Hierarchical containers (reserved for HDF5, Zarr, ZIP/`mzPeak`) | Normalized POSIX `/` path, **no leading or trailing `/`** (`\` normalized to `/`) | `"obs"`, `"mod/rna/obs"`, `"sub/spectra_metadata.parquet"` |

Human output renders `  {table}:[schema] {col} ({type})`, `  {table}:{row}:{col}: {val}`, and `  {table}:[metadata] {k}: {v}` under `--heading` (and `{path}:{table}:...` under `--no-heading`).

---

## 6. Column Filtering (`-c` / `--column`, `--icolumn`) & `--where`

- **`-c <GLOB>` / `--column <GLOB>`** (case-sensitive) and **`--icolumn <GLOB>`** (case-insensitive) match against `format_column_path(column, field_path)` using `globset` syntax, with **subtree inheritance**:
  - `-c address` matches top-level `address` **and** every nested descendant (`address.city`, `address.zip`, …).
  - `-c address.city` matches only `address.city` (and its subtree if nested), pruning sibling leaves such as `address.raw_html` (using Parquet `ProjectionMask::leaves` and Arrow/DuckDB/JSON pruning).
  - `-c "*.city"` or `-c "tags[].name"` matches nested paths across containers.
  - Invalid glob syntax fails upfront with exit code `2`.
  - When any `-c`/`--icolumn` filter is active, file/table `metadata` matches are skipped.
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

| Format (`id`) | `table` Scope | Nested `field_path` | Metadata (`--metadata-only`) | Notes / Caveats |
| --- | --- | --- | --- | --- |
| `parquet` | `null` | Yes (`Struct`, `List*`, `Map`) | Arrow + Parquet KV metadata | Leaf-level I/O pruning via `ProjectionMask::leaves` |
| `arrow_ipc` | `null` | Yes (`Struct`, `List*`, `Map`) | Arrow schema metadata | Supports IPC file and stream formats |
| `duckdb` | `"table"` (`main`) / `"schema.table"` | Yes (`STRUCT`, `LIST`, `ARRAY`, `MAP`) | Table names (`key: "table"`) | `VARIANT` scanned via SQL `CAST(... AS VARCHAR)` + `variant_typeof`; nested Arrow columns containing unsupported inner DuckDB types (e.g., `DECIMAL`/`UUID` inside `STRUCT`) fall back gracefully |
| `sqlite` | `"table"` | No (flat SQL columns) | Table names (`key: "table"`) | Automatic `?mode=ro&immutable=1` fallback on busy locks |
| `xlsx` | `"sheet"` | No (flat sheet cells) | Sheet names (`key: "sheet"`) | Pure-Rust `calamine` |
| `csv` / `tsv` | `null` | No (flat headers/cells) | No | Supports `.gz` streams; flexible extra columns named `column_<idx>` |
| `jsonl` | `null` | Yes (`Object`, `Array`) | No | Supports `.gz` streams; `--schema-only` samples up to first `1000` records |
| `json` | `null` | Yes (`Object`, `Array`) | No | Off by default (`-t json`); top-level array → rows, single object → row `0`; `--schema-only` samples up to `1000` array items |
| *Upcoming (`hdf5`, `zarr`, `mzpeak`)* | Normalized POSIX `/` path (`"obs"`, `"mod/rna/obs"`, `"spectra_metadata.parquet"`) | Format-dependent | Attributes / manifests / member names | Reserved conventions per §5 and §9 |

---

## 9. Container & Slice Architecture

Future archive/container adapters (such as `mzPeak` Parquet-in-ZIP, `QPX` bundles, HDF5 `.h5ad`/`.h5mu`, and Zarr) build on the shared container slice and normalization primitives in `src/format/container.rs` and `src/format/parquet.rs`:

- **Member `table` path normalization (`normalize_container_table`):** Converts `\` to `/`, strips leading/trailing `/` and `.` segments, and rejects any path containing `..` traversal segments (returning `None`). Valid normalized paths become `table: Some("<member_path>")` per §5.
- **Zero-extraction `ChunkReader` slices (`ByteRange` + `FileSlice`):** Uncompressed (`Stored`) archive members (e.g., Parquet tables inside `mzPeak` ZIP archives) are opened as bounded `[offset, offset + len)` `FileSlice` windows implementing `parquet::file::reader::ChunkReader` and routed through `search_parquet_reader`, `prepare_parquet_source`, and `scan_parquet_row_group`. This reuses the full Parquet schema/metadata fast path, `ProjectionMask::leaves` I/O pruning, `--where` evaluation, and multi-row-group parallel fan-out without extracting files to disk.
- **Compressed (`Deflate`) member policy:** Compressed Parquet-in-ZIP entries cannot be randomly sought in place; container adapters must use bounded streaming extraction or emit a size-capped non-fatal `SearchEvent::Warning` to protect against zip bombs and unbounded memory growth.
- **Container metadata conventions:** Container-level manifests (`mzpeak_index.json`, `datapackage.json`, SDRF/JSON sidecars) emit `MatchKind::Metadata` with `table: null` (or the normalized manifest member path when disambiguating multiple manifests), while per-member schema/metadata/value matches set `table: Some("<normalized_member_path>")`.
- **Directory-based bundles (`QPX` folders):** Multi-file directory datasets remain file-centric by default (each `.parquet`/`.h5ad` file keeps its own `path`), preserving `--json` `path` compatibility.
