# dripgrep (`dg`)

`ripgrep`-inspired search for structured columnar data.

## Current Scope

- **Formats:** Apache Parquet (`.parquet`) and Apache Arrow IPC (`.arrow`, `.arrows`, `.ipc`, `.feather`)
- **Search targets:** Schema column names + UTF-8 text columns (`Utf8`, `LargeUtf8`, `Utf8View`, and `Dictionary<_, Utf8|LargeUtf8|Utf8View>`)
- **Regex engine:** Full Rust `regex` syntax, plus `--ignore-case`, `--smart-case`, and `--fixed-strings`
- **Defaults:** Searches both schema and text values together; does **not** respect `.gitignore` by default (use `--respect-gitignore` to opt in)

## Usage

```bash
# Search schema and text values in the current directory
dg "email"

# Case-insensitive regex search on a specific directory
dg -i "germany|france" ./testdata

# Schema-only search (decodes metadata only for Parquet)
dg --schema-only "first_name" ./testdata

# Streaming NDJSON output for editor/tool integrations
dg --json -m 5 "gmail" ./testdata
```
