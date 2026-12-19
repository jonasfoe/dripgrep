//! Zero-dependency, read-only stdio MCP server for `dripgrep --mcp`.
//!
//! Exposes three workspace-confined tools over newline-delimited JSON-RPC 2.0:
//! `catalog`, `search`, and `where`. Reuses [`crate::catalog::CatalogPrinter`] and
//! [`crate::output::Printer`] so agent responses match `dripgrep`'s compact `--no-heading`
//! output format.

use std::io::{self, BufRead, BufWriter, Write};
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use serde_json::{Value, json};

use crate::SearchConfig;
use crate::catalog::{CatalogEvent, CatalogPrinter, catalog_paths_cancellable};
use crate::credentials::PasswordConfig;
use crate::error::DripError;
use crate::format::SearchScope;
use crate::matcher::MatcherOptions;
use crate::model::{Format, MatchKind, SearchEvent, format_event_path};
use crate::output::{OutputFormat, Printer};
use crate::search_paths_cancellable;
use crate::walk::WalkOptions;

const DEFAULT_PROTOCOL_VERSION: &str = "2025-03-26";
const MAX_OUTPUT_BYTES: usize = 64 * 1024;
const MAX_CELL_CHARS: usize = 500;
const MAX_WARNINGS_SHOWN: usize = 10;

const DEFAULT_MAX_FILES: usize = 200;
const MAX_FILES_LIMIT: usize = 1000;
const DEFAULT_MAX_MATCHES_PER_FILE: u64 = 25;
const MAX_MATCHES_PER_FILE_LIMIT: u64 = 500;
const DEFAULT_MAX_TOTAL_MATCHES: usize = 200;
const MAX_TOTAL_MATCHES_LIMIT: usize = 2000;

const MCP_INSTRUCTIONS: &str = "ripgrep for structured data and schemas — fast, read-only, workspace-confined recursive search and schema discovery across Parquet, Arrow/IPC/Feather, DuckDB, SQLite, Excel (.xlsx), HDF5/AnnData/NetCDF-4, CSV/TSV, JSONL/JSON, .gz/.zst streams, and .tar/.zip/.mzpeak/.tacozip archives.\n\
Reach for these tools the same way you use `rg`/grep in a codebase — before writing ad-hoc Python or SQL scripts — to map unknown data folders, find which table or file holds a column, and trace values or IDs across formats.\n\
Workflow:\n\
1. Start with `catalog` to map files, tables/sheets, sizes, cheap row counts, and column names/types without scanning row data.\n\
2. Use `search` (like `rg` across table names, schema columns, text values, and metadata) or `where` (typed COLUMN_GLOB:VALUE AND predicates across mixed numeric/bool/string types) to find exact hits.\n\
Defaults: `.gitignore` is NOT respected by default; plain `.json` is off by default (pass `types: [\"json\"]`); compressed archives require `search_zip: true`; numeric/date/bool regex matches require `all_types: true`; binary/BLOB UTF-8 search requires `binary_as_utf8: true`.\n\
Keep outputs focused with `paths`, `columns`, `types`, `tables_only`, and small match limits.";

/// Run the stdio MCP server confined to `roots` (blocking until stdin EOF).
pub fn run_stdio_server(roots: Vec<PathBuf>) -> Result<(), DripError> {
    let stdin = io::stdin();
    let stdout = io::stdout();
    run_mcp_server(roots, stdin.lock(), BufWriter::new(stdout.lock()))
}

/// Canonicalize and validate explicit MCP workspace roots.
pub fn canonicalize_roots(roots: &[PathBuf]) -> Result<Vec<PathBuf>, DripError> {
    if roots.is_empty() {
        return Err(DripError::Io(io::Error::new(
            io::ErrorKind::InvalidInput,
            "at least one --mcp-root directory is required",
        )));
    }
    let mut out = Vec::with_capacity(roots.len());
    for root in roots {
        let canon = std::fs::canonicalize(root).map_err(|e| {
            DripError::Io(io::Error::new(
                e.kind(),
                format!("invalid MCP root '{}': {e}", root.display()),
            ))
        })?;
        if !canon.is_dir() {
            return Err(DripError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("MCP root '{}' is not a directory", root.display()),
            )));
        }
        if !out.contains(&canon) {
            out.push(canon);
        }
    }
    Ok(out)
}

/// Run the newline-delimited JSON-RPC 2.0 MCP loop over arbitrary `reader`/`writer` streams.
pub fn run_mcp_server<R: BufRead, W: Write>(
    roots: Vec<PathBuf>,
    mut reader: R,
    mut writer: W,
) -> Result<(), DripError> {
    let roots = canonicalize_roots(&roots)?;
    let mut line = String::new();

    loop {
        line.clear();
        let read = reader.read_line(&mut line)?;
        if read == 0 {
            break;
        }
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let response = match serde_json::from_str::<Value>(trimmed) {
            Ok(req) => handle_message(&roots, &req),
            Err(err) => Some(json_error(Value::Null, -32700, format!("Parse error: {err}"))),
        };

        if let Some(resp) = response
            && let Err(err) = write_json_line(&mut writer, &resp)
        {
            if err.kind() == io::ErrorKind::BrokenPipe {
                return Ok(());
            }
            return Err(DripError::Io(err));
        }
    }

    Ok(())
}

fn write_json_line<W: Write>(writer: &mut W, value: &Value) -> io::Result<()> {
    serde_json::to_writer(&mut *writer, value).map_err(io::Error::other)?;
    writer.write_all(b"\n")?;
    writer.flush()
}

fn json_result(id: Value, result: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    })
}

fn json_error(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": code,
            "message": message.into(),
        },
    })
}

fn handle_message(roots: &[PathBuf], req: &Value) -> Option<Value> {
    let id = req.get("id").cloned();
    // Notifications have no `id` and must not receive a response.
    let id = id?;

    let Some(method) = req.get("method").and_then(Value::as_str) else {
        return Some(json_error(id, -32600, "Invalid Request: missing method"));
    };
    let params = req.get("params").unwrap_or(&Value::Null);

    match method {
        "initialize" => {
            let protocol_version = params
                .get("protocolVersion")
                .and_then(Value::as_str)
                .unwrap_or(DEFAULT_PROTOCOL_VERSION);
            Some(json_result(
                id,
                json!({
                    "protocolVersion": protocol_version,
                    "capabilities": {
                        "tools": {}
                    },
                    "serverInfo": {
                        "name": "dripgrep",
                        "version": env!("CARGO_PKG_VERSION"),
                    },
                    "instructions": MCP_INSTRUCTIONS,
                }),
            ))
        }
        "ping" => Some(json_result(id, json!({}))),
        "tools/list" => Some(json_result(id, json!({ "tools": tool_definitions() }))),
        "tools/call" => Some(handle_tools_call(roots, id, params)),
        _ => Some(json_error(
            id,
            -32601,
            format!("Method not found: {method}"),
        )),
    }
}

fn read_only_annotations() -> Value {
    json!({
        "readOnlyHint": true,
        "destructiveHint": false,
        "idempotentHint": true,
        "openWorldHint": false,
    })
}

fn tool_definitions() -> Value {
    json!([
        {
            "name": "catalog",
            "title": "Catalog Structured Data Files",
            "description": "Schema-level map for data directories (no row scans): like `rg --files` plus table/column schemas across Parquet, Arrow/IPC, DuckDB, SQLite, Excel (.xlsx), HDF5, CSV/TSV, JSONL, optional JSON, and archives. Returns format, size, cheap row counts (Parquet/DuckDB/HDF5), tables/sheets, and columns/types.",
            "annotations": read_only_annotations(),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "paths": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional files or directories (relative to workspace root or absolute inside allowed roots). Defaults to all workspace roots."
                    },
                    "tables_only": {
                        "type": "boolean",
                        "description": "When true, omit column lists and return a compact table/sheet/file overview."
                    },
                    "columns": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional case-insensitive column/nested-path globs (e.g. ['*email*', 'address.city']). Only matching tables/files are returned."
                    },
                    "types": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Include only these format IDs/aliases (e.g. ['parquet', 'duckdb', 'json']). Plain JSON is off by default."
                    },
                    "exclude_types": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Exclude these format IDs/aliases."
                    },
                    "no_text": {
                        "type": "boolean",
                        "description": "Skip text formats (CSV, TSV, JSONL, JSON) and inspect binary formats only."
                    },
                    "search_zip": {
                        "type": "boolean",
                        "description": "Also inspect compressed archives (.zip Deflate/Zstd, .tar.gz, .tar.zst, .tar.bz2, .tar.xz, .7z)."
                    },
                    "no_archives": {
                        "type": "boolean",
                        "description": "Disable all archive traversal."
                    },
                    "respect_gitignore": {
                        "type": "boolean",
                        "description": "Respect .gitignore/.ignore rules (false by default so gitignored datasets are visible)."
                    },
                    "max_columns_per_table": {
                        "type": "integer",
                        "minimum": 1,
                        "description": "Optional cap on columns displayed per table."
                    },
                    "max_field_depth": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Maximum nested field depth (0 = top-level only; default 64)."
                    },
                    "max_files": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 1000,
                        "description": "Maximum files/archive members to emit (default 200, max 1000)."
                    }
                }
            }
        },
        {
            "name": "search",
            "title": "Search Structured Data Files",
            "description": "ripgrep (`rg`) for structured data and schemas: fast regex or literal search across table/sheet names, column/nested field names, text cell values, and file metadata in local data files and archives.",
            "annotations": read_only_annotations(),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "pattern": {
                        "type": "string",
                        "description": "Rust regex pattern (or literal text when fixed_strings is true)."
                    },
                    "paths": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional files or directories within the allowed workspace root(s)."
                    },
                    "scope": {
                        "type": "array",
                        "items": {
                            "type": "string",
                            "enum": ["all", "schema", "tables", "values", "metadata"]
                        },
                        "description": "Search scopes (defaults to all: schema, tables, values, metadata)."
                    },
                    "ignore_case": {
                        "type": "boolean",
                        "description": "Case-insensitive matching."
                    },
                    "smart_case": {
                        "type": "boolean",
                        "description": "Case-insensitive unless pattern contains uppercase characters."
                    },
                    "fixed_strings": {
                        "type": "boolean",
                        "description": "Treat pattern as a literal string."
                    },
                    "columns": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional case-insensitive column/nested-path globs."
                    },
                    "types": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Include only these format IDs/aliases (pass ['json'] for plain .json)."
                    },
                    "exclude_types": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Exclude these format IDs/aliases."
                    },
                    "no_text": {
                        "type": "boolean",
                        "description": "Skip text formats (CSV, TSV, JSONL, JSON)."
                    },
                    "all_types": {
                        "type": "boolean",
                        "description": "Also search non-text scalar values (numbers, booleans, dates, scalar VARIANT)."
                    },
                    "binary_as_utf8": {
                        "type": "boolean",
                        "description": "Search raw binary/BLOB columns as strict UTF-8 text."
                    },
                    "search_zip": {
                        "type": "boolean",
                        "description": "Also search compressed archives (-z)."
                    },
                    "no_archives": {
                        "type": "boolean",
                        "description": "Disable all archive traversal."
                    },
                    "respect_gitignore": {
                        "type": "boolean",
                        "description": "Respect .gitignore/.ignore rules (false by default)."
                    },
                    "max_matches_per_file": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 500,
                        "description": "Maximum matches per file (default 25, max 500)."
                    },
                    "max_total_matches": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 2000,
                        "description": "Maximum total matches returned across all files (default 200, max 2000)."
                    },
                    "max_field_depth": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Maximum nested field depth (0 = top-level only; default 64)."
                    }
                },
                "required": ["pattern"]
            }
        },
        {
            "name": "where",
            "title": "Trace Typed Column:Value Predicates",
            "description": "Structured column:value grep across data files: typed COLUMN_GLOB:VALUE predicates (ANDed on the same row) matching numeric, boolean, and string columns. Use instead of Python/SQL scripts to trace IDs, foreign keys, and exact values.",
            "annotations": read_only_annotations(),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "clauses": {
                        "type": "array",
                        "items": { "type": "string" },
                        "minItems": 1,
                        "description": "Non-empty list of COLUMN_GLOB:VALUE predicates (e.g. ['user_id*:1000', 'status:failed'])."
                    },
                    "paths": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional files or directories within the allowed workspace root(s)."
                    },
                    "ignore_case": {
                        "type": "boolean",
                        "description": "Case-insensitive string value matching."
                    },
                    "types": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Include only these format IDs/aliases."
                    },
                    "exclude_types": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Exclude these format IDs/aliases."
                    },
                    "no_text": {
                        "type": "boolean",
                        "description": "Skip text formats (CSV, TSV, JSONL, JSON)."
                    },
                    "binary_as_utf8": {
                        "type": "boolean",
                        "description": "Search raw binary/BLOB columns as strict UTF-8 text."
                    },
                    "search_zip": {
                        "type": "boolean",
                        "description": "Also search compressed archives (-z)."
                    },
                    "no_archives": {
                        "type": "boolean",
                        "description": "Disable all archive traversal."
                    },
                    "respect_gitignore": {
                        "type": "boolean",
                        "description": "Respect .gitignore/.ignore rules (false by default)."
                    },
                    "max_matches_per_file": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 500,
                        "description": "Maximum matches per file (default 25, max 500)."
                    },
                    "max_total_matches": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 2000,
                        "description": "Maximum total matches returned across all files (default 200, max 2000)."
                    },
                    "max_field_depth": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Maximum nested field depth (0 = top-level only; default 64)."
                    }
                },
                "required": ["clauses"]
            }
        }
    ])
}

fn handle_tools_call(roots: &[PathBuf], id: Value, params: &Value) -> Value {
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return json_error(id, -32602, "Invalid params: missing tool name");
    };
    let args = params.get("arguments").unwrap_or(&Value::Null);
    if !args.is_null() && !args.is_object() {
        return json_result(id, tool_error("arguments must be a JSON object"));
    }

    let result = match name {
        "catalog" => call_catalog(roots, args),
        "search" => call_search(roots, args),
        "where" => call_where(roots, args),
        _ => return json_error(id, -32602, format!("Unknown tool: {name}")),
    };

    match result {
        Ok(text) => json_result(
            id,
            json!({
                "content": [{ "type": "text", "text": text }],
                "isError": false,
            }),
        ),
        Err(msg) => json_result(id, tool_error(msg)),
    }
}

fn tool_error(message: impl Into<String>) -> Value {
    json!({
        "content": [{ "type": "text", "text": message.into() }],
        "isError": true,
    })
}

fn get_bool(args: &Value, key: &str) -> Result<bool, String> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(false),
        Some(Value::Bool(b)) => Ok(*b),
        Some(_) => Err(format!("'{key}' must be a boolean")),
    }
}

fn get_u64(args: &Value, key: &str) -> Result<Option<u64>, String> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .map(Some)
            .ok_or_else(|| format!("'{key}' must be a non-negative integer")),
    }
}

fn get_string_array(args: &Value, key: &str) -> Result<Vec<String>, String> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(Value::Array(items)) => items
            .iter()
            .map(|v| {
                v.as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| format!("'{key}' entries must be strings"))
            })
            .collect(),
        Some(_) => Err(format!("'{key}' must be an array of strings")),
    }
}

fn parse_formats(raw: &[String], key: &str) -> Result<Vec<Format>, String> {
    raw.iter()
        .map(|s| {
            Format::parse_type_name(s)
                .ok_or_else(|| format!("unknown format '{s}' in '{key}'"))
        })
        .collect()
}

fn parse_scope(raw: &[String]) -> Result<SearchScope, String> {
    if raw.is_empty() {
        return Ok(SearchScope::default());
    }
    let mut scope = SearchScope::none();
    for item in raw {
        match item.trim().to_ascii_lowercase().as_str() {
            "all" => scope = SearchScope::default(),
            "schema" => {
                scope.schema = true;
                scope.tables = true;
            }
            "tables" => scope.tables = true,
            "values" => scope.values = true,
            "metadata" => scope.metadata = true,
            other => {
                return Err(format!(
                    "invalid scope '{other}' (expected all, schema, tables, values, or metadata)"
                ));
            }
        }
    }
    Ok(scope)
}

fn resolve_confined_paths(roots: &[PathBuf], raw_paths: &[String]) -> Result<Vec<PathBuf>, String> {
    if raw_paths.is_empty() {
        return Ok(roots.to_vec());
    }
    let mut resolved = Vec::with_capacity(raw_paths.len());
    for raw in raw_paths {
        if raw.trim().is_empty() {
            return Err("paths entries must not be empty".to_owned());
        }
        let path = Path::new(raw);
        let candidate = if path.is_absolute() {
            path.to_path_buf()
        } else {
            // Check each workspace root for an existing confined match; otherwise fall back to roots[0].
            let mut found = None;
            for root in roots {
                let joined = root.join(path);
                if let Ok(canon) = std::fs::canonicalize(&joined)
                    && roots.iter().any(|r| canon.starts_with(r))
                {
                    found = Some(canon);
                    break;
                }
            }
            if let Some(canon) = found {
                resolved.push(canon);
                continue;
            }
            roots[0].join(path)
        };

        let canon = std::fs::canonicalize(&candidate)
            .map_err(|e| format!("path '{raw}' could not be resolved: {e}"))?;
        if !roots.iter().any(|r| canon.starts_with(r)) {
            return Err(format!(
                "path '{raw}' is outside allowed MCP workspace root(s)"
            ));
        }
        resolved.push(canon);
    }
    Ok(resolved)
}

fn relativize_path(roots: &[PathBuf], path: &Path) -> PathBuf {
    for root in roots {
        if let Ok(rel) = path.strip_prefix(root) {
            if rel.as_os_str().is_empty() {
                return path
                    .file_name()
                    .map(PathBuf::from)
                    .unwrap_or_else(|| path.to_path_buf());
            }
            if roots.len() > 1
                && let Some(root_name) = root.file_name()
            {
                return Path::new(root_name).join(rel);
            }
            return rel.to_path_buf();
        }
    }
    path.to_path_buf()
}

fn no_env_passwords() -> PasswordConfig {
    PasswordConfig {
        rules: Vec::new(),
        files: Vec::new(),
        try_default_passwords: false,
        read_env: false,
    }
}

fn build_walk_options(args: &Value) -> Result<WalkOptions, String> {
    let include_types = parse_formats(&get_string_array(args, "types")?, "types")?;
    let exclude_types = parse_formats(&get_string_array(args, "exclude_types")?, "exclude_types")?;
    Ok(WalkOptions {
        respect_gitignore: get_bool(args, "respect_gitignore")?,
        no_text: get_bool(args, "no_text")?,
        search_zip: get_bool(args, "search_zip")?,
        no_archives: get_bool(args, "no_archives")?,
        include_types,
        exclude_types,
        ..WalkOptions::default()
    })
}

fn truncate_chars(s: &str, max_chars: usize) -> String {
    let mut chars = s.char_indices();
    if let Some((byte_idx, _)) = chars.nth(max_chars) {
        format!("{}…", &s[..byte_idx])
    } else {
        s.to_owned()
    }
}

fn format_warnings_footer(warnings: &[String], total_warnings: usize) -> String {
    if warnings.is_empty() {
        return String::new();
    }
    let mut out = String::from("\nWarnings:\n");
    for w in warnings {
        out.push_str("- ");
        out.push_str(w);
        out.push('\n');
    }
    if total_warnings > warnings.len() {
        out.push_str(&format!(
            "- ... (+{} more warning(s))\n",
            total_warnings - warnings.len()
        ));
    }
    out
}

fn call_catalog(roots: &[PathBuf], args: &Value) -> Result<String, String> {
    let raw_paths = get_string_array(args, "paths")?;
    let paths = resolve_confined_paths(roots, &raw_paths)?;
    let walk = build_walk_options(args)?;
    let tables_only = get_bool(args, "tables_only")?;
    let icolumns = get_string_array(args, "columns")?;
    let max_columns = get_u64(args, "max_columns_per_table")?.filter(|&n| n > 0);
    let max_field_depth = get_u64(args, "max_field_depth")?.map(|n| n as usize);
    let max_files = get_u64(args, "max_files")?
        .map(|n| (n as usize).clamp(1, MAX_FILES_LIMIT))
        .unwrap_or(DEFAULT_MAX_FILES);

    let cfg = SearchConfig {
        pattern: String::new(),
        where_clauses: Vec::new(),
        paths,
        matcher: MatcherOptions::default(),
        walk,
        scope: if tables_only {
            SearchScope::tables_only()
        } else {
            SearchScope::schema_only()
        },
        columns: Vec::new(),
        icolumns,
        all_types: false,
        binary_as_utf8: false,
        max_count: max_columns,
        max_field_depth,
        max_archive_member_size: None,
        max_archive_depth: None,
        threads: 0,
        passwords: no_env_passwords(),
    };

    let cancel = Arc::new(AtomicBool::new(false));
    let mut out_buf = Vec::new();
    let mut warnings = Vec::new();
    let mut total_warnings = 0usize;
    let mut files_emitted = 0usize;
    let mut truncated_reason: Option<String> = None;

    catalog_paths_cancellable(&cfg, cancel, &mut |ev| match ev {
        CatalogEvent::Catalog(mut entry) => {
            if files_emitted >= max_files {
                truncated_reason = Some(format!(
                    "[truncated at {max_files} files; narrow with paths, types, columns, or tables_only]"
                ));
                return ControlFlow::Break(());
            }
            entry.path = relativize_path(roots, &entry.path);
            let mut line_buf = Vec::new();
            let mut scratch_err = Vec::new();
            let mut line_printer =
                CatalogPrinter::new(OutputFormat::Human, &mut line_buf, &mut scratch_err)
                    .with_heading(false)
                    .with_color_streams(false, false);
            if line_printer.write_event(&CatalogEvent::Catalog(entry)).is_ok() {
                if !out_buf.is_empty() && out_buf.len() + line_buf.len() > MAX_OUTPUT_BYTES {
                    truncated_reason = Some(format!(
                        "[truncated at {MAX_OUTPUT_BYTES} bytes after {files_emitted} files; narrow with paths, types, columns, tables_only, or max_columns_per_table]"
                    ));
                    return ControlFlow::Break(());
                }
                out_buf.extend_from_slice(&line_buf);
                files_emitted += 1;
            }
            ControlFlow::Continue(())
        }
        CatalogEvent::Warning {
            path,
            archive_path,
            message,
            ..
        } => {
            total_warnings += 1;
            if warnings.len() < MAX_WARNINGS_SHOWN {
                let rel = relativize_path(roots, &path);
                warnings.push(format!(
                    "{}: {message}",
                    format_event_path(&rel, &archive_path)
                ));
            }
            ControlFlow::Continue(())
        }
    })
    .map_err(|e| e.to_string())?;

    let mut text = String::from_utf8_lossy(&out_buf).into_owned();
    if files_emitted == 0 {
        text.push_str("No matching data files found.");
    }
    if let Some(reason) = truncated_reason {
        if !text.ends_with('\n') && !text.is_empty() {
            text.push('\n');
        }
        text.push_str(&reason);
        text.push('\n');
    }
    text.push_str(&format_warnings_footer(&warnings, total_warnings));
    Ok(text.trim_end().to_owned())
}

fn call_search(roots: &[PathBuf], args: &Value) -> Result<String, String> {
    let pattern = args
        .get("pattern")
        .and_then(Value::as_str)
        .ok_or_else(|| "'pattern' is required and must be a string".to_owned())?
        .to_owned();
    let raw_paths = get_string_array(args, "paths")?;
    let paths = resolve_confined_paths(roots, &raw_paths)?;
    let scope = parse_scope(&get_string_array(args, "scope")?)?;
    let walk = build_walk_options(args)?;
    let icolumns = get_string_array(args, "columns")?;
    let max_per_file = get_u64(args, "max_matches_per_file")?
        .map(|n| n.clamp(1, MAX_MATCHES_PER_FILE_LIMIT))
        .unwrap_or(DEFAULT_MAX_MATCHES_PER_FILE);
    let max_total = get_u64(args, "max_total_matches")?
        .map(|n| (n as usize).clamp(1, MAX_TOTAL_MATCHES_LIMIT))
        .unwrap_or(DEFAULT_MAX_TOTAL_MATCHES);
    let max_field_depth = get_u64(args, "max_field_depth")?.map(|n| n as usize);

    let cfg = SearchConfig {
        pattern,
        where_clauses: Vec::new(),
        paths,
        matcher: MatcherOptions {
            ignore_case: get_bool(args, "ignore_case")?,
            smart_case: get_bool(args, "smart_case")?,
            fixed_strings: get_bool(args, "fixed_strings")?,
        },
        walk,
        scope,
        columns: Vec::new(),
        icolumns,
        all_types: get_bool(args, "all_types")?,
        binary_as_utf8: get_bool(args, "binary_as_utf8")?,
        max_count: Some(max_per_file),
        max_field_depth,
        max_archive_member_size: None,
        max_archive_depth: None,
        threads: 0,
        passwords: no_env_passwords(),
    };

    run_search_tool(roots, &cfg, max_total)
}

fn call_where(roots: &[PathBuf], args: &Value) -> Result<String, String> {
    let clauses = get_string_array(args, "clauses")?;
    if clauses.is_empty() {
        return Err("'clauses' must be a non-empty array of COLUMN_GLOB:VALUE strings".to_owned());
    }
    let raw_paths = get_string_array(args, "paths")?;
    let paths = resolve_confined_paths(roots, &raw_paths)?;
    let walk = build_walk_options(args)?;
    let max_per_file = get_u64(args, "max_matches_per_file")?
        .map(|n| n.clamp(1, MAX_MATCHES_PER_FILE_LIMIT))
        .unwrap_or(DEFAULT_MAX_MATCHES_PER_FILE);
    let max_total = get_u64(args, "max_total_matches")?
        .map(|n| (n as usize).clamp(1, MAX_TOTAL_MATCHES_LIMIT))
        .unwrap_or(DEFAULT_MAX_TOTAL_MATCHES);
    let max_field_depth = get_u64(args, "max_field_depth")?.map(|n| n as usize);

    let cfg = SearchConfig {
        pattern: String::new(),
        where_clauses: clauses,
        paths,
        matcher: MatcherOptions {
            ignore_case: get_bool(args, "ignore_case")?,
            smart_case: false,
            fixed_strings: false,
        },
        walk,
        scope: SearchScope::default(),
        columns: Vec::new(),
        icolumns: Vec::new(),
        all_types: false,
        binary_as_utf8: get_bool(args, "binary_as_utf8")?,
        max_count: Some(max_per_file),
        max_field_depth,
        max_archive_member_size: None,
        max_archive_depth: None,
        threads: 0,
        passwords: no_env_passwords(),
    };

    run_search_tool(roots, &cfg, max_total)
}

fn run_search_tool(roots: &[PathBuf], cfg: &SearchConfig, max_total: usize) -> Result<String, String> {
    let cancel = Arc::new(AtomicBool::new(false));
    let mut out_buf = Vec::new();
    let mut warnings = Vec::new();
    let mut total_warnings = 0usize;
    let mut matches_emitted = 0usize;
    let mut truncated_reason: Option<String> = None;

    search_paths_cancellable(cfg, cancel, &mut |ev| match ev {
        SearchEvent::Match {
            path,
            archive_path,
            table,
            mut kind,
        } => {
            if matches_emitted >= max_total {
                truncated_reason = Some(format!(
                    "[truncated at {max_total} matches; narrow with paths, columns, types, or max_matches_per_file]"
                ));
                return ControlFlow::Break(());
            }
            if let MatchKind::Value { value, .. } = &mut kind {
                *value = truncate_chars(value, MAX_CELL_CHARS);
            }
            let rel_ev = SearchEvent::Match {
                path: relativize_path(roots, &path),
                archive_path,
                table,
                kind,
            };
            let mut line_buf = Vec::new();
            let mut scratch_err = Vec::new();
            let mut line_printer = Printer::new(OutputFormat::Human, &mut line_buf, &mut scratch_err)
                .with_heading(false)
                .with_color_streams(false, false);
            if line_printer.write_event(&rel_ev).is_ok() {
                if !out_buf.is_empty() && out_buf.len() + line_buf.len() > MAX_OUTPUT_BYTES {
                    truncated_reason = Some(format!(
                        "[truncated at {MAX_OUTPUT_BYTES} bytes after {matches_emitted} matches; narrow with paths, columns, types, or max_matches_per_file]"
                    ));
                    return ControlFlow::Break(());
                }
                out_buf.extend_from_slice(&line_buf);
                matches_emitted += 1;
            }
            ControlFlow::Continue(())
        }
        SearchEvent::Warning {
            path,
            archive_path,
            message,
            ..
        } => {
            total_warnings += 1;
            if warnings.len() < MAX_WARNINGS_SHOWN {
                let rel = relativize_path(roots, &path);
                warnings.push(format!(
                    "{}: {message}",
                    format_event_path(&rel, &archive_path)
                ));
            }
            ControlFlow::Continue(())
        }
        SearchEvent::Begin { .. } | SearchEvent::End { .. } => ControlFlow::Continue(()),
    })
    .map_err(|e| e.to_string())?;

    let mut text = String::from_utf8_lossy(&out_buf).into_owned();
    if matches_emitted == 0 {
        text.push_str("No matches found.");
    }
    if let Some(reason) = truncated_reason {
        if !text.ends_with('\n') && !text.is_empty() {
            text.push('\n');
        }
        text.push_str(&reason);
        text.push('\n');
    }
    text.push_str(&format_warnings_footer(&warnings, total_warnings));
    Ok(text.trim_end().to_owned())
}
