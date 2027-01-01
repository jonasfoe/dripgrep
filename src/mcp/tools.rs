//! MCP tool definitions, argument parsing, and confined execution handlers.

use std::collections::{HashMap, HashSet};
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use serde_json::{Value, json};

use crate::SearchConfig;
use crate::catalog::{CatalogEvent, catalog_paths_cancellable};
use crate::credentials::PasswordConfig;
use crate::format::SearchScope;
use crate::head::{HeadConfig, HeadEvent, head_paths_cancellable};
use crate::matcher::MatcherOptions;
use crate::model::{ArchiveKind, Format, MatchKind, SearchEvent, format_event_path};
use crate::search_paths_cancellable;
use crate::walk::WalkOptions;

use super::render::{
    CollectedMatch, CollectedWarning, MAX_CELL_CHARS, MAX_OUTPUT_BYTES, MAX_WARNINGS_COLLECTED,
    estimate_catalog_entry_bytes, render_catalog_response, render_count_response,
    render_files_response, render_head_response, render_search_response, truncate_chars,
};
use super::{
    build_root_labels, json_error, json_result, relativize_path, resolve_confined_paths, tool_error,
};

const DEFAULT_MAX_FILES: usize = 200;
const MAX_FILES_LIMIT: usize = 1000;
const DEFAULT_MAX_MATCHES_PER_FILE: u64 = 25;
const MAX_MATCHES_PER_FILE_LIMIT: u64 = 500;
const DEFAULT_MAX_TOTAL_MATCHES: usize = 200;
const MAX_TOTAL_MATCHES_LIMIT: usize = 2000;

const DEFAULT_HEAD_LIMIT: usize = 5;
const MAX_HEAD_LIMIT: usize = 50;
const DEFAULT_HEAD_MAX_COLUMNS: usize = 30;
const MAX_HEAD_COLUMNS_LIMIT: usize = 200;
const DEFAULT_HEAD_MAX_TABLES: usize = 10;
const MAX_HEAD_TABLES_LIMIT: usize = 50;

fn canonical_format_ids() -> Vec<&'static str> {
    Format::all_specs().iter().map(|spec| spec.id).collect()
}

fn supported_formats_summary() -> String {
    let mut default_parts = Vec::new();
    let mut opt_in_parts = Vec::new();
    for spec in Format::all_specs() {
        let joined = spec.extensions.join("/");
        if spec.default_enabled {
            default_parts.push(joined);
        } else {
            opt_in_parts.push(joined);
        }
    }
    let default_archives = ArchiveKind::DEFAULT_EXTENSIONS.join("/");
    let compressed_archives = ArchiveKind::COMPRESSED_EXTENSIONS.join("/");
    let opt_in_clause = if opt_in_parts.is_empty() {
        String::new()
    } else {
        format!(
            ", opt-in {} (auto-enabled on explicit file path, or via types:[\"json\"])",
            opt_in_parts.join(", ")
        )
    };
    format!(
        "Formats: {}{opt_in_clause}, and archives {default_archives} (+ {compressed_archives} via search_zip:true or archive!/member).",
        default_parts.join(", ")
    )
}

pub(super) fn mcp_instructions(allow_any_path: bool, pinned_roots: Option<&[PathBuf]>) -> String {
    let intro = if allow_any_path {
        "ripgrep (`rg`) for structured data files and schemas — read-only schema discovery, row previews, regex search, and typed column:value lookups. Omitted paths default to the workspace root(s); explicit paths may reference any readable filesystem path."
    } else {
        "ripgrep (`rg`) for structured data files and schemas — read-only, workspace-confined schema discovery, row previews, regex search, and typed column:value lookups."
    };
    let roots_line = match pinned_roots {
        Some(roots) if roots.len() > 1 => {
            let labels = build_root_labels(roots);
            let entries: Vec<String> = labels
                .iter()
                .zip(roots.iter())
                .map(|(label, root)| format!("{label} ({})", root.display()))
                .collect();
            format!("\nConfigured roots: {}.", entries.join(", "))
        }
        _ => String::new(),
    };
    format!(
        "{intro}{roots_line}\n\
{formats}\n\
Workflow:\n\
1. `catalog`: map files, tables/sheets, sizes, cheap row counts, and columns/types without scanning row data.\n\
2. `head`: preview the first few rows (TSV, default 5) of a file or table.\n\
3. `search` (regex/literal across table names, columns, text values, and metadata) or `where` (typed COLUMN_GLOB:VALUE AND predicates across numeric/bool/string types). Use `output_mode: \"files\"` or `\"count\"` on large folders.\n\
Defaults: `.gitignore` is NOT respected by default; hidden files/dot-directories are skipped by default (pass `hidden: true`; `.git/` is always skipped during walks); plain `.json` is skipped in directory walks (auto-enabled on explicit file paths, or pass `types: [\"json\"]`); compressed archives require `search_zip: true` (or direct `archive!/member` paths); numeric/date/bool regex matches require `all_types: true`; binary/BLOB UTF-8 search requires `binary_as_utf8: true`. Supported files that cannot be read emit warnings, and every response ends with a compact scan/skip coverage summary.",
        formats = supported_formats_summary()
    )
}

fn read_only_annotations() -> Value {
    json!({
        "readOnlyHint": true,
        "destructiveHint": false,
        "idempotentHint": true,
        "openWorldHint": false,
    })
}

pub(super) fn tool_definitions(allow_any_path: bool) -> Value {
    let formats = supported_formats_summary();
    let format_ids = canonical_format_ids();
    let paths_desc = if allow_any_path {
        "Optional files, directories, or virtual 'archive!/member' paths (nested 'outer!/inner!/member' supported). Omitted paths default to workspace root(s); explicit paths may reference any readable path on the filesystem. Virtual paths target only that member and implicitly enable compressed-archive access."
    } else {
        "Optional files, directories, or virtual 'archive!/member' paths (nested 'outer!/inner!/member' supported) inside allowed workspace root(s). Virtual paths target only that member and implicitly enable compressed-archive access."
    };
    let tables_desc = "Optional case-insensitive table/sheet/group globs for multi-table containers (DuckDB, SQLite, Excel, HDF5) only; single-table files (CSV, Parquet, Arrow, JSONL) are skipped when set.";
    let types_desc =
        "Include only these format IDs/aliases (plain JSON is off in directory walks by default).";

    json!([
        {
            "name": "catalog",
            "title": "Catalog Structured Data Files",
            "description": format!(
                "Schema-level map for data directories without row scans (like `rg --files` with schemas). Returns format, size, cheap row counts (Parquet/DuckDB/HDF5), tables/sheets, and columns/types (CSV/TSV report utf8 without type inference). {formats} Supported files that fail to read emit warnings, and responses report scan/skip coverage."
            ),
            "annotations": read_only_annotations(),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "paths": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": paths_desc
                    },
                    "tables_only": {
                        "type": "boolean",
                        "description": "When true, omit column lists and return a compact table/sheet/file overview."
                    },
                    "tables": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": tables_desc
                    },
                    "columns": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional case-insensitive column/nested-path globs (e.g. ['*email*', 'address.city']). Only matching tables/files are returned."
                    },
                    "types": {
                        "type": "array",
                        "items": { "type": "string", "enum": format_ids },
                        "description": types_desc
                    },
                    "exclude_types": {
                        "type": "array",
                        "items": { "type": "string", "enum": format_ids },
                        "description": "Exclude these format IDs."
                    },
                    "no_text": {
                        "type": "boolean",
                        "description": "Skip text formats (CSV, TSV, JSONL, JSON) and inspect binary formats only."
                    },
                    "search_zip": {
                        "type": "boolean",
                        "description": "Also inspect compressed archives (.tar.gz, .tgz, .tar.zst, .tzst, .tar.bz2, .tar.xz, .7z, Deflate/Zstd .zip)."
                    },
                    "no_archives": {
                        "type": "boolean",
                        "description": "Disable all archive traversal."
                    },
                    "respect_gitignore": {
                        "type": "boolean",
                        "description": "Respect .gitignore/.ignore rules (false by default so gitignored datasets are visible)."
                    },
                    "hidden": {
                        "type": "boolean",
                        "description": "Also search hidden files and dot-directories (e.g. .cache, .dvc; skips .git). False by default."
                    },
                    "glob": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional filename/path globs (rg -g syntax; prefix with '!' to exclude, e.g. ['*.parquet', '!*backup*'])."
                    },
                    "max_depth": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Optional maximum directory traversal depth."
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
            "name": "head",
            "title": "Preview First Rows of Data Files",
            "description": format!(
                "First-N-rows preview (like `head`) returning compact TSV tables grouped by file and table. {formats} Supported files that fail to read emit warnings, and responses report scan/skip coverage."
            ),
            "annotations": read_only_annotations(),
            "inputSchema": {
                "type": "object",
                "properties": {
                    "paths": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": paths_desc
                    },
                    "tables": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": tables_desc
                    },
                    "columns": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional case-insensitive column/nested-path globs."
                    },
                    "limit": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 50,
                        "description": "Maximum preview rows per table (default 5, max 50)."
                    },
                    "max_columns": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 200,
                        "description": "Maximum columns displayed per table (default 30, max 200)."
                    },
                    "max_tables": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 50,
                        "description": "Maximum tables/files emitted across the call (default 10, max 50)."
                    },
                    "types": {
                        "type": "array",
                        "items": { "type": "string", "enum": format_ids },
                        "description": types_desc
                    },
                    "exclude_types": {
                        "type": "array",
                        "items": { "type": "string", "enum": format_ids },
                        "description": "Exclude these format IDs."
                    },
                    "no_text": {
                        "type": "boolean",
                        "description": "Skip text formats (CSV, TSV, JSONL, JSON)."
                    },
                    "binary_as_utf8": {
                        "type": "boolean",
                        "description": "Render valid UTF-8 binary/BLOB cells as text instead of <binary N B>."
                    },
                    "search_zip": {
                        "type": "boolean",
                        "description": "Also inspect compressed archives (-z)."
                    },
                    "no_archives": {
                        "type": "boolean",
                        "description": "Disable all archive traversal."
                    },
                    "respect_gitignore": {
                        "type": "boolean",
                        "description": "Respect .gitignore/.ignore rules (false by default)."
                    },
                    "hidden": {
                        "type": "boolean",
                        "description": "Also search hidden files and dot-directories (e.g. .cache, .dvc; skips .git). False by default."
                    },
                    "glob": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional filename/path globs (rg -g syntax; prefix with '!' to exclude, e.g. ['*.parquet', '!*backup*'])."
                    },
                    "max_depth": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Optional maximum directory traversal depth."
                    }
                }
            }
        },
        {
            "name": "search",
            "title": "Search Structured Data Files",
            "description": format!(
                "ripgrep (`rg`) for structured data and schemas: regex or literal search across table/sheet names, column/nested field names, text cell values, and file metadata in one pass. {formats} Supported files that fail to read emit warnings, and responses report scan/skip coverage."
            ),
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
                        "description": paths_desc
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
                        "description": "Treat pattern as a literal substring (like rg -F); use the where tool for exact typed cell equality."
                    },
                    "word_regexp": {
                        "type": "boolean",
                        "description": "Match pattern only at word boundaries (like rg -w; wraps pattern in \\b(?:...)\\b)."
                    },
                    "columns": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional case-insensitive column/nested-path globs."
                    },
                    "tables": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": tables_desc
                    },
                    "types": {
                        "type": "array",
                        "items": { "type": "string", "enum": format_ids },
                        "description": types_desc
                    },
                    "exclude_types": {
                        "type": "array",
                        "items": { "type": "string", "enum": format_ids },
                        "description": "Exclude these format IDs."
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
                    "hidden": {
                        "type": "boolean",
                        "description": "Also search hidden files and dot-directories (e.g. .cache, .dvc; skips .git). False by default."
                    },
                    "glob": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional filename/path globs (rg -g syntax; prefix with '!' to exclude, e.g. ['*.parquet', '!*backup*'])."
                    },
                    "max_depth": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Optional maximum directory traversal depth."
                    },
                    "max_matches_per_file": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 500,
                        "description": "Maximum matches per file (default 25 in 'matches' mode; uncapped by default in 'count' mode; max 500). Capped files are marked as lower bounds."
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
                    },
                    "output_mode": {
                        "type": "string",
                        "enum": ["matches", "files", "count"],
                        "description": "Output mode: 'matches' (default, grouped row-merged hits), 'files' (matching paths only, stops after first hit per file), or 'count' (exact per-file match counts when max_matches_per_file is omitted; counts matched entries/cells, which can exceed distinct rows when multiple columns/clauses match the same row)."
                    }
                },
                "required": ["pattern"]
            }
        },
        {
            "name": "where",
            "title": "Trace Typed Column:Value Predicates",
            "description": format!(
                "Structured column:value grep across data files: typed COLUMN_GLOB:VALUE predicates (ANDed on the same row) matching numeric, boolean, and string columns to trace IDs, foreign keys, and exact values. {formats} Supported files that fail to read emit warnings, and responses report scan/skip coverage."
            ),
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
                    "tables": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": tables_desc
                    },
                    "paths": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": paths_desc
                    },
                    "ignore_case": {
                        "type": "boolean",
                        "description": "Case-insensitive string value matching."
                    },
                    "types": {
                        "type": "array",
                        "items": { "type": "string", "enum": format_ids },
                        "description": types_desc
                    },
                    "exclude_types": {
                        "type": "array",
                        "items": { "type": "string", "enum": format_ids },
                        "description": "Exclude these format IDs."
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
                    "hidden": {
                        "type": "boolean",
                        "description": "Also search hidden files and dot-directories (e.g. .cache, .dvc; skips .git). False by default."
                    },
                    "glob": {
                        "type": "array",
                        "items": { "type": "string" },
                        "description": "Optional filename/path globs (rg -g syntax; prefix with '!' to exclude, e.g. ['*.parquet', '!*backup*'])."
                    },
                    "max_depth": {
                        "type": "integer",
                        "minimum": 0,
                        "description": "Optional maximum directory traversal depth."
                    },
                    "max_matches_per_file": {
                        "type": "integer",
                        "minimum": 1,
                        "maximum": 500,
                        "description": "Maximum matches per file (default 25 in 'matches' mode; uncapped by default in 'count' mode; max 500). Capped files are marked as lower bounds."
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
                    },
                    "output_mode": {
                        "type": "string",
                        "enum": ["matches", "files", "count"],
                        "description": "Output mode: 'matches' (default, grouped row-merged hits), 'files' (matching paths only, stops after first hit per file), or 'count' (exact per-file match counts when max_matches_per_file is omitted; counts matched entries/cells, which can exceed distinct rows when multiple columns/clauses match the same row)."
                    }
                },
                "required": ["clauses"]
            }
        }
    ])
}

pub(super) fn handle_tools_call(
    roots: &[PathBuf],
    allow_any_path: bool,
    id: Value,
    params: &Value,
) -> Value {
    let Some(name) = params.get("name").and_then(Value::as_str) else {
        return json_error(id, -32602, "Invalid params: missing tool name");
    };
    let args = params.get("arguments").unwrap_or(&Value::Null);
    if !args.is_null() && !args.is_object() {
        return json_result(id, tool_error("arguments must be a JSON object"));
    }

    let result = match name {
        "catalog" => call_catalog(roots, allow_any_path, args),
        "head" => call_head(roots, allow_any_path, args),
        "search" => call_search(roots, allow_any_path, args),
        "where" => call_where(roots, allow_any_path, args),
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
            Format::parse_type_name(s).ok_or_else(|| format!("unknown format '{s}' in '{key}'"))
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
    let globs = get_string_array(args, "glob")?;
    let max_depth = get_u64(args, "max_depth")?.map(|n| n as usize);
    Ok(WalkOptions {
        respect_gitignore: get_bool(args, "respect_gitignore")?,
        hidden: get_bool(args, "hidden")?,
        max_depth,
        globs,
        no_text: get_bool(args, "no_text")?,
        search_zip: get_bool(args, "search_zip")?,
        no_archives: get_bool(args, "no_archives")?,
        include_types,
        exclude_types,
        ..WalkOptions::default()
    })
}

fn call_catalog(roots: &[PathBuf], allow_any_path: bool, args: &Value) -> Result<String, String> {
    let raw_paths = get_string_array(args, "paths")?;
    let paths = resolve_confined_paths(roots, allow_any_path, &raw_paths)?;
    let walk = build_walk_options(args)?;
    let tables_only = get_bool(args, "tables_only")?;
    let tables = get_string_array(args, "tables")?;
    let icolumns = get_string_array(args, "columns")?;
    let max_columns = match get_u64(args, "max_columns_per_table")? {
        Some(0) => return Err("'max_columns_per_table' must be >= 1".to_owned()),
        other => other,
    };
    let max_field_depth = get_u64(args, "max_field_depth")?.map(|n| n as usize);
    let max_files = get_u64(args, "max_files")?
        .map(|n| (n as usize).clamp(1, MAX_FILES_LIMIT))
        .unwrap_or(DEFAULT_MAX_FILES);

    let cfg = SearchConfig {
        pattern: String::new(),
        patterns: Vec::new(),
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
        tables,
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
    let mut entries = Vec::new();
    let mut approx_bytes = 0usize;
    let mut warnings = Vec::new();
    let mut total_warnings = 0usize;
    let mut truncated_by_files = false;
    let mut truncated_by_early_bytes = false;

    let summary = catalog_paths_cancellable(&cfg, cancel, &mut |ev| match ev {
        CatalogEvent::Catalog(mut entry) => {
            if entries.len() >= max_files {
                truncated_by_files = true;
                return ControlFlow::Break(());
            }
            if !entries.is_empty() && approx_bytes >= MAX_OUTPUT_BYTES * 8 {
                truncated_by_early_bytes = true;
                return ControlFlow::Break(());
            }
            entry.path = relativize_path(roots, &entry.path);
            approx_bytes = approx_bytes.saturating_add(estimate_catalog_entry_bytes(&entry));
            entries.push(entry);
            ControlFlow::Continue(())
        }
        CatalogEvent::Warning {
            path,
            archive_path,
            code,
            message,
        } => {
            total_warnings += 1;
            if warnings.len() < MAX_WARNINGS_COLLECTED {
                let rel = relativize_path(roots, &path);
                warnings.push(CollectedWarning {
                    display_path: format_event_path(&rel, &archive_path),
                    code,
                    message,
                });
            }
            ControlFlow::Continue(())
        }
    })
    .map_err(|e| e.to_string())?;

    Ok(render_catalog_response(
        entries,
        max_files,
        truncated_by_files,
        truncated_by_early_bytes,
        MAX_OUTPUT_BYTES,
        &warnings,
        total_warnings,
        !cfg.tables.is_empty(),
        &summary.discovery,
    ))
}

fn call_head(roots: &[PathBuf], allow_any_path: bool, args: &Value) -> Result<String, String> {
    let raw_paths = get_string_array(args, "paths")?;
    let paths = resolve_confined_paths(roots, allow_any_path, &raw_paths)?;
    let walk = build_walk_options(args)?;
    let tables = get_string_array(args, "tables")?;
    let icolumns = get_string_array(args, "columns")?;
    let limit = get_u64(args, "limit")?
        .map(|n| (n as usize).clamp(1, MAX_HEAD_LIMIT))
        .unwrap_or(DEFAULT_HEAD_LIMIT);
    let max_columns = get_u64(args, "max_columns")?
        .map(|n| (n as usize).clamp(1, MAX_HEAD_COLUMNS_LIMIT))
        .unwrap_or(DEFAULT_HEAD_MAX_COLUMNS);
    let max_tables = get_u64(args, "max_tables")?
        .map(|n| (n as usize).clamp(1, MAX_HEAD_TABLES_LIMIT))
        .unwrap_or(DEFAULT_HEAD_MAX_TABLES);

    let cfg = HeadConfig {
        paths,
        walk,
        columns: Vec::new(),
        icolumns,
        tables,
        rows: limit,
        max_columns: Some(max_columns),
        binary_as_utf8: get_bool(args, "binary_as_utf8")?,
        max_archive_member_size: None,
        max_archive_depth: None,
        passwords: no_env_passwords(),
        sort_by_path: false,
    };

    let cancel = Arc::new(AtomicBool::new(false));
    let mut entries = Vec::new();
    let mut tables_collected = 0usize;
    let mut warnings = Vec::new();
    let mut total_warnings = 0usize;
    let mut truncated_by_tables = false;

    let summary = head_paths_cancellable(&cfg, cancel, &mut |ev| match ev {
        HeadEvent::Head(mut entry) => {
            if tables_collected >= max_tables {
                truncated_by_tables = true;
                return ControlFlow::Break(());
            }
            let remaining = max_tables - tables_collected;
            if entry.tables.len() > remaining {
                entry.tables.truncate(remaining);
                truncated_by_tables = true;
            }
            entry.path = relativize_path(roots, &entry.path);
            tables_collected += entry.tables.len();
            entries.push(entry);
            if truncated_by_tables {
                ControlFlow::Break(())
            } else {
                ControlFlow::Continue(())
            }
        }
        HeadEvent::Warning {
            path,
            archive_path,
            code,
            message,
        } => {
            total_warnings += 1;
            if warnings.len() < MAX_WARNINGS_COLLECTED {
                let rel = relativize_path(roots, &path);
                warnings.push(CollectedWarning {
                    display_path: format_event_path(&rel, &archive_path),
                    code,
                    message,
                });
            }
            ControlFlow::Continue(())
        }
    })
    .map_err(|e| e.to_string())?;

    Ok(render_head_response(
        entries,
        max_tables,
        truncated_by_tables,
        MAX_OUTPUT_BYTES,
        &warnings,
        total_warnings,
        !cfg.tables.is_empty(),
        &summary.discovery,
    ))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum McpSearchOutputMode {
    Matches,
    Files,
    Count,
}

fn parse_output_mode(args: &Value) -> Result<McpSearchOutputMode, String> {
    match args.get("output_mode") {
        None | Some(Value::Null) => Ok(McpSearchOutputMode::Matches),
        Some(Value::String(s)) => match s.trim().to_ascii_lowercase().as_str() {
            "matches" => Ok(McpSearchOutputMode::Matches),
            "files" => Ok(McpSearchOutputMode::Files),
            "count" => Ok(McpSearchOutputMode::Count),
            other => Err(format!(
                "invalid output_mode '{other}' (expected 'matches', 'files', or 'count')"
            )),
        },
        Some(_) => {
            Err("'output_mode' must be a string ('matches', 'files', or 'count')".to_owned())
        }
    }
}

fn call_search(roots: &[PathBuf], allow_any_path: bool, args: &Value) -> Result<String, String> {
    let pattern = args
        .get("pattern")
        .and_then(Value::as_str)
        .ok_or_else(|| "'pattern' is required and must be a string".to_owned())?
        .to_owned();
    let raw_paths = get_string_array(args, "paths")?;
    let paths = resolve_confined_paths(roots, allow_any_path, &raw_paths)?;
    let scope = parse_scope(&get_string_array(args, "scope")?)?;
    let walk = build_walk_options(args)?;
    let tables = get_string_array(args, "tables")?;
    let icolumns = get_string_array(args, "columns")?;
    let output_mode = parse_output_mode(args)?;
    let explicit_max_per_file =
        get_u64(args, "max_matches_per_file")?.map(|n| n.clamp(1, MAX_MATCHES_PER_FILE_LIMIT));
    let per_file_cap = match output_mode {
        McpSearchOutputMode::Matches => {
            Some(explicit_max_per_file.unwrap_or(DEFAULT_MAX_MATCHES_PER_FILE))
        }
        McpSearchOutputMode::Files => None,
        McpSearchOutputMode::Count => explicit_max_per_file,
    };
    let max_count = match output_mode {
        McpSearchOutputMode::Matches | McpSearchOutputMode::Count => {
            per_file_cap.map(|c| c.saturating_add(1))
        }
        McpSearchOutputMode::Files => Some(1),
    };
    let max_total = get_u64(args, "max_total_matches")?
        .map(|n| (n as usize).clamp(1, MAX_TOTAL_MATCHES_LIMIT))
        .unwrap_or(DEFAULT_MAX_TOTAL_MATCHES);
    let max_field_depth = get_u64(args, "max_field_depth")?.map(|n| n as usize);

    let cfg = SearchConfig {
        pattern,
        patterns: Vec::new(),
        where_clauses: Vec::new(),
        paths,
        matcher: MatcherOptions {
            ignore_case: get_bool(args, "ignore_case")?,
            smart_case: get_bool(args, "smart_case")?,
            fixed_strings: get_bool(args, "fixed_strings")?,
            word_regexp: get_bool(args, "word_regexp")?,
        },
        walk,
        scope,
        columns: Vec::new(),
        icolumns,
        tables,
        all_types: get_bool(args, "all_types")?,
        binary_as_utf8: get_bool(args, "binary_as_utf8")?,
        max_count,
        max_field_depth,
        max_archive_member_size: None,
        max_archive_depth: None,
        threads: 0,
        passwords: no_env_passwords(),
    };

    run_search_tool(roots, &cfg, max_total, per_file_cap, output_mode)
}

fn call_where(roots: &[PathBuf], allow_any_path: bool, args: &Value) -> Result<String, String> {
    let clauses = get_string_array(args, "clauses")?;
    if clauses.is_empty() {
        return Err("'clauses' must be a non-empty array of COLUMN_GLOB:VALUE strings".to_owned());
    }
    let raw_paths = get_string_array(args, "paths")?;
    let paths = resolve_confined_paths(roots, allow_any_path, &raw_paths)?;
    let walk = build_walk_options(args)?;
    let tables = get_string_array(args, "tables")?;
    let output_mode = parse_output_mode(args)?;
    let explicit_max_per_file =
        get_u64(args, "max_matches_per_file")?.map(|n| n.clamp(1, MAX_MATCHES_PER_FILE_LIMIT));
    let per_file_cap = match output_mode {
        McpSearchOutputMode::Matches => {
            Some(explicit_max_per_file.unwrap_or(DEFAULT_MAX_MATCHES_PER_FILE))
        }
        McpSearchOutputMode::Files => None,
        McpSearchOutputMode::Count => explicit_max_per_file,
    };
    let max_count = match output_mode {
        McpSearchOutputMode::Matches | McpSearchOutputMode::Count => {
            per_file_cap.map(|c| c.saturating_add(1))
        }
        McpSearchOutputMode::Files => Some(1),
    };
    let max_total = get_u64(args, "max_total_matches")?
        .map(|n| (n as usize).clamp(1, MAX_TOTAL_MATCHES_LIMIT))
        .unwrap_or(DEFAULT_MAX_TOTAL_MATCHES);
    let max_field_depth = get_u64(args, "max_field_depth")?.map(|n| n as usize);

    let cfg = SearchConfig {
        pattern: String::new(),
        patterns: Vec::new(),
        where_clauses: clauses,
        paths,
        matcher: MatcherOptions {
            ignore_case: get_bool(args, "ignore_case")?,
            smart_case: false,
            fixed_strings: false,
            word_regexp: false,
        },
        walk,
        scope: SearchScope::default(),
        columns: Vec::new(),
        icolumns: Vec::new(),
        tables,
        all_types: false,
        binary_as_utf8: get_bool(args, "binary_as_utf8")?,
        max_count,
        max_field_depth,
        max_archive_member_size: None,
        max_archive_depth: None,
        threads: 0,
        passwords: no_env_passwords(),
    };

    run_search_tool(roots, &cfg, max_total, per_file_cap, output_mode)
}

fn run_search_tool(
    roots: &[PathBuf],
    cfg: &SearchConfig,
    max_total: usize,
    per_file_cap: Option<u64>,
    output_mode: McpSearchOutputMode,
) -> Result<String, String> {
    let cancel = Arc::new(AtomicBool::new(false));
    let mut matches = Vec::new();
    let mut next_seq = 0usize;
    let mut per_file_emitted: HashMap<String, u64> = HashMap::new();
    let mut capped_files: HashSet<String> = HashSet::new();
    let mut seen_files = HashSet::new();
    let mut files = Vec::new();
    let mut counts: Vec<(String, u64, bool)> = Vec::new();
    let mut warnings = Vec::new();
    let mut total_warnings = 0usize;
    let mut truncated_by_count = false;

    let summary = search_paths_cancellable(cfg, cancel, &mut |ev| match ev {
        SearchEvent::Match {
            path,
            archive_path,
            table,
            mut kind,
        } => {
            match output_mode {
                McpSearchOutputMode::Matches => {
                    let rel = relativize_path(roots, &path);
                    let display_path = format_event_path(&rel, &archive_path);
                    let seen = per_file_emitted.entry(display_path.clone()).or_insert(0);
                    if let Some(cap) = per_file_cap
                        && *seen >= cap
                    {
                        capped_files.insert(display_path);
                        return ControlFlow::Continue(());
                    }
                    if matches.len() >= max_total {
                        truncated_by_count = true;
                        return ControlFlow::Break(());
                    }
                    if let MatchKind::Value { value, .. } = &mut kind {
                        *value = truncate_chars(value, MAX_CELL_CHARS);
                    }
                    *seen += 1;
                    matches.push(CollectedMatch {
                        seq: next_seq,
                        display_path,
                        table,
                        kind,
                    });
                    next_seq += 1;
                }
                McpSearchOutputMode::Files => {
                    let rel = relativize_path(roots, &path);
                    let display_path = format_event_path(&rel, &archive_path);
                    if seen_files.insert(display_path.clone()) {
                        if files.len() >= max_total {
                            truncated_by_count = true;
                            return ControlFlow::Break(());
                        }
                        files.push(display_path);
                    }
                }
                McpSearchOutputMode::Count => {}
            }
            ControlFlow::Continue(())
        }
        SearchEvent::Warning {
            path,
            archive_path,
            code,
            message,
        } => {
            total_warnings += 1;
            if warnings.len() < MAX_WARNINGS_COLLECTED {
                let rel = relativize_path(roots, &path);
                warnings.push(CollectedWarning {
                    display_path: format_event_path(&rel, &archive_path),
                    code,
                    message,
                });
            }
            ControlFlow::Continue(())
        }
        SearchEvent::End {
            path,
            archive_path,
            stats,
        } => {
            if output_mode == McpSearchOutputMode::Count {
                let raw = stats.total_matches();
                if raw > 0 {
                    if counts.len() >= max_total {
                        truncated_by_count = true;
                        return ControlFlow::Break(());
                    }
                    let (reported, capped) = match per_file_cap {
                        Some(cap) if raw > cap => (cap, true),
                        _ => (raw, false),
                    };
                    let rel = relativize_path(roots, &path);
                    counts.push((format_event_path(&rel, &archive_path), reported, capped));
                }
            }
            ControlFlow::Continue(())
        }
        SearchEvent::Begin { .. } => ControlFlow::Continue(()),
    })
    .map_err(|e| e.to_string())?;

    let is_pattern_search = cfg.where_clauses.is_empty();
    Ok(match output_mode {
        McpSearchOutputMode::Matches => render_search_response(
            matches,
            max_total,
            truncated_by_count,
            MAX_OUTPUT_BYTES,
            per_file_cap,
            &capped_files,
            &warnings,
            total_warnings,
            !cfg.tables.is_empty(),
            is_pattern_search,
            cfg.all_types,
            &summary.discovery,
        ),
        McpSearchOutputMode::Files => render_files_response(
            files,
            max_total,
            truncated_by_count,
            MAX_OUTPUT_BYTES,
            &warnings,
            total_warnings,
            !cfg.tables.is_empty(),
            is_pattern_search,
            cfg.all_types,
            &summary.discovery,
        ),
        McpSearchOutputMode::Count => render_count_response(
            counts,
            max_total,
            truncated_by_count,
            MAX_OUTPUT_BYTES,
            per_file_cap,
            &warnings,
            total_warnings,
            !cfg.tables.is_empty(),
            is_pattern_search,
            cfg.all_types,
            &summary.discovery,
        ),
    })
}
