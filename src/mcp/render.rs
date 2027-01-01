//! Token-efficient, deterministically sorted and grouped formatters for MCP responses.

use std::collections::HashSet;
use std::fmt::Write as _;

use crate::catalog::{CatalogEntry, CatalogEvent, CatalogPrinter};
use crate::head::{HeadEntry, escape_tsv_cell, format_row_summary};
use crate::model::{DiscoveryStats, MatchKind, WarningCode, format_event_path};
use crate::output::{OutputFormat, format_column_path, single_line};

pub(super) const MAX_OUTPUT_BYTES: usize = 64 * 1024;
pub(super) const MAX_CELL_CHARS: usize = 500;
const MAX_HEAD_CELL_CHARS: usize = 200;
const MAX_WARNINGS_SHOWN: usize = 10;
const MAX_WARNING_PATH_CHARS: usize = 200;
const MAX_WARNING_MSG_CHARS: usize = 300;
pub(super) const MAX_WARNINGS_COLLECTED: usize = 1000;
const TABLE_FILTER_EMPTY_HINT: &str = " (Note: `tables` only matches internal tables/sheets/groups in multi-table containers like DuckDB, SQLite, Excel, and HDF5 — omit `tables` for single-table files like CSV, Parquet, Arrow, or JSONL.)";
const NON_TEXT_EMPTY_HINT: &str = " (Note: non-text scalar columns are skipped by default; pass all_types: true or use the where tool for numeric/boolean/date values.)";

/// Structured warning captured during an MCP tool call so hints can be rendered using MCP parameter names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CollectedWarning {
    pub(super) display_path: String,
    pub(super) code: Option<WarningCode>,
    pub(super) message: String,
}

fn format_mcp_warning(w: &CollectedWarning) -> String {
    let msg = match w.code {
        Some(WarningCode::CompressedArchiveSkipped) => {
            if w.message.contains("pass -z to search compressed archives") {
                w.message.replace(
                    "pass -z to search compressed archives",
                    "pass search_zip: true (or target an archive!/member path directly)",
                )
            } else {
                w.message.clone()
            }
        }
        Some(WarningCode::DepthTruncated) => w.message.replace(
            "use --max-field-depth to adjust",
            "use max_field_depth to adjust",
        ),
        Some(WarningCode::UnsupportedFormat) => w
            .message
            .replace(" (run --type-list to see supported formats)", ""),
        Some(WarningCode::ExcludedByFilter) => w
            .message
            .replace("--no-archives", "no_archives: true")
            .replace("--no-text", "no_text: true")
            .replace("-T/--type-not", "exclude_types")
            .replace("-t/--type", "types"),
        Some(WarningCode::Encrypted) => {
            if w.message.contains("password") {
                "encrypted file or archive requires a password (MCP is read-only without password supply; decrypt or run `dripgrep --password-file` in the CLI)".to_owned()
            } else {
                w.message.clone()
            }
        }
        _ => w.message.clone(),
    };
    format!(
        "{}: {}",
        truncate_chars(&w.display_path, MAX_WARNING_PATH_CHARS),
        truncate_chars(&msg, MAX_WARNING_MSG_CHARS)
    )
}

pub(super) fn format_coverage_footer(discovery: &DiscoveryStats, stopped_early: bool) -> String {
    let total = discovery.total_scanned();
    let mut fmt_counts: Vec<(&str, u64)> = discovery
        .scanned_by_format
        .iter()
        .filter(|&(_, c)| *c > 0)
        .map(|(k, v)| (k.as_str(), *v))
        .collect();
    fmt_counts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));

    let file_word = if total == 1 && !stopped_early {
        "file"
    } else {
        "files"
    };
    let count_str = if stopped_early {
        format!("{total}+")
    } else {
        total.to_string()
    };

    let mut head = if fmt_counts.is_empty() {
        if stopped_early {
            format!("scanned {count_str} {file_word} (stopped early)")
        } else {
            format!("scanned {count_str} {file_word}")
        }
    } else {
        let breakdown: Vec<String> = fmt_counts.iter().map(|(f, c)| format!("{c} {f}")).collect();
        if stopped_early {
            format!(
                "scanned {count_str} {file_word} (stopped early; {})",
                breakdown.join(", ")
            )
        } else {
            format!("scanned {count_str} {file_word} ({})", breakdown.join(", "))
        }
    };

    let mut skips = Vec::new();
    if discovery.skipped_opt_in_json > 0 {
        skips.push(format!(
            "{} json (types:[\"json\"])",
            discovery.skipped_opt_in_json
        ));
    }
    let compressed = discovery.skipped_compressed_archives + discovery.skipped_compressed_members;
    if compressed > 0 {
        let word = if compressed == 1 {
            "compressed archive"
        } else {
            "compressed archives"
        };
        skips.push(format!("{compressed} {word} (search_zip:true)"));
    }
    if discovery.skipped_by_filter > 0 {
        skips.push(format!("{} filtered", discovery.skipped_by_filter));
    }
    if !discovery.skipped_unsupported.is_empty() {
        let unsup_total: u64 = discovery.skipped_unsupported.values().sum();
        let mut exts: Vec<(&str, u64)> = discovery
            .skipped_unsupported
            .iter()
            .map(|(k, v)| (k.as_str(), *v))
            .collect();
        exts.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(b.0)));
        let ext_list: Vec<String> = exts.iter().map(|(e, c)| format!("{e}: {c}")).collect();
        skips.push(format!(
            "{unsup_total} unsupported ({})",
            ext_list.join(", ")
        ));
    }

    if !skips.is_empty() {
        head.push_str("; skipped: ");
        head.push_str(&skips.join(", "));
    }

    format!("[{head}]")
}

pub(super) fn truncate_chars(s: &str, max_chars: usize) -> String {
    let mut chars = s.char_indices();
    if let Some((byte_idx, _)) = chars.nth(max_chars) {
        format!("{}…", &s[..byte_idx])
    } else {
        s.to_owned()
    }
}

fn truncate_bytes_utf8(s: &str, max_bytes: usize, prefer_newline: bool) -> String {
    truncate_bytes_utf8_after_headers(s, max_bytes, prefer_newline.then_some(0))
}

fn truncate_bytes_utf8_after_headers(
    s: &str,
    max_bytes: usize,
    header_lines: Option<usize>,
) -> String {
    if s.len() <= max_bytes {
        return s.to_owned();
    }
    if let Some(skip_headers) = header_lines {
        let mut limit = max_bytes;
        while limit > 0 && !s.is_char_boundary(limit) {
            limit -= 1;
        }
        // Only snap to a newline if the prefix contains at least one content line
        // beyond the leading header line(s), avoiding orphan headers when the first
        // content line exceeds `max_bytes`.
        if let Some(pos) = s[..limit].rfind('\n') {
            let completed_lines = s[..=pos].bytes().filter(|&b| b == b'\n').count();
            if completed_lines > skip_headers {
                return s[..=pos].to_owned();
            }
        }
    }
    let suffix = "…\n";
    if max_bytes < suffix.len() {
        return String::new();
    }
    let budget = max_bytes - suffix.len();
    let mut end = budget;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    let mut out = String::with_capacity(end + suffix.len());
    out.push_str(&s[..end]);
    out.push_str(suffix);
    out
}

fn format_warnings_footer(warnings: &[CollectedWarning], total_warnings: usize) -> String {
    if warnings.is_empty() {
        return String::new();
    }
    let mut formatted: Vec<String> = warnings.iter().map(format_mcp_warning).collect();
    formatted.sort_unstable();
    let shown = formatted.len().min(MAX_WARNINGS_SHOWN);
    let mut out = String::from("\nWarnings:\n");
    for w in &formatted[..shown] {
        out.push_str("- ");
        out.push_str(w);
        out.push('\n');
    }
    if total_warnings > shown {
        out.push_str(&format!(
            "- ... (+{} more warning(s))\n",
            total_warnings - shown
        ));
    }
    out
}

fn append_coverage_footer(out: &mut String, discovery: &DiscoveryStats, stopped_early: bool) {
    if !out.is_empty() && !out.ends_with('\n') {
        out.push('\n');
    }
    out.push_str(&format_coverage_footer(discovery, stopped_early));
    out.push('\n');
}

pub(super) fn estimate_catalog_entry_bytes(entry: &CatalogEntry) -> usize {
    let mut n = entry.path.as_os_str().len()
        + entry
            .archive_path
            .iter()
            .map(|s| s.len() + 2)
            .sum::<usize>()
        + 32;
    for tbl in &entry.tables {
        n += tbl.name.as_deref().map_or(0, str::len) + 24;
        for col in &tbl.columns {
            n += col.column.len()
                + col.field_path.as_deref().map_or(0, |s| s.len() + 1)
                + col.data_type.len()
                + 5;
        }
    }
    n
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_catalog_response(
    mut entries: Vec<CatalogEntry>,
    max_files: usize,
    truncated_by_files: bool,
    truncated_by_early_bytes: bool,
    max_bytes: usize,
    warnings: &[CollectedWarning],
    total_warnings: usize,
    has_table_filter: bool,
    discovery: &DiscoveryStats,
) -> String {
    entries.sort_by(|a, b| {
        let pa = format_event_path(&a.path, &a.archive_path);
        let pb = format_event_path(&b.path, &b.archive_path);
        pa.cmp(&pb)
    });

    let warnings_footer = format_warnings_footer(warnings, total_warnings);
    let coverage_reserve = format_coverage_footer(discovery, true).len() + 1;
    let reason_reserve = format!(
        "[truncated at {max_bytes} bytes after {} files; narrow with paths, types, columns, tables_only, or max_columns_per_table]\n",
        entries.len()
    )
    .len()
        + 1;
    let body_budget =
        max_bytes.saturating_sub(warnings_footer.len() + coverage_reserve + reason_reserve);

    let mut out = String::new();
    let mut files_emitted = 0usize;
    let mut truncated_reason: Option<String> = None;

    for entry in entries {
        let mut entry_buf = Vec::new();
        let mut scratch_err = Vec::new();
        let mut printer =
            CatalogPrinter::new(OutputFormat::Human, &mut entry_buf, &mut scratch_err)
                .with_heading(true)
                .with_color_streams(false, false);
        if printer.write_event(&CatalogEvent::Catalog(entry)).is_err() {
            continue;
        }
        let entry_str = String::from_utf8_lossy(&entry_buf);
        let sep = if out.is_empty() { "" } else { "\n" };

        if !out.is_empty() && out.len() + sep.len() + entry_str.len() > body_budget {
            truncated_reason = Some(format!(
                "[truncated at {max_bytes} bytes after {files_emitted} files; narrow with paths, types, columns, tables_only, or max_columns_per_table]"
            ));
            break;
        }
        if out.is_empty() && entry_str.len() > body_budget {
            out.push_str(&truncate_bytes_utf8_after_headers(
                &entry_str,
                body_budget,
                Some(1),
            ));
            files_emitted = 1;
            truncated_reason = Some(format!(
                "[truncated at {max_bytes} bytes after {files_emitted} files; narrow with paths, types, columns, tables_only, or max_columns_per_table]"
            ));
            break;
        }

        out.push_str(sep);
        out.push_str(&entry_str);
        files_emitted += 1;
    }

    if truncated_reason.is_none() {
        if truncated_by_early_bytes {
            truncated_reason = Some(format!(
                "[truncated at {max_bytes} bytes after {files_emitted} files; narrow with paths, types, columns, tables_only, or max_columns_per_table]"
            ));
        } else if truncated_by_files {
            truncated_reason = Some(format!(
                "[truncated at {max_files} files; narrow with paths, types, columns, or tables_only]"
            ));
        }
    }

    if files_emitted == 0 {
        out.push_str("No matching data files found.");
        if has_table_filter {
            out.push_str(TABLE_FILTER_EMPTY_HINT);
        }
    }
    if let Some(reason) = truncated_reason {
        if !out.ends_with('\n') && !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&reason);
        out.push('\n');
    }
    out.push_str(&warnings_footer);
    append_coverage_footer(
        &mut out,
        discovery,
        truncated_by_files || truncated_by_early_bytes,
    );
    out.trim_end().to_owned()
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_head_response(
    mut entries: Vec<HeadEntry>,
    max_tables: usize,
    truncated_by_tables: bool,
    max_bytes: usize,
    warnings: &[CollectedWarning],
    total_warnings: usize,
    has_table_filter: bool,
    discovery: &DiscoveryStats,
) -> String {
    entries.sort_by(|a, b| {
        let pa = format_event_path(&a.path, &a.archive_path);
        let pb = format_event_path(&b.path, &b.archive_path);
        pa.cmp(&pb)
    });

    let warnings_footer = format_warnings_footer(warnings, total_warnings);
    let coverage_reserve = format_coverage_footer(discovery, true).len() + 1;
    let total_tables: usize = entries.iter().map(|e| e.tables.len()).sum();
    let reason_reserve = format!(
        "[truncated at {max_bytes} bytes after {total_tables} tables; narrow with paths, tables, columns, limit, or max_columns]\n"
    )
    .len()
        + 1;
    let body_budget =
        max_bytes.saturating_sub(warnings_footer.len() + coverage_reserve + reason_reserve);

    let mut out = String::new();
    let mut tables_emitted = 0usize;
    let mut truncated_reason: Option<String> = None;

    'outer: for entry in entries {
        let display_path = format_event_path(&entry.path, &entry.archive_path);
        let single_unnamed = entry.tables.len() == 1 && entry.tables[0].name.is_none();
        let mut emitted_file_header = false;

        for tbl in &entry.tables {
            let mut chunk = String::new();
            let row_summary = format_row_summary(tbl.rows.len(), tbl.total_rows, tbl.has_more_rows);
            let meta_summary = match tbl.columns_truncated {
                Some(more) => format!("{row_summary}; +{more} more cols"),
                None => row_summary,
            };

            let indent = if single_unnamed {
                if !out.is_empty() {
                    chunk.push('\n');
                }
                let _ = writeln!(chunk, "{display_path} ({meta_summary})");
                "  "
            } else {
                if !emitted_file_header {
                    if !out.is_empty() {
                        chunk.push('\n');
                    }
                    let _ = writeln!(chunk, "{display_path}");
                }
                if let Some(name) = tbl.name.as_deref() {
                    let _ = writeln!(chunk, "  {name} ({meta_summary}):");
                } else {
                    let _ = writeln!(chunk, "  ({meta_summary}):");
                }
                "    "
            };

            if !tbl.columns.is_empty() {
                chunk.push_str(indent);
                for (idx, col) in tbl.columns.iter().enumerate() {
                    if idx > 0 {
                        chunk.push('\t');
                    }
                    let escaped = escape_tsv_cell(col);
                    chunk.push_str(&truncate_chars(&escaped, MAX_HEAD_CELL_CHARS));
                }
                chunk.push('\n');

                for row in &tbl.rows {
                    chunk.push_str(indent);
                    for (idx, cell) in row.iter().enumerate() {
                        if idx > 0 {
                            chunk.push('\t');
                        }
                        match cell {
                            Some(val) => {
                                let escaped = escape_tsv_cell(val);
                                chunk.push_str(&truncate_chars(&escaped, MAX_HEAD_CELL_CHARS));
                            }
                            None => chunk.push_str("NULL"),
                        }
                    }
                    chunk.push('\n');
                }
            }

            if !out.is_empty() && out.len() + chunk.len() > body_budget {
                truncated_reason = Some(format!(
                    "[truncated at {max_bytes} bytes after {tables_emitted} tables; narrow with paths, tables, columns, limit, or max_columns]"
                ));
                break 'outer;
            }
            if out.is_empty() && chunk.len() > body_budget {
                let header_lines = if single_unnamed { 1 } else { 2 };
                out.push_str(&truncate_bytes_utf8_after_headers(
                    &chunk,
                    body_budget,
                    Some(header_lines),
                ));
                tables_emitted = 1;
                truncated_reason = Some(format!(
                    "[truncated at {max_bytes} bytes after {tables_emitted} tables; narrow with paths, tables, columns, limit, or max_columns]"
                ));
                break 'outer;
            }

            out.push_str(&chunk);
            emitted_file_header = true;
            tables_emitted += 1;
        }
    }

    if truncated_reason.is_none() && truncated_by_tables {
        truncated_reason = Some(format!(
            "[truncated at {max_tables} tables; narrow with paths, tables, types, or max_tables]"
        ));
    }

    if tables_emitted == 0 {
        out.push_str("No matching data tables found.");
        if has_table_filter {
            out.push_str(TABLE_FILTER_EMPTY_HINT);
        }
    }
    if let Some(reason) = truncated_reason {
        if !out.ends_with('\n') && !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&reason);
        out.push('\n');
    }
    out.push_str(&warnings_footer);
    append_coverage_footer(&mut out, discovery, truncated_by_tables);
    out.trim_end().to_owned()
}

pub(super) struct CollectedMatch {
    pub(super) seq: usize,
    pub(super) display_path: String,
    pub(super) table: Option<String>,
    pub(super) kind: MatchKind,
}

fn match_sort_key(m: &CollectedMatch) -> (&str, u8, &str, u8, u64, usize) {
    let section = match &m.kind {
        MatchKind::Table { .. } => 0,
        _ if m.table.is_none() => 1,
        _ => 2,
    };
    let kind_rank = match &m.kind {
        MatchKind::Table { .. } => 0,
        MatchKind::Metadata { .. } => 1,
        MatchKind::Schema { .. } => 2,
        MatchKind::Value { .. } => 3,
    };
    let row = match &m.kind {
        MatchKind::Value { row, .. } => *row,
        _ => 0,
    };
    (
        m.display_path.as_str(),
        section,
        m.table.as_deref().unwrap_or(""),
        kind_rank,
        row,
        m.seq,
    )
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_search_response(
    mut matches: Vec<CollectedMatch>,
    max_total: usize,
    truncated_by_count: bool,
    max_bytes: usize,
    per_file_cap: Option<u64>,
    capped_files: &HashSet<String>,
    warnings: &[CollectedWarning],
    total_warnings: usize,
    has_table_filter: bool,
    is_pattern_search: bool,
    all_types: bool,
    discovery: &DiscoveryStats,
) -> String {
    matches.sort_by(|a, b| match_sort_key(a).cmp(&match_sort_key(b)));

    let warnings_footer = format_warnings_footer(warnings, total_warnings);
    let coverage_reserve = format_coverage_footer(discovery, true).len() + 1;
    let capped_note_reserve = match per_file_cap {
        Some(cap) if !capped_files.is_empty() => format!(
            "[{} files hit max_matches_per_file={cap}; raise max_matches_per_file or use output_mode=\"count\" for exact totals]\n",
            capped_files.len()
        )
        .len(),
        _ => 0,
    };
    let reason_reserve = format!(
        "[truncated at {max_bytes} bytes after {} matches; narrow with paths, columns, types, or max_matches_per_file]\n",
        matches.len()
    )
    .len()
        + 1;
    let body_budget = max_bytes.saturating_sub(
        warnings_footer.len() + coverage_reserve + capped_note_reserve + reason_reserve,
    );

    let mut out = String::new();
    let mut current_file: Option<&str> = None;
    let mut current_table: Option<&str> = None;
    let mut matches_emitted = 0usize;
    let mut capped_files_emitted = 0usize;
    let mut truncated_reason: Option<String> = None;

    let mut i = 0usize;
    while i < matches.len() {
        let item = &matches[i];
        let need_file_header = current_file != Some(item.display_path.as_str());
        let is_capped_header = need_file_header
            && per_file_cap.is_some()
            && capped_files.contains(item.display_path.as_str());
        let item_table = if matches!(item.kind, MatchKind::Table { .. }) {
            None
        } else {
            item.table.as_deref()
        };
        let need_table_header =
            item_table.is_some() && (need_file_header || current_table != item_table);

        let mut chunk = String::new();
        if need_file_header {
            if !out.is_empty() {
                chunk.push('\n');
            }
            if is_capped_header && let Some(cap) = per_file_cap {
                let _ = writeln!(
                    chunk,
                    "{} [capped at {cap} matches; more exist]",
                    item.display_path
                );
            } else {
                let _ = writeln!(chunk, "{}", item.display_path);
            }
        }
        if need_table_header && let Some(tbl) = item_table {
            let _ = writeln!(chunk, "  {tbl}:");
        }

        let indent = if item_table.is_some() { "    " } else { "  " };
        let (next_i, group_count) = match &item.kind {
            MatchKind::Table {
                object_type, rows, ..
            } => {
                let tbl = item.table.as_deref().unwrap_or("");
                match rows {
                    Some(n) => {
                        let row_label = if *n == 1 {
                            "1 row".to_owned()
                        } else {
                            format!("{n} rows")
                        };
                        let _ = writeln!(chunk, "  [{object_type}] {tbl} ({row_label})");
                    }
                    None => {
                        let _ = writeln!(chunk, "  [{object_type}] {tbl}");
                    }
                }
                (i + 1, 1)
            }
            MatchKind::Metadata { key, value, .. } => {
                let _ = writeln!(
                    chunk,
                    "{indent}[metadata] {}: {}",
                    single_line(key),
                    single_line(value)
                );
                (i + 1, 1)
            }
            MatchKind::Schema {
                column,
                field_path,
                data_type,
                ..
            } => {
                let col = format_column_path(column, field_path.as_deref());
                let _ = writeln!(chunk, "{indent}[schema] {col} ({data_type})");
                (i + 1, 1)
            }
            MatchKind::Value { row, .. } => {
                let target_row = *row;
                let _ = write!(chunk, "{indent}row {target_row}: ");
                let mut j = i;
                while j < matches.len() {
                    let cand = &matches[j];
                    if cand.display_path != item.display_path || cand.table != item.table {
                        break;
                    }
                    let MatchKind::Value {
                        row: r,
                        column,
                        field_path,
                        value,
                        ..
                    } = &cand.kind
                    else {
                        break;
                    };
                    if *r != target_row {
                        break;
                    }
                    if j > i {
                        chunk.push_str(" | ");
                    }
                    let col = format_column_path(column, field_path.as_deref());
                    let _ = write!(chunk, "{col}={}", single_line(value));
                    j += 1;
                }
                chunk.push('\n');
                (j, j - i)
            }
        };

        if !out.is_empty() && out.len() + chunk.len() > body_budget {
            truncated_reason = Some(format!(
                "[truncated at {max_bytes} bytes after {matches_emitted} matches; narrow with paths, columns, types, or max_matches_per_file]"
            ));
            break;
        }
        if out.is_empty() && chunk.len() > body_budget {
            out.push_str(&truncate_bytes_utf8(&chunk, body_budget, false));
            matches_emitted += group_count;
            if is_capped_header {
                capped_files_emitted += 1;
            }
            truncated_reason = Some(format!(
                "[truncated at {max_bytes} bytes after {matches_emitted} matches; narrow with paths, columns, types, or max_matches_per_file]"
            ));
            break;
        }

        out.push_str(&chunk);
        current_file = Some(item.display_path.as_str());
        current_table = item_table;
        matches_emitted += group_count;
        if is_capped_header {
            capped_files_emitted += 1;
        }
        i = next_i;
    }

    if truncated_reason.is_none() && truncated_by_count {
        truncated_reason = Some(format!(
            "[truncated at {max_total} matches; narrow with paths, columns, types, or max_matches_per_file]"
        ));
    }

    if matches_emitted == 0 {
        out.push_str("No matches found.");
        if has_table_filter {
            out.push_str(TABLE_FILTER_EMPTY_HINT);
        } else if is_pattern_search && !all_types && discovery.files_without_text_columns > 0 {
            out.push_str(NON_TEXT_EMPTY_HINT);
        }
    }
    if capped_files_emitted > 0
        && let Some(cap) = per_file_cap
    {
        if !out.ends_with('\n') && !out.is_empty() {
            out.push('\n');
        }
        let file_word = if capped_files_emitted == 1 {
            "file"
        } else {
            "files"
        };
        let _ = writeln!(
            out,
            "[{capped_files_emitted} {file_word} hit max_matches_per_file={cap}; raise max_matches_per_file or use output_mode=\"count\" for exact totals]"
        );
    }
    if let Some(reason) = truncated_reason {
        if !out.ends_with('\n') && !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&reason);
        out.push('\n');
    }
    out.push_str(&warnings_footer);
    append_coverage_footer(&mut out, discovery, truncated_by_count);
    out.trim_end().to_owned()
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_files_response(
    mut files: Vec<String>,
    max_total: usize,
    truncated_by_count: bool,
    max_bytes: usize,
    warnings: &[CollectedWarning],
    total_warnings: usize,
    has_table_filter: bool,
    is_pattern_search: bool,
    all_types: bool,
    discovery: &DiscoveryStats,
) -> String {
    files.sort();
    files.dedup();

    let warnings_footer = format_warnings_footer(warnings, total_warnings);
    let coverage_reserve = format_coverage_footer(discovery, true).len() + 1;
    let reason_reserve = format!(
        "[truncated at {max_bytes} bytes after {} files; narrow with paths, columns, or types]\n",
        files.len()
    )
    .len()
        + 1;
    let body_budget =
        max_bytes.saturating_sub(warnings_footer.len() + coverage_reserve + reason_reserve);

    let mut out = String::new();
    let mut emitted = 0usize;
    let mut truncated_reason: Option<String> = None;

    for path in files {
        let mut line = path;
        line.push('\n');
        if !out.is_empty() && out.len() + line.len() > body_budget {
            truncated_reason = Some(format!(
                "[truncated at {max_bytes} bytes after {emitted} files; narrow with paths, columns, or types]"
            ));
            break;
        }
        if out.is_empty() && line.len() > body_budget {
            out.push_str(&truncate_bytes_utf8(&line, body_budget, false));
            emitted = 1;
            truncated_reason = Some(format!(
                "[truncated at {max_bytes} bytes after {emitted} files; narrow with paths, columns, or types]"
            ));
            break;
        }
        out.push_str(&line);
        emitted += 1;
    }

    if truncated_reason.is_none() && truncated_by_count {
        truncated_reason = Some(format!(
            "[truncated at {max_total} files; narrow with paths, columns, or types]"
        ));
    }

    if emitted == 0 {
        out.push_str("No matches found.");
        if has_table_filter {
            out.push_str(TABLE_FILTER_EMPTY_HINT);
        } else if is_pattern_search && !all_types && discovery.files_without_text_columns > 0 {
            out.push_str(NON_TEXT_EMPTY_HINT);
        }
    }
    if let Some(reason) = truncated_reason {
        if !out.ends_with('\n') && !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&reason);
        out.push('\n');
    }
    out.push_str(&warnings_footer);
    append_coverage_footer(&mut out, discovery, truncated_by_count);
    out.trim_end().to_owned()
}

#[allow(clippy::too_many_arguments)]
pub(super) fn render_count_response(
    mut counts: Vec<(String, u64, bool)>,
    max_total: usize,
    truncated_by_count: bool,
    max_bytes: usize,
    per_file_cap: Option<u64>,
    warnings: &[CollectedWarning],
    total_warnings: usize,
    has_table_filter: bool,
    is_pattern_search: bool,
    all_types: bool,
    discovery: &DiscoveryStats,
) -> String {
    counts.sort_by(|a, b| a.0.cmp(&b.0));

    let warnings_footer = format_warnings_footer(warnings, total_warnings);
    let coverage_reserve = format_coverage_footer(discovery, true).len() + 1;
    let capped_note_reserve = match per_file_cap {
        Some(cap) if counts.iter().any(|c| c.2) => format!(
            "[counts marked '>=' hit max_matches_per_file={cap}; omit max_matches_per_file for exact counts]\n"
        )
        .len(),
        _ => 0,
    };
    let reason_reserve = format!(
        "[truncated at {max_bytes} bytes after {} files; narrow with paths, columns, or types]\n",
        counts.len()
    )
    .len()
        + 1;
    let body_budget = max_bytes.saturating_sub(
        warnings_footer.len() + coverage_reserve + capped_note_reserve + reason_reserve,
    );

    let mut out = String::new();
    let mut emitted = 0usize;
    let mut any_capped = false;
    let mut truncated_reason: Option<String> = None;

    for (path, count, capped) in counts {
        let line = if capped {
            format!("{path}: >={count}\n")
        } else {
            format!("{path}: {count}\n")
        };
        if !out.is_empty() && out.len() + line.len() > body_budget {
            truncated_reason = Some(format!(
                "[truncated at {max_bytes} bytes after {emitted} files; narrow with paths, columns, or types]"
            ));
            break;
        }
        if out.is_empty() && line.len() > body_budget {
            out.push_str(&truncate_bytes_utf8(&line, body_budget, false));
            emitted = 1;
            if capped {
                any_capped = true;
            }
            truncated_reason = Some(format!(
                "[truncated at {max_bytes} bytes after {emitted} files; narrow with paths, columns, or types]"
            ));
            break;
        }
        out.push_str(&line);
        emitted += 1;
        if capped {
            any_capped = true;
        }
    }

    if truncated_reason.is_none() && truncated_by_count {
        truncated_reason = Some(format!(
            "[truncated at {max_total} files; narrow with paths, columns, or types]"
        ));
    }

    if emitted == 0 {
        out.push_str("No matches found.");
        if has_table_filter {
            out.push_str(TABLE_FILTER_EMPTY_HINT);
        } else if is_pattern_search && !all_types && discovery.files_without_text_columns > 0 {
            out.push_str(NON_TEXT_EMPTY_HINT);
        }
    }
    if any_capped && let Some(cap) = per_file_cap {
        if !out.ends_with('\n') && !out.is_empty() {
            out.push('\n');
        }
        let _ = writeln!(
            out,
            "[counts marked '>=' hit max_matches_per_file={cap}; omit max_matches_per_file for exact counts]"
        );
    }
    if let Some(reason) = truncated_reason {
        if !out.ends_with('\n') && !out.is_empty() {
            out.push('\n');
        }
        out.push_str(&reason);
        out.push('\n');
    }
    out.push_str(&warnings_footer);
    append_coverage_footer(&mut out, discovery, truncated_by_count);
    out.trim_end().to_owned()
}

#[cfg(test)]
mod tests {
    use super::{
        CollectedMatch, CollectedWarning, format_coverage_footer, format_mcp_warning,
        format_warnings_footer, render_catalog_response, render_head_response,
        render_search_response,
    };
    use crate::catalog::{CatalogColumn, CatalogEntry, CatalogTable};
    use crate::head::{HeadEntry, HeadTable};
    use crate::model::{DiscoveryStats, Format, MatchKind, WarningCode};
    use std::path::PathBuf;

    #[test]
    fn render_search_sorts_groups_and_merges_rows() {
        let matches = vec![
            CollectedMatch {
                seq: 0,
                display_path: "z.csv".to_owned(),
                table: None,
                kind: MatchKind::Value {
                    row: 2,
                    column: "b".to_owned(),
                    field_path: None,
                    value: "line1\nline2".to_owned(),
                    spans: vec![],
                },
            },
            CollectedMatch {
                seq: 1,
                display_path: "a.sqlite".to_owned(),
                table: Some("orders".to_owned()),
                kind: MatchKind::Value {
                    row: 0,
                    column: "user_id".to_owned(),
                    field_path: None,
                    value: "101".to_owned(),
                    spans: vec![],
                },
            },
            CollectedMatch {
                seq: 2,
                display_path: "a.sqlite".to_owned(),
                table: Some("orders".to_owned()),
                kind: MatchKind::Value {
                    row: 0,
                    column: "status".to_owned(),
                    field_path: None,
                    value: "failed".to_owned(),
                    spans: vec![],
                },
            },
            CollectedMatch {
                seq: 3,
                display_path: "a.sqlite".to_owned(),
                table: Some("orders".to_owned()),
                kind: MatchKind::Schema {
                    column: "status".to_owned(),
                    field_path: None,
                    data_type: "TEXT".to_owned(),
                    spans: vec![],
                },
            },
            CollectedMatch {
                seq: 4,
                display_path: "a.sqlite".to_owned(),
                table: None,
                kind: MatchKind::Metadata {
                    key: "author".to_owned(),
                    value: "ops".to_owned(),
                    key_spans: vec![],
                    spans: vec![],
                },
            },
            CollectedMatch {
                seq: 5,
                display_path: "a.sqlite".to_owned(),
                table: Some("orders".to_owned()),
                kind: MatchKind::Table {
                    object_type: "table".to_owned(),
                    rows: Some(1),
                    spans: vec![],
                },
            },
            CollectedMatch {
                seq: 6,
                display_path: "a.sqlite".to_owned(),
                table: Some("items".to_owned()),
                kind: MatchKind::Table {
                    object_type: "table".to_owned(),
                    rows: None,
                    spans: vec![],
                },
            },
        ];

        let empty_caps = std::collections::HashSet::new();
        let empty_disc = DiscoveryStats::default();
        let rendered = render_search_response(
            matches,
            200,
            false,
            64 * 1024,
            None,
            &empty_caps,
            &[],
            0,
            false,
            true,
            false,
            &empty_disc,
        );
        let expected = "\
a.sqlite
  [table] items
  [table] orders (1 row)
  [metadata] author: ops
  orders:
    [schema] status (TEXT)
    row 0: user_id=101 | status=failed

z.csv
  row 2: b=line1\\nline2
[scanned 0 files]";
        assert_eq!(rendered, expected);
    }

    #[test]
    fn render_search_byte_truncation_avoids_orphan_headers() {
        let matches = vec![
            CollectedMatch {
                seq: 0,
                display_path: "a.csv".to_owned(),
                table: None,
                kind: MatchKind::Value {
                    row: 0,
                    column: "k".to_owned(),
                    field_path: None,
                    value: "v1".to_owned(),
                    spans: vec![],
                },
            },
            CollectedMatch {
                seq: 1,
                display_path: "b.sqlite".to_owned(),
                table: Some("orders".to_owned()),
                kind: MatchKind::Value {
                    row: 0,
                    column: "status".to_owned(),
                    field_path: None,
                    value: "failed".to_owned(),
                    spans: vec![],
                },
            },
        ];

        let empty_caps = std::collections::HashSet::new();
        let empty_disc = DiscoveryStats::default();
        // Fits "a.csv\n  row 0: k=v1\n" (20 bytes) plus banner/coverage reserve, but not b.sqlite's header+row.
        let rendered = render_search_response(
            matches,
            200,
            false,
            160,
            None,
            &empty_caps,
            &[],
            0,
            false,
            true,
            false,
            &empty_disc,
        );
        assert!(rendered.len() <= 160);
        assert!(rendered.starts_with("a.csv\n  row 0: k=v1\n"));
        assert!(!rendered.contains("b.sqlite"));
        assert!(!rendered.contains("orders:"));
        assert!(rendered.contains("[truncated at 160 bytes after 1 matches;"));

        // Even first entry larger than body budget still truncates cleanly without panicking.
        let single = vec![CollectedMatch {
            seq: 0,
            display_path: "long_file_name.parquet".to_owned(),
            table: Some("very_long_table".to_owned()),
            kind: MatchKind::Value {
                row: 0,
                column: "payload".to_owned(),
                field_path: None,
                value: "abcdefghij".to_owned(),
                spans: vec![],
            },
        }];
        let trunc_first = render_search_response(
            single,
            200,
            false,
            148,
            None,
            &empty_caps,
            &[],
            0,
            false,
            true,
            false,
            &empty_disc,
        );
        assert!(trunc_first.len() <= 148);
        let body = trunc_first.split("\n[truncated").next().unwrap();
        assert!(body.len() <= 24);
        assert!(trunc_first.contains("[truncated at 148 bytes after 1 matches;"));
    }

    #[test]
    fn render_catalog_sorts_and_truncates_cleanly() {
        let entries = vec![
            CatalogEntry {
                path: PathBuf::from("z.csv"),
                archive_path: vec![],
                format: Format::Csv,
                size_bytes: Some(12),
                tables: vec![CatalogTable {
                    name: None,
                    object_type: None,
                    rows: Some(2),
                    columns: vec![CatalogColumn {
                        column: "id".to_owned(),
                        field_path: None,
                        data_type: "Utf8".to_owned(),
                    }],
                    columns_truncated: None,
                }],
            },
            CatalogEntry {
                path: PathBuf::from("a.sqlite"),
                archive_path: vec![],
                format: Format::Sqlite,
                size_bytes: Some(1024),
                tables: vec![
                    CatalogTable {
                        name: Some("users".to_owned()),
                        object_type: Some("table".to_owned()),
                        rows: Some(10),
                        columns: vec![CatalogColumn {
                            column: "id".to_owned(),
                            field_path: None,
                            data_type: "INTEGER".to_owned(),
                        }],
                        columns_truncated: None,
                    },
                    CatalogTable {
                        name: Some("orders".to_owned()),
                        object_type: Some("table".to_owned()),
                        rows: Some(5),
                        columns: vec![CatalogColumn {
                            column: "order_id".to_owned(),
                            field_path: None,
                            data_type: "INTEGER".to_owned(),
                        }],
                        columns_truncated: None,
                    },
                ],
            },
        ];

        let empty_disc = DiscoveryStats::default();
        let full = render_catalog_response(
            entries.clone(),
            200,
            false,
            false,
            64 * 1024,
            &[],
            0,
            false,
            &empty_disc,
        );
        let a_pos = full.find("a.sqlite [sqlite,").unwrap();
        let z_pos = full.find("z.csv [csv,").unwrap();
        assert!(a_pos < z_pos);
        // Intra-file table order preserved (users before orders).
        let users_pos = full
            .find("  [table] users (10 rows): id (INTEGER)")
            .unwrap();
        let orders_pos = full
            .find("  [table] orders (5 rows): order_id (INTEGER)")
            .unwrap();
        assert!(users_pos < orders_pos);

        // First entry alone exceeds body budget -> UTF-8 char-boundary truncation without orphan header.
        let trunc =
            render_catalog_response(entries, 200, false, false, 180, &[], 0, false, &empty_disc);
        assert!(trunc.len() <= 180);
        assert!(trunc.starts_with("a.sqlite [sqlite,"));
        assert!(!trunc.contains("z.csv"));
        assert!(trunc.contains("[truncated at 180 bytes after 1 files;"));
    }

    #[test]
    fn warnings_footer_sorts_before_capping() {
        let warnings: Vec<CollectedWarning> = (0..12)
            .rev()
            .map(|i| CollectedWarning {
                display_path: format!("file_{i:02}.parquet"),
                code: Some(WarningCode::Corrupt),
                message: "bad".to_owned(),
            })
            .collect();
        let footer = format_warnings_footer(&warnings, 15);
        assert!(footer.contains("- file_00.parquet: bad"));
        assert!(footer.contains("- file_09.parquet: bad"));
        assert!(!footer.contains("file_10.parquet"));
        assert!(footer.contains("(+5 more warning(s))"));
    }

    #[test]
    fn mcp_warning_translation_and_coverage_footer() {
        let w_zip = CollectedWarning {
            display_path: "a.tar.gz".to_owned(),
            code: Some(WarningCode::CompressedArchiveSkipped),
            message: "compressed archive skipped; pass -z to search compressed archives".to_owned(),
        };
        assert!(format_mcp_warning(&w_zip).contains("search_zip: true"));

        let w_depth = CollectedWarning {
            display_path: "deep.parquet".to_owned(),
            code: Some(WarningCode::DepthTruncated),
            message: "skipped fields nested deeper than default max field depth (64); use --max-field-depth to adjust".to_owned(),
        };
        assert!(format_mcp_warning(&w_depth).contains("use max_field_depth to adjust"));

        let w_unsup = CollectedWarning {
            display_path: "old.xls".to_owned(),
            code: Some(WarningCode::UnsupportedFormat),
            message: "unsupported file format (run --type-list to see supported formats)"
                .to_owned(),
        };
        assert_eq!(
            format_mcp_warning(&w_unsup),
            "old.xls: unsupported file format"
        );

        let mut disc = DiscoveryStats::default();
        disc.record_scanned(Format::Parquet);
        disc.record_scanned(Format::Parquet);
        disc.record_scanned(Format::Csv);
        disc.skipped_opt_in_json = 3;
        disc.skipped_compressed_archives = 2;
        disc.skipped_by_filter = 1;
        disc.record_unsupported(".xls");
        disc.record_unsupported(".xls");
        disc.record_unsupported(".orc");
        assert_eq!(
            format_coverage_footer(&disc, false),
            "[scanned 3 files (2 parquet, 1 csv); skipped: 3 json (types:[\"json\"]), 2 compressed archives (search_zip:true), 1 filtered, 3 unsupported (.xls: 2, .orc: 1)]"
        );
        assert_eq!(
            format_coverage_footer(&disc, true),
            "[scanned 3+ files (stopped early; 2 parquet, 1 csv); skipped: 3 json (types:[\"json\"]), 2 compressed archives (search_zip:true), 1 filtered, 3 unsupported (.xls: 2, .orc: 1)]"
        );
    }

    #[test]
    fn render_head_sorts_groups_formats_tsv_and_truncates() {
        let entries = vec![
            HeadEntry {
                path: PathBuf::from("z.csv"),
                archive_path: vec![],
                format: Format::Csv,
                tables: vec![HeadTable {
                    name: None,
                    object_type: None,
                    total_rows: None,
                    columns: vec!["id".to_owned(), "note".to_owned()],
                    columns_truncated: Some(2),
                    rows: vec![
                        vec![Some("1".to_owned()), Some("a\tb".to_owned())],
                        vec![Some("2".to_owned()), None],
                    ],
                    has_more_rows: true,
                }],
            },
            HeadEntry {
                path: PathBuf::from("a.sqlite"),
                archive_path: vec![],
                format: Format::Sqlite,
                tables: vec![HeadTable {
                    name: Some("orders".to_owned()),
                    object_type: Some("table".to_owned()),
                    total_rows: Some(2),
                    columns: vec!["id".to_owned(), "status".to_owned()],
                    columns_truncated: None,
                    rows: vec![vec![Some("10".to_owned()), Some("ok".to_owned())]],
                    has_more_rows: true,
                }],
            },
        ];

        let empty_disc = DiscoveryStats::default();
        let rendered = render_head_response(
            entries.clone(),
            10,
            false,
            64 * 1024,
            &[],
            0,
            false,
            &empty_disc,
        );
        let expected = "\
a.sqlite
  orders (showing 1 of 2 rows):
    id\tstatus
    10\tok

z.csv (first 2+ rows; +2 more cols)
  id\tnote
  1\ta\\tb
  2\tNULL
[scanned 0 files]";
        assert_eq!(rendered, expected);

        let trunc = render_head_response(entries, 10, false, 195, &[], 0, false, &empty_disc);
        assert!(trunc.len() <= 195);
        assert!(trunc.starts_with("a.sqlite\n  orders"));
        assert!(!trunc.contains("z.csv"));
        assert!(trunc.contains("[truncated at 195 bytes after 1 tables;"));
    }

    #[test]
    fn empty_responses_include_table_filter_hint_only_when_filtered() {
        let empty_disc = DiscoveryStats::default();
        let cat_plain = render_catalog_response(
            vec![],
            200,
            false,
            false,
            64 * 1024,
            &[],
            0,
            false,
            &empty_disc,
        );
        assert_eq!(
            cat_plain,
            "No matching data files found.\n[scanned 0 files]"
        );
        let cat_hint = render_catalog_response(
            vec![],
            200,
            false,
            false,
            64 * 1024,
            &[],
            0,
            true,
            &empty_disc,
        );
        assert!(cat_hint.starts_with("No matching data files found."));
        assert!(cat_hint.contains("multi-table containers"));

        let head_plain =
            render_head_response(vec![], 10, false, 64 * 1024, &[], 0, false, &empty_disc);
        assert_eq!(
            head_plain,
            "No matching data tables found.\n[scanned 0 files]"
        );
        let head_hint =
            render_head_response(vec![], 10, false, 64 * 1024, &[], 0, true, &empty_disc);
        assert!(head_hint.starts_with("No matching data tables found."));
        assert!(head_hint.contains("multi-table containers"));

        let empty_caps = std::collections::HashSet::new();
        let search_plain = render_search_response(
            vec![],
            200,
            false,
            64 * 1024,
            None,
            &empty_caps,
            &[],
            0,
            false,
            true,
            false,
            &empty_disc,
        );
        assert_eq!(search_plain, "No matches found.\n[scanned 0 files]");
        let search_hint = render_search_response(
            vec![],
            200,
            false,
            64 * 1024,
            None,
            &empty_caps,
            &[],
            0,
            true,
            true,
            false,
            &empty_disc,
        );
        assert!(search_hint.starts_with("No matches found."));
        assert!(search_hint.contains("multi-table containers"));

        let mut no_text_disc = DiscoveryStats::default();
        no_text_disc.record_scanned(Format::Parquet);
        no_text_disc.files_without_text_columns = 1;
        let non_text_hint = render_search_response(
            vec![],
            200,
            false,
            64 * 1024,
            None,
            &empty_caps,
            &[],
            0,
            false,
            true,
            false,
            &no_text_disc,
        );
        assert!(non_text_hint.contains("all_types: true"));
    }

    #[test]
    fn render_files_and_count_sort_truncate_and_warn() {
        use super::{render_count_response, render_files_response};

        let empty_disc = DiscoveryStats::default();
        let warn = [CollectedWarning {
            display_path: "bad.parquet".to_owned(),
            code: Some(WarningCode::Corrupt),
            message: "corrupt".to_owned(),
        }];

        let files = vec![
            "z.csv".to_owned(),
            "a.zip!/inner.parquet".to_owned(),
            "z.csv".to_owned(),
        ];
        let rendered_files = render_files_response(
            files.clone(),
            10,
            false,
            64 * 1024,
            &warn,
            1,
            false,
            true,
            false,
            &empty_disc,
        );
        assert_eq!(
            rendered_files,
            "a.zip!/inner.parquet\nz.csv\n\nWarnings:\n- bad.parquet: corrupt\n[scanned 0 files]"
        );

        let files_trunc = render_files_response(
            files,
            10,
            false,
            136,
            &[],
            0,
            false,
            true,
            false,
            &empty_disc,
        );
        assert!(files_trunc.len() <= 136);
        assert!(files_trunc.starts_with("a.zip!/inner.parquet\n"));
        assert!(!files_trunc.contains("z.csv"));
        assert!(files_trunc.contains("[truncated at 136 bytes after 1 files;"));

        let files_empty_hint = render_files_response(
            vec![],
            10,
            false,
            64 * 1024,
            &[],
            0,
            true,
            true,
            false,
            &empty_disc,
        );
        assert!(files_empty_hint.starts_with("No matches found."));
        assert!(files_empty_hint.contains("multi-table containers"));

        let counts = vec![
            ("z.csv".to_owned(), 3, false),
            ("a.zip!/inner.parquet".to_owned(), 42, false),
        ];
        let rendered_counts = render_count_response(
            counts.clone(),
            10,
            false,
            64 * 1024,
            None,
            &warn,
            1,
            false,
            true,
            false,
            &empty_disc,
        );
        assert_eq!(
            rendered_counts,
            "a.zip!/inner.parquet: 42\nz.csv: 3\n\nWarnings:\n- bad.parquet: corrupt\n[scanned 0 files]"
        );

        let counts_trunc = render_count_response(
            counts,
            10,
            false,
            140,
            None,
            &[],
            0,
            false,
            true,
            false,
            &empty_disc,
        );
        assert!(counts_trunc.len() <= 140);
        assert!(counts_trunc.starts_with("a.zip!/inner.parquet: 42\n"));
        assert!(!counts_trunc.contains("z.csv"));
        assert!(counts_trunc.contains("[truncated at 140 bytes after 1 files;"));

        let counts_empty_hint = render_count_response(
            vec![],
            10,
            false,
            64 * 1024,
            None,
            &[],
            0,
            true,
            true,
            false,
            &empty_disc,
        );
        assert!(counts_empty_hint.starts_with("No matches found."));
        assert!(counts_empty_hint.contains("multi-table containers"));
    }

    #[test]
    fn render_capped_counts_and_matches_mark_lower_bounds() {
        use super::render_count_response;

        let empty_disc = DiscoveryStats::default();
        let capped_counts = vec![
            ("exact.csv".to_owned(), 10, false),
            ("big.parquet".to_owned(), 10, true),
        ];
        let rendered = render_count_response(
            capped_counts,
            200,
            false,
            64 * 1024,
            Some(10),
            &[],
            0,
            false,
            true,
            false,
            &empty_disc,
        );
        assert_eq!(
            rendered,
            "big.parquet: >=10\nexact.csv: 10\n[counts marked '>=' hit max_matches_per_file=10; omit max_matches_per_file for exact counts]\n[scanned 0 files]"
        );

        let dropped_capped = vec![
            ("a.csv".to_owned(), 5, false),
            ("z_big.csv".to_owned(), 10, true),
        ];
        let rendered_dropped = render_count_response(
            dropped_capped,
            200,
            false,
            210,
            Some(10),
            &[],
            0,
            false,
            true,
            false,
            &empty_disc,
        );
        assert!(rendered_dropped.len() <= 210);
        assert!(!rendered_dropped.contains(">="));
        assert!(!rendered_dropped.contains("counts marked"));

        let mut capped_files = std::collections::HashSet::new();
        capped_files.insert("big.csv".to_owned());
        let matches = vec![
            CollectedMatch {
                seq: 0,
                display_path: "big.csv".to_owned(),
                table: None,
                kind: MatchKind::Value {
                    row: 0,
                    column: "status".to_owned(),
                    field_path: None,
                    value: "failed".to_owned(),
                    spans: vec![],
                },
            },
            CollectedMatch {
                seq: 1,
                display_path: "small.csv".to_owned(),
                table: None,
                kind: MatchKind::Value {
                    row: 0,
                    column: "status".to_owned(),
                    field_path: None,
                    value: "failed".to_owned(),
                    spans: vec![],
                },
            },
        ];
        let rendered_matches = render_search_response(
            matches,
            200,
            false,
            64 * 1024,
            Some(25),
            &capped_files,
            &[],
            0,
            false,
            true,
            false,
            &empty_disc,
        );
        assert_eq!(
            rendered_matches,
            "big.csv [capped at 25 matches; more exist]\n  row 0: status=failed\n\nsmall.csv\n  row 0: status=failed\n[1 file hit max_matches_per_file=25; raise max_matches_per_file or use output_mode=\"count\" for exact totals]\n[scanned 0 files]"
        );
    }

    #[test]
    fn truncate_bytes_utf8_handles_mid_char_boundary_with_prefer_newline() {
        use super::truncate_bytes_utf8;

        // "line1\nabc…xyz" -> '…' is 3 bytes starting at byte 9 (bytes 9..12).
        let input = "line1\nabc…xyz";
        assert!(!input.is_char_boundary(10));
        assert!(!input.is_char_boundary(11));
        assert_eq!(truncate_bytes_utf8(input, 10, true), "line1\n");
        assert_eq!(truncate_bytes_utf8(input, 11, true), "line1\n");

        // No newline before boundary: falls back cleanly without panicking.
        let no_nl = "abc…xyz";
        let truncated = truncate_bytes_utf8(no_nl, 4, true);
        assert!(truncated.ends_with("…\n"));
        assert!(truncated.len() <= 4 || truncated == "…\n");
    }
}
