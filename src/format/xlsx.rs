//! Multi-sheet Excel `.xlsx` workbook search adapter (pure Rust via `calamine` + `msoffice-crypto`).

use std::collections::HashSet;
use std::fs::File;
use std::io::{BufReader, Cursor, Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use calamine::{Data, Reader, Xlsx, open_workbook_from_rs};
use msoffice_crypto::{
    Error as OfficeCryptoError, IntegrityPolicy, decrypt_ooxml_to, is_cfb_office_from,
};

use crate::credentials::CredentialTarget;
use crate::error::DripError;
use crate::format::FileSearchOptions;
use crate::matcher::{ColumnFilter, FieldPredicate, Matcher, SearchQuery};
use crate::model::{FileStats, MatchKind, MatchSpan, SearchEvent};

fn cell_header_name(cell: &Data, idx: usize) -> String {
    match cell {
        Data::String(s) => {
            let trimmed = s.trim();
            if trimmed.is_empty() {
                format!("column_{idx}")
            } else {
                trimmed.to_owned()
            }
        }
        Data::Int(v) => v.to_string(),
        Data::Float(f) => f.to_string(),
        Data::Bool(b) => b.to_string(),
        Data::DateTimeIso(s) | Data::DurationIso(s) => s.clone(),
        _ => format!("column_{idx}"),
    }
}

fn format_excel_float(f: f64) -> String {
    if f.fract() == 0.0 && f.abs() < 9_007_199_254_740_992.0 {
        (f as i64).to_string()
    } else {
        f.to_string()
    }
}

fn matches_xlsx_cell(pred: &FieldPredicate, cell: &Data) -> Option<String> {
    match cell {
        Data::String(s) => pred.matches_text_cell(s).then(|| s.clone()),
        Data::DateTimeIso(s) | Data::DurationIso(s) => pred.matches_text_cell(s).then(|| s.clone()),
        Data::Int(v) => {
            let matched = pred.matches_i64(*v)
                || pred
                    .value_bool()
                    .is_some_and(|b| (*v == 1 && b) || (*v == 0 && !b));
            matched.then(|| v.to_string())
        }
        Data::Float(f) => {
            if !f.is_finite() {
                return None;
            }
            let int_match = f.fract() == 0.0
                && f.abs() < 9_007_199_254_740_992.0
                && ({
                    let iv = *f as i64;
                    pred.value_i64() == Some(iv) || (iv >= 0 && pred.value_u64() == Some(iv as u64))
                });
            let float_match = pred.value_f64().is_some_and(|t| t == *f);
            (int_match || float_match).then(|| format_excel_float(*f))
        }
        Data::Bool(b) => (pred.value_bool() == Some(*b)).then(|| b.to_string()),
        _ => None,
    }
}

/// Search all sheets in an Excel `.xlsx` workbook, emitting `table: Some(sheet_name)`.
pub(crate) fn search_xlsx_cancellable(
    path: &Path,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let file = File::open(path)?;
    search_xlsx_reader(path, &[], file, query, opts, cancel, sink)
}

enum OpenedXlsx<R: Read + Seek> {
    Plain(Xlsx<BufReader<R>>),
    Decrypted(Xlsx<Cursor<Vec<u8>>>),
}

fn open_xlsx_workbook<R: Read + Seek>(
    mut reader: R,
    candidates: impl FnOnce() -> Vec<String>,
    cancel: &AtomicBool,
) -> Result<Option<OpenedXlsx<R>>, DripError> {
    if !is_cfb_office_from(&mut reader) {
        reader.seek(SeekFrom::Start(0))?;
        let workbook = open_workbook_from_rs::<Xlsx<_>, _>(BufReader::new(reader))
            .map_err(|e| DripError::Xlsx(e.to_string()))?;
        return Ok(Some(OpenedXlsx::Plain(workbook)));
    }

    let list = candidates();
    if list.is_empty() {
        return Err(DripError::Encrypted(
            "encrypted Excel workbook requires a password (use --password, --password-file, or --try-default-passwords)".to_owned(),
        ));
    }

    let mut decrypted = Vec::new();
    for pw in &list {
        if cancel.load(Ordering::Relaxed) {
            return Ok(None);
        }
        reader.seek(SeekFrom::Start(0))?;
        decrypted.clear();
        match decrypt_ooxml_to(&mut reader, &mut decrypted, pw, IntegrityPolicy::default()) {
            Ok(_) => {
                let workbook = open_workbook_from_rs::<Xlsx<_>, _>(Cursor::new(std::mem::take(
                    &mut decrypted,
                )))
                .map_err(|e| DripError::Xlsx(e.to_string()))?;
                return Ok(Some(OpenedXlsx::Decrypted(workbook)));
            }
            Err(OfficeCryptoError::WrongPassword) => continue,
            Err(OfficeCryptoError::UnsupportedEncryptionVersion(maj, min)) => {
                return Err(DripError::Encrypted(format!(
                    "encrypted Excel workbook uses unsupported Office encryption version {maj}.{min}"
                )));
            }
            Err(OfficeCryptoError::UnsupportedAlgorithm { .. }) => {
                return Err(DripError::Encrypted(
                    "encrypted Excel workbook uses an unsupported encryption algorithm".to_owned(),
                ));
            }
            Err(err) => {
                return Err(DripError::Xlsx(format!(
                    "failed to decrypt Excel workbook: {err}"
                )));
            }
        }
    }

    if cancel.load(Ordering::Relaxed) {
        return Ok(None);
    }

    Err(DripError::Encrypted(
        "encrypted Excel workbook could not be decrypted with the supplied password(s)".to_owned(),
    ))
}

/// Search an Excel `.xlsx` workbook from any `Read + Seek` source (file, `FileSlice`, or buffer),
/// transparently decrypting CFB-wrapped password-protected OOXML workbooks when needed.
pub(crate) fn search_xlsx_reader<R: Read + Seek>(
    path: &Path,
    archive_path: &[String],
    reader: R,
    query: &SearchQuery,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let col_filter = opts.effective_column_filter()?;
    let Some(mut opened) = open_xlsx_workbook(
        reader,
        || opts.password_candidates(CredentialTarget::archive_member(path, archive_path)),
        cancel,
    )?
    else {
        return Ok(FileStats::default());
    };
    match &mut opened {
        OpenedXlsx::Plain(wb) => search_xlsx_workbook(
            path,
            archive_path,
            wb,
            query,
            &col_filter,
            opts,
            cancel,
            sink,
        ),
        OpenedXlsx::Decrypted(wb) => search_xlsx_workbook(
            path,
            archive_path,
            wb,
            query,
            &col_filter,
            opts,
            cancel,
            sink,
        ),
    }
}

fn format_xlsx_head_cell(cell: &Data) -> Option<String> {
    match cell {
        Data::Empty => None,
        Data::String(s) | Data::DateTimeIso(s) | Data::DurationIso(s) => Some(s.clone()),
        Data::Int(v) => Some(v.to_string()),
        Data::Float(f) => Some(format_excel_float(*f)),
        Data::Bool(b) => Some(b.to_string()),
        Data::DateTime(dt) => Some(dt.to_string()),
        Data::Error(e) => Some(format!("{e:?}")),
    }
}

/// Preview the first rows of worksheets in an Excel `.xlsx` workbook.
pub(crate) fn head_xlsx_cancellable(
    path: &Path,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    let file = File::open(path)?;
    head_xlsx_reader(path, &[], file, opts, cancel)
}

/// Preview the first rows of an Excel `.xlsx` workbook from any `Read + Seek` source.
pub(crate) fn head_xlsx_reader<R: Read + Seek>(
    path: &Path,
    archive_path: &[String],
    reader: R,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    let Some(mut opened) = open_xlsx_workbook(
        reader,
        || opts.password_candidates(CredentialTarget::archive_member(path, archive_path)),
        cancel,
    )?
    else {
        return Ok(Vec::new());
    };

    match &mut opened {
        OpenedXlsx::Plain(wb) => head_xlsx_workbook(wb, opts, cancel),
        OpenedXlsx::Decrypted(wb) => head_xlsx_workbook(wb, opts, cancel),
    }
}

fn head_xlsx_workbook<RS: Read + Seek>(
    wb: &mut Xlsx<RS>,
    opts: &crate::head::HeadFileOptions,
    cancel: &AtomicBool,
) -> Result<Vec<crate::head::HeadTable>, DripError> {
    let mut out = Vec::new();
    for sheet_name in wb.sheet_names() {
        if cancel.load(Ordering::Relaxed) {
            break;
        }
        if !opts.table_filter.matches_named(&sheet_name) {
            continue;
        }
        let range = wb
            .worksheet_range(&sheet_name)
            .map_err(|e| DripError::Xlsx(e.to_string()))?;
        let total_rows = Some(range.height().saturating_sub(1) as u64);
        let mut rows_iter = range.rows();
        let Some(header_row) = rows_iter.next() else {
            continue;
        };
        let headers: Vec<String> = header_row
            .iter()
            .enumerate()
            .map(|(idx, cell)| cell_header_name(cell, idx))
            .collect();
        let header_refs: Vec<&str> = headers.iter().map(String::as_str).collect();
        let (selected, columns_truncated) = crate::head::select_head_columns(
            &header_refs,
            None,
            &opts.col_filter,
            opts.max_columns,
        );
        if selected.is_empty() && columns_truncated.is_none() {
            continue;
        }

        let columns: Vec<String> = selected.iter().map(|&i| headers[i].clone()).collect();
        let mut rows = Vec::with_capacity(opts.rows.min(64));
        let mut has_more_rows = false;

        for row in rows_iter {
            if cancel.load(Ordering::Relaxed) {
                break;
            }
            if rows.len() >= opts.rows {
                has_more_rows = true;
                break;
            }
            let cells = selected
                .iter()
                .map(|&col_idx| row.get(col_idx).and_then(format_xlsx_head_cell))
                .collect();
            rows.push(cells);
        }

        out.push(crate::head::HeadTable {
            name: Some(sheet_name),
            object_type: Some("sheet".to_owned()),
            total_rows,
            columns,
            columns_truncated,
            rows,
            has_more_rows,
        });
    }
    Ok(out)
}

#[allow(clippy::too_many_arguments)]
fn search_xlsx_workbook<RS: Read + Seek>(
    path: &Path,
    archive_path: &[String],
    workbook: &mut Xlsx<RS>,
    query: &SearchQuery,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) -> Result<FileStats, DripError> {
    let table_filter = opts.effective_table_filter()?;
    let sheet_names: Vec<String> = workbook
        .sheet_names()
        .into_iter()
        .filter(|s| table_filter.matches_named(s))
        .collect();
    let mut stats = FileStats::default();

    crate::format::emit_table_matches(
        path,
        archive_path,
        sheet_names
            .iter()
            .map(|s| std::borrow::Cow::Borrowed(s.as_str())),
        "sheet",
        query,
        col_filter,
        opts,
        &mut stats,
        cancel,
        sink,
    );

    if !opts.scope.schema && !opts.scope.values {
        return Ok(stats);
    }
    if matches!(query, SearchQuery::Where(p) if !opts.scope.values || p.is_empty()) {
        return Ok(stats);
    }

    for sheet_name in sheet_names {
        if cancel.load(Ordering::Relaxed)
            || opts
                .max_count
                .is_some_and(|limit| stats.total_matches() >= limit)
        {
            break;
        }

        if !opts.scope.values {
            if let SearchQuery::Pattern(matcher) = query {
                let headers = read_xlsx_header_row(workbook, &sheet_name)?;
                if !headers.is_empty() {
                    emit_sheet_schema_matches(
                        path,
                        archive_path,
                        &sheet_name,
                        &headers,
                        matcher,
                        col_filter,
                        opts,
                        &mut stats,
                        sink,
                    );
                }
            }
            continue;
        }

        let range = workbook
            .worksheet_range(&sheet_name)
            .map_err(|e| DripError::Xlsx(e.to_string()))?;
        let mut rows_iter = range.rows();
        let Some(header_row) = rows_iter.next() else {
            continue;
        };
        let headers: Vec<String> = header_row
            .iter()
            .enumerate()
            .map(|(i, cell)| cell_header_name(cell, i))
            .collect();
        if headers.is_empty() {
            continue;
        }

        match query {
            SearchQuery::Pattern(matcher) => {
                search_sheet_pattern(
                    path,
                    archive_path,
                    &sheet_name,
                    &headers,
                    rows_iter,
                    matcher,
                    col_filter,
                    opts,
                    &mut stats,
                    cancel,
                    sink,
                );
            }
            SearchQuery::Where(preds) => {
                search_sheet_where(
                    path,
                    archive_path,
                    &sheet_name,
                    &headers,
                    rows_iter,
                    preds,
                    col_filter,
                    opts,
                    &mut stats,
                    cancel,
                    sink,
                );
            }
        }
    }

    Ok(stats)
}

fn read_xlsx_header_row<RS: Read + Seek>(
    workbook: &mut Xlsx<RS>,
    sheet_name: &str,
) -> Result<Vec<String>, DripError> {
    let mut cell_reader = match workbook.worksheet_cells_reader(sheet_name) {
        Ok(r) => r,
        Err(calamine::XlsxError::NotAWorksheet(_)) => return Ok(Vec::new()),
        Err(e) => return Err(DripError::Xlsx(e.to_string())),
    };

    let mut header_row_idx: Option<u32> = None;
    let mut cells: Vec<(u32, Data)> = Vec::new();
    while let Some(cell) = cell_reader
        .next_cell()
        .map_err(|e| DripError::Xlsx(e.to_string()))?
    {
        let val = cell.get_value();
        if matches!(val, calamine::DataRef::Empty) {
            continue;
        }
        let (row, col) = cell.get_position();
        match header_row_idx {
            Some(hr) if row > hr => break,
            Some(_) => {}
            None => header_row_idx = Some(row),
        }
        cells.push((col, Data::from(val.clone())));
    }

    if cells.is_empty() {
        return Ok(Vec::new());
    }

    let min_col = cells.iter().map(|(c, _)| *c).min().unwrap_or(0);
    let max_col = cells.iter().map(|(c, _)| *c).max().unwrap_or(0);
    let span = max_col.saturating_sub(min_col).saturating_add(1);
    if span <= 16_384 {
        let mut row = vec![Data::Empty; span as usize];
        for (col, data) in cells {
            let idx = (col - min_col) as usize;
            if let Some(slot) = row.get_mut(idx) {
                *slot = data;
            }
        }
        return Ok(row
            .iter()
            .enumerate()
            .map(|(i, cell)| cell_header_name(cell, i))
            .collect());
    }

    Ok(cells
        .iter()
        .enumerate()
        .map(|(i, (_, cell))| cell_header_name(cell, i))
        .collect())
}

#[allow(clippy::too_many_arguments)]
fn emit_sheet_schema_matches(
    path: &Path,
    archive_path: &[String],
    sheet_name: &str,
    headers: &[String],
    matcher: &Matcher,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    sink: &mut dyn FnMut(SearchEvent),
) {
    if !opts.scope.schema {
        return;
    }
    for col in headers {
        if let Some(limit) = opts.max_count
            && stats.total_matches() >= limit
        {
            break;
        }
        if !col_filter.matches_flat(col) {
            continue;
        }
        let spans = matcher.find_spans(col);
        if !spans.is_empty() {
            stats.schema_matches += 1;
            sink(SearchEvent::Match {
                path: path.to_path_buf(),
                archive_path: archive_path.to_vec(),
                table: Some(sheet_name.to_owned()),
                kind: MatchKind::Schema {
                    column: col.clone(),
                    field_path: None,
                    data_type: "Any".to_owned(),
                    spans,
                },
            });
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn search_sheet_pattern<'a>(
    path: &Path,
    archive_path: &[String],
    sheet_name: &str,
    headers: &[String],
    rows_iter: impl Iterator<Item = &'a [Data]>,
    matcher: &Matcher,
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) {
    emit_sheet_schema_matches(
        path,
        archive_path,
        sheet_name,
        headers,
        matcher,
        col_filter,
        opts,
        stats,
        sink,
    );

    if !opts.scope.values
        || cancel.load(Ordering::Relaxed)
        || opts
            .max_count
            .is_some_and(|limit| stats.total_matches() >= limit)
    {
        return;
    }

    let selected: Vec<usize> = headers
        .iter()
        .enumerate()
        .filter_map(|(idx, h)| col_filter.matches_flat(h).then_some(idx))
        .collect();
    if selected.is_empty() {
        return;
    }
    stats.columns_scanned += selected.len();

    for (row_idx, row) in rows_iter.enumerate() {
        let row_num = row_idx as u64;
        if (row_num & 1023) == 0 && cancel.load(Ordering::Relaxed) {
            break;
        }
        if let Some(limit) = opts.max_count
            && stats.total_matches() >= limit
        {
            break;
        }

        for &col_idx in &selected {
            if let Some(limit) = opts.max_count
                && stats.total_matches() >= limit
            {
                break;
            }
            let Some(cell) = row.get(col_idx) else {
                continue;
            };
            let owned: Option<String>;
            let s: &str = match cell {
                Data::String(val) | Data::DateTimeIso(val) | Data::DurationIso(val) => val,
                Data::Int(v) if opts.all_types => {
                    owned = Some(v.to_string());
                    owned.as_deref().unwrap_or("")
                }
                Data::Float(f) if opts.all_types && f.is_finite() => {
                    owned = Some(format_excel_float(*f));
                    owned.as_deref().unwrap_or("")
                }
                Data::Bool(b) if opts.all_types => {
                    owned = Some(b.to_string());
                    owned.as_deref().unwrap_or("")
                }
                Data::DateTime(dt) if opts.all_types => {
                    owned = Some(dt.to_string());
                    owned.as_deref().unwrap_or("")
                }
                _ => continue,
            };
            let spans = matcher.find_spans(s);
            if !spans.is_empty() {
                stats.value_matches += 1;
                sink(SearchEvent::Match {
                    path: path.to_path_buf(),
                    archive_path: archive_path.to_vec(),
                    table: Some(sheet_name.to_owned()),
                    kind: MatchKind::Value {
                        row: row_num,
                        column: headers[col_idx].clone(),
                        field_path: None,
                        value: s.to_owned(),
                        spans,
                    },
                });
            }
        }

        stats.rows_scanned += 1;
    }
}

#[allow(clippy::too_many_arguments)]
fn search_sheet_where<'a>(
    path: &Path,
    archive_path: &[String],
    sheet_name: &str,
    headers: &[String],
    rows_iter: impl Iterator<Item = &'a [Data]>,
    preds: &[FieldPredicate],
    col_filter: &ColumnFilter,
    opts: &FileSearchOptions,
    stats: &mut FileStats,
    cancel: &AtomicBool,
    sink: &mut dyn FnMut(SearchEvent),
) {
    let mut per_pred_cols: Vec<Vec<usize>> = Vec::with_capacity(preds.len());
    let mut unique_cols = HashSet::new();

    for pred in preds {
        let mut matched_cols = Vec::new();
        for (idx, header) in headers.iter().enumerate() {
            if col_filter.matches_flat(header) && pred.matches_column(header) {
                matched_cols.push(idx);
                unique_cols.insert(idx);
            }
        }
        if matched_cols.is_empty() {
            return;
        }
        per_pred_cols.push(matched_cols);
    }

    stats.columns_scanned += unique_cols.len();

    for (row_idx, row) in rows_iter.enumerate() {
        let row_num = row_idx as u64;
        if (row_num & 1023) == 0 && cancel.load(Ordering::Relaxed) {
            break;
        }
        if let Some(limit) = opts.max_count
            && stats.total_matches() >= limit
        {
            break;
        }

        if preds.len() == 1 {
            let pred = &preds[0];
            for &col_idx in &per_pred_cols[0] {
                if let Some(limit) = opts.max_count
                    && stats.total_matches() >= limit
                {
                    break;
                }
                let Some(cell) = row.get(col_idx) else {
                    continue;
                };
                if let Some(val) = matches_xlsx_cell(pred, cell) {
                    stats.value_matches += 1;
                    let len = val.len();
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
                        archive_path: archive_path.to_vec(),
                        table: Some(sheet_name.to_owned()),
                        kind: MatchKind::Value {
                            row: row_num,
                            column: headers[col_idx].clone(),
                            field_path: None,
                            value: val,
                            spans: vec![MatchSpan { start: 0, end: len }],
                        },
                    });
                }
            }
        } else {
            let mut row_hits: Vec<(usize, String)> = Vec::new();
            let mut all_matched = true;
            for (pred, pred_cols) in preds.iter().zip(per_pred_cols.iter()) {
                let mut this_pred_hit = false;
                for &col_idx in pred_cols {
                    let Some(cell) = row.get(col_idx) else {
                        continue;
                    };
                    if let Some(val) = matches_xlsx_cell(pred, cell) {
                        this_pred_hit = true;
                        row_hits.push((col_idx, val));
                    }
                }
                if !this_pred_hit {
                    all_matched = false;
                    break;
                }
            }
            if all_matched {
                for (col_idx, val) in row_hits {
                    if let Some(limit) = opts.max_count
                        && stats.total_matches() >= limit
                    {
                        break;
                    }
                    stats.value_matches += 1;
                    let len = val.len();
                    sink(SearchEvent::Match {
                        path: path.to_path_buf(),
                        archive_path: archive_path.to_vec(),
                        table: Some(sheet_name.to_owned()),
                        kind: MatchKind::Value {
                            row: row_num,
                            column: headers[col_idx].clone(),
                            field_path: None,
                            value: val,
                            spans: vec![MatchSpan { start: 0, end: len }],
                        },
                    });
                }
            }
        }

        stats.rows_scanned += 1;
    }
}
