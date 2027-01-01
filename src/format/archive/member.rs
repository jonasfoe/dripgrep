//! Archive member dispatch for both `Search` and `Head` modes.
//!
//! Shares `FileSlice` / `FileSliceCursor`, bounded decompression, temp-spill extraction,
//! and heavy-engine concurrency gating across both modes without duplicating traversal code.

use std::fs::File;
use std::io::{BufRead, BufReader, Cursor, Read, Seek};
use std::sync::atomic::Ordering;

use bytes::Bytes;
use parquet::file::reader::ChunkReader;
use serde_json::Value;

use crate::error::DripError;
use crate::format::arrow_ipc::{head_arrow_ipc_reader, search_arrow_ipc_reader};
use crate::format::container::{ByteRange, FileSlice, FileSliceCursor};
use crate::format::delimited::{head_delimited_reader, search_delimited_reader};
#[cfg(feature = "duckdb")]
use crate::format::duckdb::{head_duckdb_file, search_duckdb_file};
use crate::format::jsonl::{
    head_json_reader, head_jsonl_reader, search_json_reader, search_jsonl_reader,
};
use crate::format::parquet::{head_parquet_reader, search_parquet_reader};
use crate::format::sqlite::{head_sqlite_file, search_sqlite_file};
use crate::format::unwrap_member_stream_read;
use crate::format::xlsx::{head_xlsx_reader, search_xlsx_reader};
use crate::model::{EngineClass, FileStats, Format, format_from_db_magic};
use crate::text::search_metadata_for_table;

use super::scan::{ArchiveContext, ArchiveMode};
use super::{
    BoundedReader, ExtractedData, MAX_MANIFEST_BYTES, accept_member_format,
    emit_head_member_result, emit_member_result, extract_bounded, extract_to_temp_file,
    flatten_json_manifest, head_hdf5_bounded_member, might_accept_db_member,
    search_hdf5_bounded_member,
};

impl<'a> ArchiveContext<'a> {
    pub(super) fn search_mzpeak_manifest_stream(
        &mut self,
        child_path: &[String],
        reader: &mut dyn Read,
        is_compressed: bool,
    ) -> Result<(), DripError> {
        let ArchiveMode::Search {
            query,
            file_opts,
            emit,
        } = &mut self.mode
        else {
            return Ok(());
        };
        let include_json_explicit = self.walk_opts.include_types.contains(&Format::Json);
        if !file_opts
            .effective_table_filter()
            .is_ok_and(|f| f.allows_unnamed())
        {
            return Ok(());
        }
        let allow_meta = file_opts.scope.metadata
            && file_opts
                .effective_column_filter()
                .is_ok_and(|f| f.is_empty())
            && (self.walk_opts.include_types.is_empty() || include_json_explicit)
            && !self.walk_opts.exclude_types.contains(&Format::Json);
        let allow_full_json = accept_member_format(Format::Json, self.walk_opts);

        if !allow_meta && !allow_full_json {
            return Ok(());
        }
        if is_compressed && !self.allow_compressed {
            return Ok(());
        }

        let cap = if self.archive_opts.max_member_size > 0 {
            self.archive_opts.max_member_size.min(MAX_MANIFEST_BYTES)
        } else {
            MAX_MANIFEST_BYTES
        };
        let mut buf = Vec::new();
        let mut bounded = BoundedReader::new(reader, cap, self.cancel);
        if let Err(err) = bounded.read_to_end(&mut buf) {
            if !self.cancel.load(Ordering::Relaxed) {
                emit_member_result(
                    self.outer_path,
                    child_path.to_vec(),
                    Format::Json,
                    Err(DripError::Io(err)),
                    Vec::new(),
                    cap,
                    *emit,
                );
            }
            return Ok(());
        }

        let mut events = Vec::new();
        let mut stats = FileStats::default();
        let mut ran_ok = true;
        let mut fatal_err: Option<DripError> = None;

        if allow_meta && let crate::matcher::SearchQuery::Pattern(matcher) = *query {
            match serde_json::from_slice::<Value>(&buf) {
                Ok(val) => {
                    let mut pairs = Vec::new();
                    flatten_json_manifest("", &val, &mut pairs);
                    let iter = pairs.iter().map(|(k, v)| (k.as_str(), v.as_str()));
                    stats.metadata_matches = search_metadata_for_table(
                        self.outer_path,
                        None,
                        iter,
                        matcher,
                        file_opts.max_count,
                        &mut |ev| events.push(ev),
                    );
                }
                Err(err) => {
                    ran_ok = false;
                    fatal_err = Some(DripError::Json(err));
                }
            }
        }

        if ran_ok && allow_full_json && (file_opts.scope.schema || file_opts.scope.values) {
            let remaining_opts = match file_opts.max_count {
                Some(limit) => {
                    let mut cloned = (*file_opts).clone();
                    cloned.max_count = Some(limit.saturating_sub(stats.metadata_matches));
                    Some(cloned)
                }
                None => None,
            };
            let opts_ref = remaining_opts.as_ref().unwrap_or(*file_opts);
            match search_json_reader(
                self.outer_path,
                Cursor::new(&buf),
                query,
                opts_ref,
                self.cancel,
                &mut |ev| events.push(ev),
            ) {
                Ok(json_stats) => {
                    stats.schema_matches += json_stats.schema_matches;
                    stats.value_matches += json_stats.value_matches;
                    stats.rows_scanned += json_stats.rows_scanned;
                    stats.columns_scanned = stats.columns_scanned.max(json_stats.columns_scanned);
                }
                Err(err) => {
                    fatal_err = Some(err);
                }
            }
        }

        if let Some(err) = fatal_err {
            emit_member_result(
                self.outer_path,
                child_path.to_vec(),
                Format::Json,
                Err(err),
                Vec::new(),
                cap,
                *emit,
            );
        } else if allow_meta || allow_full_json {
            emit_member_result(
                self.outer_path,
                child_path.to_vec(),
                Format::Json,
                Ok(stats),
                events,
                self.archive_opts.max_member_size,
                *emit,
            );
        }

        Ok(())
    }

    pub(super) fn search_zero_copy_member(
        &mut self,
        child_path: Vec<String>,
        member_name: &str,
        range: ByteRange,
    ) -> Result<(), DripError> {
        let fmt = if member_name.to_ascii_lowercase().ends_with(".db") {
            if !might_accept_db_member(self.walk_opts) {
                return Ok(());
            }
            let mut cursor = FileSliceCursor::open(self.outer_path, range)?;
            let mut header = [0u8; 16];
            let n = cursor.read(&mut header)?;
            let Some(detected) = format_from_db_magic(&header[..n]) else {
                return Ok(());
            };
            detected
        } else {
            let Some(f) = Format::from_member_name(member_name) else {
                return Ok(());
            };
            f
        };

        if !accept_member_format(fmt, self.walk_opts) {
            return Ok(());
        }

        if self.archive_opts.max_member_size > 0 && range.len > self.archive_opts.max_member_size {
            self.emit_member_error(
                child_path,
                fmt,
                DripError::MemberTooLarge(format!(
                    "archive member exceeded max size limit ({} bytes)",
                    self.archive_opts.max_member_size
                )),
            );
            return Ok(());
        }

        if matches!(fmt, Format::Sqlite | Format::DuckDb) {
            return match FileSliceCursor::open(self.outer_path, range) {
                Ok(cursor) => self.search_extracted_db_member(child_path, fmt, cursor),
                Err(err) => {
                    self.emit_member_error(child_path, fmt, err);
                    Ok(())
                }
            };
        }

        match fmt {
            Format::Parquet => match FileSlice::open(self.outer_path, range) {
                Ok(slice) => self.dispatch_parquet(child_path, slice),
                Err(err) => self.emit_member_error(child_path, fmt, err),
            },
            Format::ArrowIpc => match FileSliceCursor::open(self.outer_path, range) {
                Ok(cursor) => self.dispatch_arrow(child_path, cursor),
                Err(err) => self.emit_member_error(child_path, fmt, err),
            },
            Format::Xlsx => match FileSliceCursor::open(self.outer_path, range) {
                Ok(cursor) => self.dispatch_xlsx(child_path, cursor),
                Err(err) => self.emit_member_error(child_path, fmt, err),
            },
            Format::Hdf5 => match FileSliceCursor::open(self.outer_path, range) {
                Ok(cursor) => {
                    let bounded =
                        BoundedReader::new(cursor, self.archive_opts.max_member_size, self.cancel);
                    self.dispatch_hdf5(child_path, bounded);
                }
                Err(err) => self.emit_member_error(child_path, fmt, err),
            },
            Format::Csv | Format::Tsv | Format::Jsonl | Format::Json => {
                match FileSliceCursor::open(self.outer_path, range) {
                    Ok(cursor) => {
                        let bounded = BoundedReader::new(
                            cursor,
                            self.archive_opts.max_member_size,
                            self.cancel,
                        );
                        self.dispatch_text(child_path, fmt, member_name, bounded);
                    }
                    Err(err) => self.emit_member_error(child_path, fmt, err),
                }
            }
            Format::Sqlite | Format::DuckDb => unreachable!(),
        }
        Ok(())
    }

    pub(super) fn search_stream_member<R: Read>(
        &mut self,
        child_path: Vec<String>,
        member_name: &str,
        mut reader: R,
    ) -> Result<(), DripError> {
        let lower = member_name.to_ascii_lowercase();
        let (fmt, chained_reader): (Format, Box<dyn Read>) = if lower.ends_with(".db") {
            if !might_accept_db_member(self.walk_opts) {
                return Ok(());
            }
            let mut header = [0u8; 16];
            let mut read_len = 0usize;
            while read_len < header.len() {
                let n = reader.read(&mut header[read_len..])?;
                if n == 0 {
                    break;
                }
                read_len += n;
            }
            let Some(detected) = format_from_db_magic(&header[..read_len]) else {
                return Ok(());
            };
            (
                detected,
                Box::new(Cursor::new(header[..read_len].to_vec()).chain(reader)),
            )
        } else {
            let Some(f) = Format::from_member_name(member_name) else {
                return Ok(());
            };
            (f, Box::new(reader))
        };

        if !accept_member_format(fmt, self.walk_opts) {
            return Ok(());
        }

        if matches!(fmt, Format::Sqlite | Format::DuckDb) {
            return self.search_extracted_db_member(child_path, fmt, chained_reader);
        }

        let bounded = BoundedReader::new(
            chained_reader,
            self.archive_opts.max_member_size,
            self.cancel,
        );
        match fmt {
            Format::Csv | Format::Tsv | Format::Jsonl | Format::Json => {
                self.dispatch_text(child_path, fmt, member_name, bounded);
            }
            Format::Hdf5 => self.dispatch_hdf5(child_path, bounded),
            Format::Parquet | Format::ArrowIpc | Format::Xlsx => {
                match extract_bounded(
                    bounded,
                    self.archive_opts.max_member_size,
                    self.spill_budget,
                    self.cancel,
                ) {
                    Ok(None) => {}
                    Ok(Some(ExtractedData::Memory(vec))) => match fmt {
                        Format::Parquet => self.dispatch_parquet(child_path, Bytes::from(vec)),
                        Format::ArrowIpc => self.dispatch_arrow(child_path, Cursor::new(vec)),
                        Format::Xlsx => self.dispatch_xlsx(child_path, Cursor::new(vec)),
                        _ => unreachable!(),
                    },
                    Ok(Some(ExtractedData::TempFile(tf, _permit))) => match File::open(&tf) {
                        Ok(file) => match fmt {
                            Format::Parquet => self.dispatch_parquet(child_path, file),
                            Format::ArrowIpc => self.dispatch_arrow(child_path, file),
                            Format::Xlsx => self.dispatch_xlsx(child_path, file),
                            _ => unreachable!(),
                        },
                        Err(err) => self.emit_member_error(child_path, fmt, DripError::Io(err)),
                    },
                    Err(err) => self.emit_member_error(child_path, fmt, err),
                }
            }
            Format::Sqlite | Format::DuckDb => unreachable!(),
        }
        Ok(())
    }

    fn search_extracted_db_member<R: Read>(
        &mut self,
        child_path: Vec<String>,
        fmt: Format,
        reader: R,
    ) -> Result<(), DripError> {
        let max_member_size = self.archive_opts.max_member_size;
        let outer_path = self.outer_path;
        let cancel = self.cancel;
        let engine_budget = self.engine_budget;

        let bounded = BoundedReader::new(reader, max_member_size, cancel);
        let temp_res = extract_to_temp_file(bounded, max_member_size, self.spill_budget, cancel);
        let (tf, _permit) = match temp_res {
            Ok(None) => return Ok(()),
            Ok(Some(pair)) => pair,
            Err(err) => {
                self.emit_member_error(child_path, fmt, err);
                return Ok(());
            }
        };

        let _engine_permit = if fmt.engine_class() == EngineClass::Heavy {
            match engine_budget.acquire(cancel) {
                Some(p) => Some(p),
                None => return Ok(()),
            }
        } else {
            None
        };

        match &mut self.mode {
            ArchiveMode::Search {
                query,
                file_opts,
                emit,
            } => {
                let mut inner_events = Vec::new();
                let result = match fmt {
                    Format::Sqlite => {
                        search_sqlite_file(&tf, outer_path, query, file_opts, cancel, &mut |ev| {
                            inner_events.push(ev)
                        })
                    }
                    Format::DuckDb => {
                        #[cfg(feature = "duckdb")]
                        {
                            search_duckdb_file(
                                &tf,
                                outer_path,
                                &child_path,
                                query,
                                file_opts,
                                cancel,
                                &mut |ev| inner_events.push(ev),
                            )
                        }
                        #[cfg(not(feature = "duckdb"))]
                        {
                            Err(DripError::DuckDb(
                                "DuckDB support is disabled in this build (rebuild with `--features duckdb`)"
                                    .to_owned(),
                            ))
                        }
                    }
                    _ => unreachable!(),
                };
                if !cancel.load(Ordering::Relaxed) {
                    emit_member_result(
                        outer_path,
                        child_path,
                        fmt,
                        result,
                        inner_events,
                        max_member_size,
                        *emit,
                    );
                }
            }
            ArchiveMode::Head { head_opts, emit } => {
                let result = match fmt {
                    Format::Sqlite => head_sqlite_file(&tf, head_opts, cancel),
                    Format::DuckDb => {
                        #[cfg(feature = "duckdb")]
                        {
                            head_duckdb_file(&tf, outer_path, &child_path, head_opts, cancel)
                        }
                        #[cfg(not(feature = "duckdb"))]
                        {
                            Err(DripError::DuckDb(
                                "DuckDB support is disabled in this build (rebuild with `--features duckdb`)"
                                    .to_owned(),
                            ))
                        }
                    }
                    _ => unreachable!(),
                };
                if !cancel.load(Ordering::Relaxed) {
                    emit_head_member_result(
                        outer_path,
                        child_path,
                        fmt,
                        result,
                        max_member_size,
                        *emit,
                    );
                }
            }
        }
        Ok(())
    }

    fn dispatch_text<R: Read>(
        &mut self,
        child_path: Vec<String>,
        fmt: Format,
        member_name: &str,
        reader: R,
    ) {
        let lower = member_name.to_ascii_lowercase();
        let bufread: Box<dyn BufRead + '_> = if lower.ends_with(".gz") || lower.ends_with(".zst") {
            let decompressed = match unwrap_member_stream_read(member_name, reader) {
                Ok(Some(d)) => d,
                Ok(None) => unreachable!(),
                Err(err) => {
                    self.emit_member_error(child_path, fmt, err);
                    return;
                }
            };
            // Bound inflated plaintext bytes as well as raw compressed entry bytes.
            let bounded_decompressed =
                BoundedReader::new(decompressed, self.archive_opts.max_member_size, self.cancel);
            Box::new(BufReader::with_capacity(64 * 1024, bounded_decompressed))
        } else {
            Box::new(BufReader::with_capacity(64 * 1024, reader))
        };
        let outer_path = self.outer_path;
        let cancel = self.cancel;
        let max_size = self.archive_opts.max_member_size;

        match &mut self.mode {
            ArchiveMode::Search {
                query,
                file_opts,
                emit,
            } => {
                let mut inner_events = Vec::new();
                let res = dispatch_text_search(
                    fmt,
                    outer_path,
                    bufread,
                    query,
                    file_opts,
                    cancel,
                    &mut |ev| {
                        inner_events.push(ev);
                    },
                );
                if !cancel.load(Ordering::Relaxed) {
                    emit_member_result(
                        outer_path,
                        child_path,
                        fmt,
                        res,
                        inner_events,
                        max_size,
                        *emit,
                    );
                }
            }
            ArchiveMode::Head { head_opts, emit } => {
                let res = match fmt {
                    Format::Csv => head_delimited_reader(bufread, b',', head_opts, cancel),
                    Format::Tsv => head_delimited_reader(bufread, b'\t', head_opts, cancel),
                    Format::Jsonl => head_jsonl_reader(bufread, head_opts, cancel),
                    Format::Json => head_json_reader(bufread, head_opts, cancel),
                    _ => unreachable!(),
                };
                if !cancel.load(Ordering::Relaxed) {
                    emit_head_member_result(outer_path, child_path, fmt, res, max_size, *emit);
                }
            }
        }
    }

    fn dispatch_parquet<R: ChunkReader + 'static>(&mut self, child_path: Vec<String>, reader: R) {
        let outer_path = self.outer_path;
        let cancel = self.cancel;
        let max_size = self.archive_opts.max_member_size;
        match &mut self.mode {
            ArchiveMode::Search {
                query,
                file_opts,
                emit,
            } => {
                let mut inner_events = Vec::new();
                let res = search_parquet_reader(
                    outer_path,
                    None,
                    reader,
                    query,
                    file_opts,
                    cancel,
                    &mut |ev| inner_events.push(ev),
                );
                if !cancel.load(Ordering::Relaxed) {
                    emit_member_result(
                        outer_path,
                        child_path,
                        Format::Parquet,
                        res,
                        inner_events,
                        max_size,
                        *emit,
                    );
                }
            }
            ArchiveMode::Head { head_opts, emit } => {
                let res = head_parquet_reader(reader, head_opts, cancel);
                if !cancel.load(Ordering::Relaxed) {
                    emit_head_member_result(
                        outer_path,
                        child_path,
                        Format::Parquet,
                        res,
                        max_size,
                        *emit,
                    );
                }
            }
        }
    }

    fn dispatch_arrow<R: Read + Seek>(&mut self, child_path: Vec<String>, reader: R) {
        let outer_path = self.outer_path;
        let cancel = self.cancel;
        let max_size = self.archive_opts.max_member_size;
        match &mut self.mode {
            ArchiveMode::Search {
                query,
                file_opts,
                emit,
            } => {
                let mut inner_events = Vec::new();
                let res = search_arrow_ipc_reader(
                    outer_path,
                    reader,
                    query,
                    file_opts,
                    cancel,
                    &mut |ev| inner_events.push(ev),
                );
                if !cancel.load(Ordering::Relaxed) {
                    emit_member_result(
                        outer_path,
                        child_path,
                        Format::ArrowIpc,
                        res,
                        inner_events,
                        max_size,
                        *emit,
                    );
                }
            }
            ArchiveMode::Head { head_opts, emit } => {
                let res = head_arrow_ipc_reader(reader, head_opts, cancel);
                if !cancel.load(Ordering::Relaxed) {
                    emit_head_member_result(
                        outer_path,
                        child_path,
                        Format::ArrowIpc,
                        res,
                        max_size,
                        *emit,
                    );
                }
            }
        }
    }

    fn dispatch_xlsx<R: Read + Seek>(&mut self, child_path: Vec<String>, reader: R) {
        let outer_path = self.outer_path;
        let cancel = self.cancel;
        let max_size = self.archive_opts.max_member_size;
        match &mut self.mode {
            ArchiveMode::Search {
                query,
                file_opts,
                emit,
            } => {
                let mut inner_events = Vec::new();
                let res = search_xlsx_reader(
                    outer_path,
                    &child_path,
                    reader,
                    query,
                    file_opts,
                    cancel,
                    &mut |ev| inner_events.push(ev),
                );
                if !cancel.load(Ordering::Relaxed) {
                    emit_member_result(
                        outer_path,
                        child_path,
                        Format::Xlsx,
                        res,
                        inner_events,
                        max_size,
                        *emit,
                    );
                }
            }
            ArchiveMode::Head { head_opts, emit } => {
                let res = head_xlsx_reader(outer_path, &child_path, reader, head_opts, cancel);
                if !cancel.load(Ordering::Relaxed) {
                    emit_head_member_result(
                        outer_path,
                        child_path,
                        Format::Xlsx,
                        res,
                        max_size,
                        *emit,
                    );
                }
            }
        }
    }

    fn dispatch_hdf5<R: Read>(&mut self, child_path: Vec<String>, reader: R) {
        let outer_path = self.outer_path;
        let cancel = self.cancel;
        let max_size = self.archive_opts.max_member_size;
        let spill_budget = self.spill_budget;
        match &mut self.mode {
            ArchiveMode::Search {
                query,
                file_opts,
                emit,
            } => {
                let mut inner_events = Vec::new();
                let res = search_hdf5_bounded_member(
                    reader,
                    outer_path,
                    &child_path,
                    query,
                    file_opts,
                    max_size,
                    spill_budget,
                    cancel,
                    &mut |ev| inner_events.push(ev),
                );
                if !cancel.load(Ordering::Relaxed) {
                    emit_member_result(
                        outer_path,
                        child_path,
                        Format::Hdf5,
                        res,
                        inner_events,
                        max_size,
                        *emit,
                    );
                }
            }
            ArchiveMode::Head { head_opts, emit } => {
                let res =
                    head_hdf5_bounded_member(reader, head_opts, max_size, spill_budget, cancel);
                if !cancel.load(Ordering::Relaxed) {
                    emit_head_member_result(
                        outer_path,
                        child_path,
                        Format::Hdf5,
                        res,
                        max_size,
                        *emit,
                    );
                }
            }
        }
    }
}

fn dispatch_text_search<R: BufRead>(
    fmt: Format,
    outer_path: &std::path::Path,
    bufread: R,
    query: &crate::matcher::SearchQuery,
    file_opts: &crate::format::FileSearchOptions,
    cancel: &std::sync::atomic::AtomicBool,
    sink: &mut dyn FnMut(crate::model::SearchEvent),
) -> Result<FileStats, DripError> {
    match fmt {
        Format::Csv => {
            search_delimited_reader(outer_path, bufread, b',', query, file_opts, cancel, sink)
        }
        Format::Tsv => {
            search_delimited_reader(outer_path, bufread, b'\t', query, file_opts, cancel, sink)
        }
        Format::Jsonl => search_jsonl_reader(outer_path, bufread, query, file_opts, cancel, sink),
        Format::Json => search_json_reader(outer_path, bufread, query, file_opts, cancel, sink),
        _ => unreachable!(),
    }
}
