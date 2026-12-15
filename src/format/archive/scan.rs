use std::fs::File;
use std::io::{self, BufReader, Cursor, Read, Seek};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use bytes::Bytes;
use flate2::read::MultiGzDecoder;
use serde_json::Value;
use tar::{Archive as TarArchive, EntryType};
use zip::ZipArchive;

use crate::credentials::CredentialTarget;
use crate::error::DripError;
use crate::format::arrow_ipc::search_arrow_ipc_reader;
use crate::format::container::{ByteRange, FileSlice, FileSliceCursor, normalize_archive_member};
use crate::format::delimited::search_delimited_reader;
#[cfg(feature = "duckdb")]
use crate::format::duckdb::search_duckdb_file;
use crate::format::jsonl::{search_json_reader, search_jsonl_reader};
use crate::format::parquet::search_parquet_reader;
use crate::format::sqlite::search_sqlite_file;
use crate::format::xlsx::search_xlsx_reader;
use crate::format::{FileSearchOptions, wrap_member_stream_bufread};
use crate::matcher::SearchQuery;
use crate::model::{
    ArchiveKind, EngineClass, FileStats, Format, SearchEvent, WarningCode, format_from_db_magic,
};
use crate::scheduler::EngineBudget;
use crate::text::search_metadata_for_table;
use crate::walk::WalkOptions;

use super::{
    ArchiveOptions, BoundedReader, ExtractedData, MAX_MANIFEST_BYTES, TempSpillBudget,
    accept_member_format, emit_member_result, extract_bounded, extract_to_temp_file,
    flatten_json_manifest, is_container_json_manifest, is_zip_encrypted_error,
    make_archive_warning, might_accept_db_member, search_hdf5_bounded_member,
};

pub(super) struct ArchiveContext<'a> {
    pub(super) outer_path: &'a Path,
    pub(super) outer_kind: ArchiveKind,
    pub(super) allow_compressed: bool,
    pub(super) query: &'a SearchQuery,
    pub(super) walk_opts: &'a WalkOptions,
    pub(super) file_opts: &'a FileSearchOptions,
    pub(super) archive_opts: ArchiveOptions,
    pub(super) engine_budget: &'a EngineBudget,
    pub(super) spill_budget: &'a TempSpillBudget,
    pub(super) cancel: &'a AtomicBool,
    pub(super) emit: &'a mut dyn FnMut(Vec<SearchEvent>),
}

impl<'a> ArchiveContext<'a> {
    pub(super) fn open_nested_archive(
        &mut self,
        nested_kind: ArchiveKind,
        child_path: Vec<String>,
        depth: usize,
        raw_range: Option<ByteRange>,
        reader: &mut dyn Read,
    ) -> Result<(), DripError> {
        if let Some(range) = raw_range {
            match nested_kind {
                ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    return self.scan_zip_archive(cursor, false, child_path, depth);
                }
                ArchiveKind::Tar => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    return self.scan_tar_archive(cursor, false, child_path, depth);
                }
                ArchiveKind::TarGz => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    let decoder = MultiGzDecoder::new(BufReader::with_capacity(64 * 1024, cursor));
                    return self.scan_tar_archive(decoder, false, child_path, depth);
                }
                ArchiveKind::TarZst => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    let decoder =
                        zstd::stream::read::Decoder::new(BufReader::with_capacity(64 * 1024, cursor))?;
                    return self.scan_tar_archive(decoder, false, child_path, depth);
                }
            }
        }

        let bounded = BoundedReader::new(reader, self.archive_opts.max_member_size, self.cancel);
        let Some(extracted) = extract_bounded(
            bounded,
            self.archive_opts.max_member_size,
            self.spill_budget,
            self.cancel,
        )?
        else {
            return Ok(());
        };

        match (nested_kind, extracted) {
            (
                ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip,
                ExtractedData::Memory(bytes),
            ) => {
                self.scan_zip_archive(Cursor::new(bytes), false, child_path, depth)
            }
            (
                ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip,
                ExtractedData::TempFile(tf, _permit),
            ) => {
                let file = File::open(&tf)?;
                self.scan_zip_archive(file, false, child_path, depth)
            }
            (ArchiveKind::Tar, ExtractedData::Memory(bytes)) => {
                self.scan_tar_archive(Cursor::new(bytes), false, child_path, depth)
            }
            (ArchiveKind::Tar, ExtractedData::TempFile(tf, _permit)) => {
                let file = File::open(&tf)?;
                self.scan_tar_archive(file, false, child_path, depth)
            }
            (ArchiveKind::TarGz, ExtractedData::Memory(bytes)) => {
                let decoder = MultiGzDecoder::new(Cursor::new(bytes));
                self.scan_tar_archive(decoder, false, child_path, depth)
            }
            (ArchiveKind::TarGz, ExtractedData::TempFile(tf, _permit)) => {
                let decoder =
                    MultiGzDecoder::new(BufReader::with_capacity(64 * 1024, File::open(&tf)?));
                self.scan_tar_archive(decoder, false, child_path, depth)
            }
            (ArchiveKind::TarZst, ExtractedData::Memory(bytes)) => {
                let decoder = zstd::stream::read::Decoder::new(Cursor::new(bytes))?;
                self.scan_tar_archive(decoder, false, child_path, depth)
            }
            (ArchiveKind::TarZst, ExtractedData::TempFile(tf, _permit)) => {
                let decoder = zstd::stream::read::Decoder::new(BufReader::with_capacity(
                    64 * 1024,
                    File::open(&tf)?,
                ))?;
                self.scan_tar_archive(decoder, false, child_path, depth)
            }
        }
    }

    pub(super) fn search_mzpeak_manifest_stream(
        &mut self,
        child_path: &[String],
        reader: &mut dyn Read,
        is_compressed: bool,
    ) -> Result<(), DripError> {
        let include_json_explicit = self.walk_opts.include_types.contains(&Format::Json);
        let allow_meta = self.file_opts.scope.metadata
            && self
                .file_opts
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
        bounded.read_to_end(&mut buf)?;

        let mut events = Vec::new();
        let mut stats = FileStats::default();
        let mut ran_ok = true;
        let mut fatal_err: Option<DripError> = None;

        if allow_meta && let SearchQuery::Pattern(matcher) = self.query {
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
                        self.file_opts.max_count,
                        &mut |ev| events.push(ev),
                    );
                }
                Err(err) => {
                    ran_ok = false;
                    fatal_err = Some(DripError::Json(err));
                }
            }
        }

        if ran_ok && allow_full_json && (self.file_opts.scope.schema || self.file_opts.scope.values)
        {
            let remaining_opts = match self.file_opts.max_count {
                Some(limit) => {
                    let mut cloned = self.file_opts.clone();
                    cloned.max_count = Some(limit.saturating_sub(stats.metadata_matches));
                    Some(cloned)
                }
                None => None,
            };
            let opts_ref = remaining_opts.as_ref().unwrap_or(self.file_opts);
            match search_json_reader(
                self.outer_path,
                Cursor::new(&buf),
                self.query,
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
                self.emit,
            );
        } else if allow_meta || allow_full_json {
            emit_member_result(
                self.outer_path,
                child_path.to_vec(),
                Format::Json,
                Ok(stats),
                events,
                self.archive_opts.max_member_size,
                self.emit,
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

        let mut inner_events = Vec::new();
        let result = match fmt {
            Format::Parquet => {
                // Zero-copy `FileSlice` reads are exempt from `--max-archive-member-size`.
                match FileSlice::open(self.outer_path, range) {
                    Ok(slice) => search_parquet_reader(
                        self.outer_path,
                        None,
                        slice,
                        self.query,
                        self.file_opts,
                        self.cancel,
                        &mut |ev| inner_events.push(ev),
                    ),
                    Err(err) => Err(err),
                }
            }
            Format::ArrowIpc => match FileSliceCursor::open(self.outer_path, range) {
                Ok(cursor) => search_arrow_ipc_reader(
                    self.outer_path,
                    cursor,
                    self.query,
                    self.file_opts,
                    self.cancel,
                    &mut |ev| inner_events.push(ev),
                ),
                Err(err) => Err(err),
            },
            Format::Xlsx => match FileSliceCursor::open(self.outer_path, range) {
                Ok(cursor) => search_xlsx_reader(
                    self.outer_path,
                    &child_path,
                    cursor,
                    self.query,
                    self.file_opts,
                    self.cancel,
                    &mut |ev| inner_events.push(ev),
                ),
                Err(err) => Err(err),
            },
            Format::Hdf5 => match FileSliceCursor::open(self.outer_path, range) {
                Ok(cursor) => {
                    let bounded =
                        BoundedReader::new(cursor, self.archive_opts.max_member_size, self.cancel);
                    search_hdf5_bounded_member(
                        bounded,
                        self.outer_path,
                        &child_path,
                        self.query,
                        self.file_opts,
                        self.archive_opts.max_member_size,
                        self.spill_budget,
                        self.cancel,
                        &mut |ev| inner_events.push(ev),
                    )
                }
                Err(err) => Err(err),
            },
            Format::Csv | Format::Tsv | Format::Jsonl | Format::Json => {
                match FileSliceCursor::open(self.outer_path, range) {
                    Ok(cursor) => {
                        let bounded =
                            BoundedReader::new(cursor, self.archive_opts.max_member_size, self.cancel);
                        match wrap_member_stream_bufread(member_name, bounded) {
                            Ok(bufread) => match fmt {
                                Format::Csv => search_delimited_reader(
                                    self.outer_path,
                                    bufread,
                                    b',',
                                    self.query,
                                    self.file_opts,
                                    self.cancel,
                                    &mut |ev| inner_events.push(ev),
                                ),
                                Format::Tsv => search_delimited_reader(
                                    self.outer_path,
                                    bufread,
                                    b'\t',
                                    self.query,
                                    self.file_opts,
                                    self.cancel,
                                    &mut |ev| inner_events.push(ev),
                                ),
                                Format::Jsonl => search_jsonl_reader(
                                    self.outer_path,
                                    bufread,
                                    self.query,
                                    self.file_opts,
                                    self.cancel,
                                    &mut |ev| inner_events.push(ev),
                                ),
                                Format::Json => search_json_reader(
                                    self.outer_path,
                                    bufread,
                                    self.query,
                                    self.file_opts,
                                    self.cancel,
                                    &mut |ev| inner_events.push(ev),
                                ),
                                _ => unreachable!(),
                            },
                            Err(err) => Err(err),
                        }
                    }
                    Err(err) => Err(err),
                }
            }
            Format::Sqlite | Format::DuckDb => {
                return match FileSliceCursor::open(self.outer_path, range) {
                    Ok(cursor) => {
                        self.search_extracted_db_member(child_path, fmt, cursor, &mut inner_events)
                    }
                    Err(err) => {
                        emit_member_result(
                            self.outer_path,
                            child_path,
                            fmt,
                            Err(err),
                            inner_events,
                            self.archive_opts.max_member_size,
                            self.emit,
                        );
                        Ok(())
                    }
                };
            }
        };

        if !self.cancel.load(Ordering::Relaxed) {
            emit_member_result(
                self.outer_path,
                child_path,
                fmt,
                result,
                inner_events,
                self.archive_opts.max_member_size,
                self.emit,
            );
        }
        Ok(())
    }

    fn search_extracted_db_member<R: Read>(
        &mut self,
        child_path: Vec<String>,
        fmt: Format,
        reader: R,
        inner_events: &mut Vec<SearchEvent>,
    ) -> Result<(), DripError> {
        let bounded = BoundedReader::new(reader, self.archive_opts.max_member_size, self.cancel);
        let temp_res = extract_to_temp_file(
            bounded,
            self.archive_opts.max_member_size,
            self.spill_budget,
            self.cancel,
        );
        let result = match temp_res {
            Ok(None) => return Ok(()),
            Ok(Some((tf, _permit))) => match fmt {
                Format::Sqlite => search_sqlite_file(
                    &tf,
                    self.outer_path,
                    self.query,
                    self.file_opts,
                    self.cancel,
                    &mut |ev| inner_events.push(ev),
                ),
                Format::DuckDb => {
                    let Some(_engine_permit) = (if fmt.engine_class() == EngineClass::Heavy {
                        self.engine_budget.acquire(self.cancel)
                    } else {
                        None
                    }) else {
                        return Ok(());
                    };
                    #[cfg(feature = "duckdb")]
                    {
                        search_duckdb_file(
                            &tf,
                            self.outer_path,
                            &child_path,
                            self.query,
                            self.file_opts,
                            self.cancel,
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
            },
            Err(err) => Err(err),
        };

        if !self.cancel.load(Ordering::Relaxed) {
            emit_member_result(
                self.outer_path,
                child_path,
                fmt,
                result,
                std::mem::take(inner_events),
                self.archive_opts.max_member_size,
                self.emit,
            );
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

        let mut inner_events = Vec::new();
        if matches!(fmt, Format::Sqlite | Format::DuckDb) {
            return self.search_extracted_db_member(
                child_path,
                fmt,
                chained_reader,
                &mut inner_events,
            );
        }

        let bounded = BoundedReader::new(
            chained_reader,
            self.archive_opts.max_member_size,
            self.cancel,
        );

        let result = match fmt {
            Format::Csv | Format::Tsv | Format::Jsonl | Format::Json => {
                match wrap_member_stream_bufread(member_name, bounded) {
                    Ok(bufread) => match fmt {
                        Format::Csv => search_delimited_reader(
                            self.outer_path,
                            bufread,
                            b',',
                            self.query,
                            self.file_opts,
                            self.cancel,
                            &mut |ev| inner_events.push(ev),
                        ),
                        Format::Tsv => search_delimited_reader(
                            self.outer_path,
                            bufread,
                            b'\t',
                            self.query,
                            self.file_opts,
                            self.cancel,
                            &mut |ev| inner_events.push(ev),
                        ),
                        Format::Jsonl => search_jsonl_reader(
                            self.outer_path,
                            bufread,
                            self.query,
                            self.file_opts,
                            self.cancel,
                            &mut |ev| inner_events.push(ev),
                        ),
                        Format::Json => search_json_reader(
                            self.outer_path,
                            bufread,
                            self.query,
                            self.file_opts,
                            self.cancel,
                            &mut |ev| inner_events.push(ev),
                        ),
                        _ => unreachable!(),
                    },
                    Err(err) => Err(err),
                }
            }
            Format::Parquet => match extract_bounded(
                bounded,
                self.archive_opts.max_member_size,
                self.spill_budget,
                self.cancel,
            ) {
                Ok(None) => return Ok(()),
                Ok(Some(ExtractedData::Memory(vec))) => search_parquet_reader(
                    self.outer_path,
                    None,
                    Bytes::from(vec),
                    self.query,
                    self.file_opts,
                    self.cancel,
                    &mut |ev| inner_events.push(ev),
                ),
                Ok(Some(ExtractedData::TempFile(tf, _permit))) => match File::open(&tf) {
                    Ok(file) => search_parquet_reader(
                        self.outer_path,
                        None,
                        file,
                        self.query,
                        self.file_opts,
                        self.cancel,
                        &mut |ev| inner_events.push(ev),
                    ),
                    Err(err) => Err(DripError::Io(err)),
                },
                Err(err) => Err(err),
            },
            Format::ArrowIpc => match extract_bounded(
                bounded,
                self.archive_opts.max_member_size,
                self.spill_budget,
                self.cancel,
            ) {
                Ok(None) => return Ok(()),
                Ok(Some(ExtractedData::Memory(vec))) => search_arrow_ipc_reader(
                    self.outer_path,
                    Cursor::new(vec),
                    self.query,
                    self.file_opts,
                    self.cancel,
                    &mut |ev| inner_events.push(ev),
                ),
                Ok(Some(ExtractedData::TempFile(tf, _permit))) => match File::open(&tf) {
                    Ok(file) => search_arrow_ipc_reader(
                        self.outer_path,
                        file,
                        self.query,
                        self.file_opts,
                        self.cancel,
                        &mut |ev| inner_events.push(ev),
                    ),
                    Err(err) => Err(DripError::Io(err)),
                },
                Err(err) => Err(err),
            },
            Format::Xlsx => match extract_bounded(
                bounded,
                self.archive_opts.max_member_size,
                self.spill_budget,
                self.cancel,
            ) {
                Ok(None) => return Ok(()),
                Ok(Some(ExtractedData::Memory(vec))) => search_xlsx_reader(
                    self.outer_path,
                    &child_path,
                    Cursor::new(vec),
                    self.query,
                    self.file_opts,
                    self.cancel,
                    &mut |ev| inner_events.push(ev),
                ),
                Ok(Some(ExtractedData::TempFile(tf, _permit))) => match File::open(&tf) {
                    Ok(file) => search_xlsx_reader(
                        self.outer_path,
                        &child_path,
                        file,
                        self.query,
                        self.file_opts,
                        self.cancel,
                        &mut |ev| inner_events.push(ev),
                    ),
                    Err(err) => Err(DripError::Io(err)),
                },
                Err(err) => Err(err),
            },
            Format::Hdf5 => search_hdf5_bounded_member(
                bounded,
                self.outer_path,
                &child_path,
                self.query,
                self.file_opts,
                self.archive_opts.max_member_size,
                self.spill_budget,
                self.cancel,
                &mut |ev| inner_events.push(ev),
            ),
            Format::Sqlite | Format::DuckDb => unreachable!(),
        };

        if !self.cancel.load(Ordering::Relaxed) {
            emit_member_result(
                self.outer_path,
                child_path,
                fmt,
                result,
                inner_events,
                self.archive_opts.max_member_size,
                self.emit,
            );
        }
        Ok(())
    }

    pub(super) fn scan_zip_archive<R: Read + Seek>(
        &mut self,
        reader: R,
        top_level_file: bool,
        parent_archive_path: Vec<String>,
        depth: usize,
    ) -> Result<(), DripError> {
        let mut archive = ZipArchive::new(reader)
            .map_err(|e| DripError::Archive(format!("failed to read ZIP archive: {e}")))?;

        let mut skipped_compressed = 0u64;
        let len = archive.len();

        for i in 0..len {
            if self.cancel.load(Ordering::Relaxed) {
                break;
            }

            let (normalized_member, compression, encrypted, uncompressed_size) = {
                let entry = match archive.by_index_data(i) {
                    Ok(e) => e,
                    Err(_) => continue,
                };
                if entry.is_dir() || entry.is_symlink() {
                    continue;
                }
                let Ok(raw_name) = entry.name() else {
                    continue;
                };
                let Some(norm) = normalize_archive_member(&raw_name) else {
                    continue;
                };
                (
                    norm,
                    entry.compression(),
                    entry.encrypted(),
                    entry.size(),
                )
            };

            let mut child_path = parent_archive_path.clone();
            child_path.push(normalized_member.clone());

            let is_stored = compression == zip::CompressionMethod::Stored;

            // 1. Nested archive member
            if let Some(nested_kind) = ArchiveKind::from_name(&normalized_member) {
                if (nested_kind.is_compressed_container() || !is_stored) && !self.allow_compressed {
                    skipped_compressed += 1;
                    continue;
                }
                if depth >= self.archive_opts.max_depth {
                    (self.emit)(make_archive_warning(
                        self.outer_path,
                        child_path,
                        Some(WarningCode::ArchiveDepthExceeded),
                        format!(
                            "skipped nested archive exceeding max archive depth ({})",
                            self.archive_opts.max_depth
                        ),
                    ));
                    continue;
                }

                if encrypted {
                    self.search_encrypted_nested_zip_entry(
                        &mut archive,
                        i,
                        nested_kind,
                        &parent_archive_path,
                        child_path,
                        depth + 1,
                    );
                    continue;
                }

                if top_level_file && is_stored {
                    let data_start = archive
                        .by_index_raw(i)
                        .ok()
                        .and_then(|raw| raw.data_start());
                    if let Some(offset) = data_start {
                        let range = ByteRange {
                            offset,
                            len: uncompressed_size,
                        };
                        if let Err(err) =
                            self.open_nested_archive(nested_kind, child_path.clone(), depth + 1, Some(range), &mut io::empty())
                        {
                            (self.emit)(make_archive_warning(
                                self.outer_path,
                                child_path,
                                err.warning_code().or(Some(WarningCode::Corrupt)),
                                err.to_string(),
                            ));
                        }
                        continue;
                    }
                }

                match archive.by_index(i) {
                    Ok(mut zf) => {
                        if let Err(err) = self.open_nested_archive(
                            nested_kind,
                            child_path.clone(),
                            depth + 1,
                            None,
                            &mut zf,
                        ) {
                            (self.emit)(make_archive_warning(
                                self.outer_path,
                                child_path,
                                err.warning_code().or(Some(WarningCode::Corrupt)),
                                err.to_string(),
                            ));
                        }
                    }
                    Err(err) => {
                        (self.emit)(make_archive_warning(
                            self.outer_path,
                            child_path,
                            Some(WarningCode::Corrupt),
                            format!("failed to read nested archive: {err}"),
                        ));
                    }
                }
                continue;
            }

            // 2. Special container JSON manifest metadata (mzpeak_index.json / COLLECTION.json)
            if depth == 0 && is_container_json_manifest(self.outer_kind, &normalized_member) {
                if !is_stored && !self.allow_compressed {
                    skipped_compressed += 1;
                    continue;
                }
                if !encrypted && let Ok(mut zf) = archive.by_index(i) {
                    let _ = self.search_mzpeak_manifest_stream(&child_path, &mut zf, !is_stored);
                    continue;
                }
            }

            // 3. Regular data member (or .db needing magic sniffing)
            let is_db = normalized_member.to_ascii_lowercase().ends_with(".db");
            let known_fmt = Format::from_member_name(&normalized_member);
            if !is_db {
                let Some(fmt) = known_fmt else {
                    continue;
                };
                if !accept_member_format(fmt, self.walk_opts) {
                    continue;
                }
            } else if !might_accept_db_member(self.walk_opts) {
                continue;
            }

            if !is_stored && !self.allow_compressed {
                skipped_compressed += 1;
                continue;
            }

            if encrypted {
                self.search_encrypted_zip_data_member(
                    &mut archive,
                    i,
                    &parent_archive_path,
                    child_path,
                    &normalized_member,
                    known_fmt,
                );
                continue;
            }

            // Zero-copy `FileSlice` fast path for top-level Stored ZIP entries
            if top_level_file && is_stored {
                let data_start = archive
                    .by_index_raw(i)
                    .ok()
                    .and_then(|raw| raw.data_start());
                if let Some(offset) = data_start {
                    let range = ByteRange {
                        offset,
                        len: uncompressed_size,
                    };
                    self.search_zero_copy_member(child_path, &normalized_member, range)?;
                    continue;
                }
            }

            // Compressed or nested ZIP entry
            match archive.by_index(i) {
                Ok(mut zf) => {
                    self.search_stream_member(child_path, &normalized_member, &mut zf)?;
                }
                Err(err) => {
                    if let Some(fmt) = known_fmt {
                        emit_member_result(
                            self.outer_path,
                            child_path,
                            fmt,
                            Err(DripError::Archive(format!("failed to read ZIP entry: {err}"))),
                            Vec::new(),
                            self.archive_opts.max_member_size,
                            self.emit,
                        );
                    } else {
                        (self.emit)(make_archive_warning(
                            self.outer_path,
                            child_path,
                            Some(WarningCode::Corrupt),
                            format!("failed to read ZIP entry: {err}"),
                        ));
                    }
                }
            }
        }

        if skipped_compressed > 0 && !self.cancel.load(Ordering::Relaxed) {
            (self.emit)(make_archive_warning(
                self.outer_path,
                parent_archive_path,
                Some(WarningCode::CompressedArchiveSkipped),
                format!(
                    "skipped {skipped_compressed} compressed archive member(s); pass -z to search compressed archives"
                ),
            ));
        }

        Ok(())
    }

    pub(super) fn search_encrypted_nested_zip_entry<R: Read + Seek>(
        &mut self,
        archive: &mut ZipArchive<R>,
        index: usize,
        nested_kind: ArchiveKind,
        parent_archive_path: &[String],
        child_path: Vec<String>,
        next_depth: usize,
    ) {
        let candidates = self
            .file_opts
            .passwords
            .as_ref()
            .map(|store| {
                store.candidates(CredentialTarget::archive_member(
                    self.outer_path,
                    parent_archive_path,
                ))
            })
            .unwrap_or_default();

        if candidates.is_empty() {
            (self.emit)(make_archive_warning(
                self.outer_path,
                child_path,
                Some(WarningCode::Encrypted),
                "encrypted ZIP archive member requires a password (use --password, --password-file, or --try-default-passwords)".to_owned(),
            ));
            return;
        }

        for pw in candidates {
            if self.cancel.load(Ordering::Relaxed) {
                return;
            }
            match archive.by_index_decrypt(index, pw.as_bytes()) {
                Ok(mut zf) => {
                    let bounded = BoundedReader::new(
                        &mut zf,
                        self.archive_opts.max_member_size,
                        self.cancel,
                    );
                    match extract_bounded(
                        bounded,
                        self.archive_opts.max_member_size,
                        self.spill_budget,
                        self.cancel,
                    ) {
                        Ok(None) => return,
                        Ok(Some(extracted)) => {
                            if let Some(store) = &self.file_opts.passwords {
                                store.cache_archive_password(self.outer_path, &pw);
                            }
                            let res = match (nested_kind, extracted) {
                                (
                                    ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip,
                                    ExtractedData::Memory(bytes),
                                ) => self.scan_zip_archive(
                                    Cursor::new(bytes),
                                    false,
                                    child_path.clone(),
                                    next_depth,
                                ),
                                (
                                    ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip,
                                    ExtractedData::TempFile(tf, _),
                                ) => File::open(&tf).map_err(DripError::Io).and_then(|f| {
                                    self.scan_zip_archive(
                                        f,
                                        false,
                                        child_path.clone(),
                                        next_depth,
                                    )
                                }),
                                (ArchiveKind::Tar, ExtractedData::Memory(bytes)) => self
                                    .scan_tar_archive(
                                        Cursor::new(bytes),
                                        false,
                                        child_path.clone(),
                                        next_depth,
                                    ),
                                (ArchiveKind::Tar, ExtractedData::TempFile(tf, _)) => {
                                    File::open(&tf).map_err(DripError::Io).and_then(|f| {
                                        self.scan_tar_archive(
                                            f,
                                            false,
                                            child_path.clone(),
                                            next_depth,
                                        )
                                    })
                                }
                                (ArchiveKind::TarGz, ExtractedData::Memory(bytes)) => self
                                    .scan_tar_archive(
                                        MultiGzDecoder::new(Cursor::new(bytes)),
                                        false,
                                        child_path.clone(),
                                        next_depth,
                                    ),
                                (ArchiveKind::TarGz, ExtractedData::TempFile(tf, _)) => {
                                    File::open(&tf).map_err(DripError::Io).and_then(|f| {
                                        let dec = MultiGzDecoder::new(BufReader::with_capacity(
                                            64 * 1024,
                                            f,
                                        ));
                                        self.scan_tar_archive(
                                            dec,
                                            false,
                                            child_path.clone(),
                                            next_depth,
                                        )
                                    })
                                }
                                (ArchiveKind::TarZst, ExtractedData::Memory(bytes)) => {
                                    zstd::stream::read::Decoder::new(Cursor::new(bytes))
                                        .map_err(DripError::Io)
                                        .and_then(|dec| {
                                            self.scan_tar_archive(
                                                dec,
                                                false,
                                                child_path.clone(),
                                                next_depth,
                                            )
                                        })
                                }
                                (ArchiveKind::TarZst, ExtractedData::TempFile(tf, _)) => {
                                    File::open(&tf).map_err(DripError::Io).and_then(|f| {
                                        let dec = zstd::stream::read::Decoder::new(
                                            BufReader::with_capacity(64 * 1024, f),
                                        )?;
                                        self.scan_tar_archive(
                                            dec,
                                            false,
                                            child_path.clone(),
                                            next_depth,
                                        )
                                    })
                                }
                            };
                            if let Err(err) = res {
                                (self.emit)(make_archive_warning(
                                    self.outer_path,
                                    child_path,
                                    err.warning_code().or(Some(WarningCode::Corrupt)),
                                    err.to_string(),
                                ));
                            }
                            return;
                        }
                        Err(DripError::MemberTooLarge(msg)) => {
                            (self.emit)(make_archive_warning(
                                self.outer_path,
                                child_path,
                                Some(WarningCode::MemberTooLarge),
                                msg,
                            ));
                            return;
                        }
                        Err(_) => continue,
                    }
                }
                Err(ref err) if is_zip_encrypted_error(err) => continue,
                Err(err) => {
                    (self.emit)(make_archive_warning(
                        self.outer_path,
                        child_path,
                        Some(WarningCode::Corrupt),
                        format!("failed to decrypt nested archive: {err}"),
                    ));
                    return;
                }
            }
        }

        (self.emit)(make_archive_warning(
            self.outer_path,
            child_path,
            Some(WarningCode::Encrypted),
            "encrypted ZIP archive member could not be decrypted with the supplied password(s)"
                .to_owned(),
        ));
    }

    pub(super) fn search_encrypted_zip_data_member<R: Read + Seek>(
        &mut self,
        archive: &mut ZipArchive<R>,
        index: usize,
        parent_archive_path: &[String],
        child_path: Vec<String>,
        member_name: &str,
        known_fmt: Option<Format>,
    ) {
        let candidates = self
            .file_opts
            .passwords
            .as_ref()
            .map(|store| {
                store.candidates(CredentialTarget::archive_member(
                    self.outer_path,
                    parent_archive_path,
                ))
            })
            .unwrap_or_default();

        if candidates.is_empty() {
            let err = DripError::Encrypted(
                "encrypted ZIP archive member requires a password (use --password, --password-file, or --try-default-passwords)".to_owned(),
            );
            if let Some(fmt) = known_fmt {
                emit_member_result(
                    self.outer_path,
                    child_path,
                    fmt,
                    Err(err),
                    Vec::new(),
                    self.archive_opts.max_member_size,
                    self.emit,
                );
            } else {
                (self.emit)(make_archive_warning(
                    self.outer_path,
                    child_path,
                    Some(WarningCode::Encrypted),
                    err.to_string(),
                ));
            }
            return;
        }

        for pw in candidates {
            if self.cancel.load(Ordering::Relaxed) {
                return;
            }
            match archive.by_index_decrypt(index, pw.as_bytes()) {
                Ok(mut zf) => {
                    // Buffer decrypted payload up to cap so any ZipCrypto false-positive
                    // read failure can still try remaining password candidates.
                    let bounded = BoundedReader::new(
                        &mut zf,
                        self.archive_opts.max_member_size,
                        self.cancel,
                    );
                    match extract_bounded(
                        bounded,
                        self.archive_opts.max_member_size,
                        self.spill_budget,
                        self.cancel,
                    ) {
                        Ok(None) => return,
                        Ok(Some(ExtractedData::Memory(bytes))) => {
                            if let Some(store) = &self.file_opts.passwords {
                                store.cache_archive_password(self.outer_path, &pw);
                            }
                            let _ = self.search_stream_member(
                                child_path,
                                member_name,
                                Cursor::new(bytes),
                            );
                            return;
                        }
                        Ok(Some(ExtractedData::TempFile(tf, _permit))) => {
                            if let Some(store) = &self.file_opts.passwords {
                                store.cache_archive_password(self.outer_path, &pw);
                            }
                            if let Ok(file) = File::open(&tf) {
                                let _ = self.search_stream_member(child_path, member_name, file);
                            }
                            return;
                        }
                        Err(DripError::MemberTooLarge(msg)) => {
                            let err = DripError::MemberTooLarge(msg);
                            if let Some(fmt) = known_fmt {
                                emit_member_result(
                                    self.outer_path,
                                    child_path,
                                    fmt,
                                    Err(err),
                                    Vec::new(),
                                    self.archive_opts.max_member_size,
                                    self.emit,
                                );
                            } else {
                                (self.emit)(make_archive_warning(
                                    self.outer_path,
                                    child_path,
                                    Some(WarningCode::MemberTooLarge),
                                    err.to_string(),
                                ));
                            }
                            return;
                        }
                        Err(_) => continue,
                    }
                }
                Err(ref err) if is_zip_encrypted_error(err) => continue,
                Err(err) => {
                    let drip_err = DripError::Archive(format!("failed to decrypt ZIP entry: {err}"));
                    if let Some(fmt) = known_fmt {
                        emit_member_result(
                            self.outer_path,
                            child_path,
                            fmt,
                            Err(drip_err),
                            Vec::new(),
                            self.archive_opts.max_member_size,
                            self.emit,
                        );
                    } else {
                        (self.emit)(make_archive_warning(
                            self.outer_path,
                            child_path,
                            Some(WarningCode::Corrupt),
                            drip_err.to_string(),
                        ));
                    }
                    return;
                }
            }
        }

        let err = DripError::Encrypted(
            "encrypted ZIP archive member could not be decrypted with the supplied password(s)"
                .to_owned(),
        );
        if let Some(fmt) = known_fmt {
            emit_member_result(
                self.outer_path,
                child_path,
                fmt,
                Err(err),
                Vec::new(),
                self.archive_opts.max_member_size,
                self.emit,
            );
        } else {
            (self.emit)(make_archive_warning(
                self.outer_path,
                child_path,
                Some(WarningCode::Encrypted),
                err.to_string(),
            ));
        }
    }

    pub(super) fn scan_tar_archive<R: Read>(
        &mut self,
        reader: R,
        top_level_uncompressed: bool,
        parent_archive_path: Vec<String>,
        depth: usize,
    ) -> Result<(), DripError> {
        let mut archive = TarArchive::new(reader);
        let entries = archive
            .entries()
            .map_err(|e| DripError::Archive(format!("failed to read TAR archive: {e}")))?;

        let mut skipped_compressed = 0u64;

        for entry_res in entries {
            if self.cancel.load(Ordering::Relaxed) {
                break;
            }
            let mut entry = entry_res
                .map_err(|e| DripError::Archive(format!("corrupt TAR entry: {e}")))?;

            let entry_type = entry.header().entry_type();
            if !matches!(entry_type, EntryType::Regular | EntryType::Continuous) {
                continue;
            }

            let raw_path = entry
                .path()
                .map_err(|e| DripError::Archive(format!("invalid TAR entry path: {e}")))?;
            let raw_str = raw_path.to_string_lossy().into_owned();
            let Some(normalized_member) = normalize_archive_member(&raw_str) else {
                continue;
            };

            let mut child_path = parent_archive_path.clone();
            child_path.push(normalized_member.clone());

            let raw_offset = entry.raw_file_position();
            let entry_size = entry.size();

            // 1. Nested archive member
            if let Some(nested_kind) = ArchiveKind::from_name(&normalized_member) {
                if nested_kind.is_compressed_container() && !self.allow_compressed {
                    skipped_compressed += 1;
                    continue;
                }
                if depth >= self.archive_opts.max_depth {
                    (self.emit)(make_archive_warning(
                        self.outer_path,
                        child_path,
                        Some(WarningCode::ArchiveDepthExceeded),
                        format!(
                            "skipped nested archive exceeding max archive depth ({})",
                            self.archive_opts.max_depth
                        ),
                    ));
                    continue;
                }

                let raw_range = top_level_uncompressed.then_some(ByteRange {
                    offset: raw_offset,
                    len: entry_size,
                });
                if let Err(err) = self.open_nested_archive(
                    nested_kind,
                    child_path.clone(),
                    depth + 1,
                    raw_range,
                    &mut entry,
                ) {
                    (self.emit)(make_archive_warning(
                        self.outer_path,
                        child_path,
                        err.warning_code().or(Some(WarningCode::Corrupt)),
                        err.to_string(),
                    ));
                }
                continue;
            }

            // 2. Data member
            let is_db = normalized_member.to_ascii_lowercase().ends_with(".db");
            if !is_db {
                let Some(fmt) = Format::from_member_name(&normalized_member) else {
                    continue;
                };
                if !accept_member_format(fmt, self.walk_opts) {
                    continue;
                }
            } else if !might_accept_db_member(self.walk_opts) {
                continue;
            }

            if top_level_uncompressed {
                let range = ByteRange {
                    offset: raw_offset,
                    len: entry_size,
                };
                self.search_zero_copy_member(child_path, &normalized_member, range)?;
            } else {
                self.search_stream_member(child_path, &normalized_member, &mut entry)?;
            }
        }

        if skipped_compressed > 0 && !self.cancel.load(Ordering::Relaxed) {
            (self.emit)(make_archive_warning(
                self.outer_path,
                parent_archive_path,
                Some(WarningCode::CompressedArchiveSkipped),
                format!(
                    "skipped {skipped_compressed} compressed archive member(s); pass -z to search compressed archives"
                ),
            ));
        }

        Ok(())
    }
}
