use std::fs::File;
use std::io::{self, BufReader, Cursor, Read, Seek, SeekFrom};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};

use bzip2::read::MultiBzDecoder;
use flate2::read::MultiGzDecoder;
use lzma_rust2::XzReader;
use sevenz_rust2::{
    Archive as SevenZArchive, ArchiveReader as SevenZArchiveReader,
    EntryDecision as SevenZEntryDecision, Error as SevenZError, Password as SevenZPassword,
};
use tar::{Archive as TarArchive, EntryType};
use zip::ZipArchive;

use crate::credentials::CredentialTarget;
use crate::error::DripError;
use crate::format::FileSearchOptions;
use crate::format::container::{ByteRange, FileSliceCursor, normalize_archive_member};
use crate::head::{HeadEvent, HeadFileOptions};
use crate::matcher::SearchQuery;
use crate::model::{ArchiveKind, Format, SearchEvent, WarningCode};
use crate::scheduler::EngineBudget;
use crate::walk::WalkOptions;

use super::{
    ArchiveOptions, BoundedReader, ExtractedData, TempSpillBudget, accept_member_format,
    emit_head_member_result, emit_member_result, extract_bounded, is_container_json_manifest,
    is_zip_encrypted_error, make_archive_warning, might_accept_db_member,
};

pub(super) enum ArchiveMode<'a> {
    Search {
        query: &'a SearchQuery,
        file_opts: &'a FileSearchOptions,
        emit: &'a mut dyn FnMut(Vec<SearchEvent>),
    },
    Head {
        head_opts: &'a HeadFileOptions,
        emit: &'a mut dyn FnMut(HeadEvent),
    },
}

pub(super) struct ArchiveContext<'a> {
    pub(super) outer_path: &'a Path,
    pub(super) outer_kind: ArchiveKind,
    pub(super) allow_compressed: bool,
    pub(super) walk_opts: &'a WalkOptions,
    pub(super) archive_opts: ArchiveOptions,
    pub(super) engine_budget: &'a EngineBudget,
    pub(super) spill_budget: &'a TempSpillBudget,
    pub(super) cancel: &'a AtomicBool,
    pub(super) mode: ArchiveMode<'a>,
}

impl<'a> ArchiveContext<'a> {
    fn password_candidates(&self, target: CredentialTarget<'_>) -> Vec<String> {
        match &self.mode {
            ArchiveMode::Search { file_opts, .. } => file_opts.password_candidates(target),
            ArchiveMode::Head { head_opts, .. } => head_opts.password_candidates(target),
        }
    }

    fn cache_archive_password(&self, chain: &[String], pw: &str) {
        let store = match &self.mode {
            ArchiveMode::Search { file_opts, .. } => file_opts.passwords.as_ref(),
            ArchiveMode::Head { head_opts, .. } => head_opts.passwords.as_ref(),
        };
        if let Some(store) = store {
            store.cache_archive_password(self.outer_path, chain, pw);
        }
    }

    pub(super) fn emit_warning(
        &mut self,
        archive_path: Vec<String>,
        code: Option<WarningCode>,
        message: String,
    ) {
        match &mut self.mode {
            ArchiveMode::Search { emit, .. } => {
                emit(make_archive_warning(
                    self.outer_path,
                    archive_path,
                    code,
                    message,
                ));
            }
            ArchiveMode::Head { emit, .. } => {
                emit(HeadEvent::Warning {
                    path: self.outer_path.to_path_buf(),
                    archive_path,
                    code,
                    message,
                });
            }
        }
    }

    pub(super) fn emit_member_error(
        &mut self,
        archive_path: Vec<String>,
        fmt: Format,
        err: DripError,
    ) {
        if self.cancel.load(Ordering::Relaxed) {
            return;
        }
        let max_size = self.archive_opts.max_member_size;
        match &mut self.mode {
            ArchiveMode::Search { emit, .. } => {
                emit_member_result(
                    self.outer_path,
                    archive_path,
                    fmt,
                    Err(err),
                    Vec::new(),
                    max_size,
                    *emit,
                );
            }
            ArchiveMode::Head { emit, .. } => {
                emit_head_member_result(
                    self.outer_path,
                    archive_path,
                    fmt,
                    Err(err),
                    max_size,
                    *emit,
                );
            }
        }
    }
    fn scan_extracted_nested_archive(
        &mut self,
        nested_kind: ArchiveKind,
        extracted: ExtractedData<'_>,
        child_path: Vec<String>,
        depth: usize,
        target_member: Option<&[String]>,
    ) -> Result<(), DripError> {
        match (nested_kind, extracted) {
            (
                ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip,
                ExtractedData::Memory(bytes),
            ) => self.scan_zip_archive(Cursor::new(bytes), false, child_path, depth, target_member),
            (
                ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip,
                ExtractedData::TempFile(tf, _permit),
            ) => {
                let file = File::open(&tf)?;
                self.scan_zip_archive(file, false, child_path, depth, target_member)
            }
            (ArchiveKind::Tar, ExtractedData::Memory(bytes)) => {
                self.scan_tar_archive(Cursor::new(bytes), false, child_path, depth, target_member)
            }
            (ArchiveKind::Tar, ExtractedData::TempFile(tf, _permit)) => {
                let file = File::open(&tf)?;
                self.scan_tar_archive(file, false, child_path, depth, target_member)
            }
            (ArchiveKind::TarGz, ExtractedData::Memory(bytes)) => {
                let decoder = MultiGzDecoder::new(Cursor::new(bytes));
                self.scan_tar_archive(decoder, false, child_path, depth, target_member)
            }
            (ArchiveKind::TarGz, ExtractedData::TempFile(tf, _permit)) => {
                let decoder =
                    MultiGzDecoder::new(BufReader::with_capacity(64 * 1024, File::open(&tf)?));
                self.scan_tar_archive(decoder, false, child_path, depth, target_member)
            }
            (ArchiveKind::TarZst, ExtractedData::Memory(bytes)) => {
                let decoder = zstd::stream::read::Decoder::new(Cursor::new(bytes))?;
                self.scan_tar_archive(decoder, false, child_path, depth, target_member)
            }
            (ArchiveKind::TarZst, ExtractedData::TempFile(tf, _permit)) => {
                let decoder = zstd::stream::read::Decoder::new(BufReader::with_capacity(
                    64 * 1024,
                    File::open(&tf)?,
                ))?;
                self.scan_tar_archive(decoder, false, child_path, depth, target_member)
            }
            (ArchiveKind::TarBz2, ExtractedData::Memory(bytes)) => {
                let decoder = MultiBzDecoder::new(Cursor::new(bytes));
                self.scan_tar_archive(decoder, false, child_path, depth, target_member)
            }
            (ArchiveKind::TarBz2, ExtractedData::TempFile(tf, _permit)) => {
                let decoder =
                    MultiBzDecoder::new(BufReader::with_capacity(64 * 1024, File::open(&tf)?));
                self.scan_tar_archive(decoder, false, child_path, depth, target_member)
            }
            (ArchiveKind::TarXz, ExtractedData::Memory(bytes)) => {
                let decoder = XzReader::new(Cursor::new(bytes), true);
                self.scan_tar_archive(decoder, false, child_path, depth, target_member)
            }
            (ArchiveKind::TarXz, ExtractedData::TempFile(tf, _permit)) => {
                let decoder =
                    XzReader::new(BufReader::with_capacity(64 * 1024, File::open(&tf)?), true);
                self.scan_tar_archive(decoder, false, child_path, depth, target_member)
            }
            (ArchiveKind::SevenZ, ExtractedData::Memory(bytes)) => {
                self.scan_sevenz_archive(Cursor::new(bytes), child_path, depth, target_member)
            }
            (ArchiveKind::SevenZ, ExtractedData::TempFile(tf, _permit)) => {
                let file = File::open(&tf)?;
                self.scan_sevenz_archive(file, child_path, depth, target_member)
            }
        }
    }

    pub(super) fn open_nested_archive(
        &mut self,
        nested_kind: ArchiveKind,
        child_path: Vec<String>,
        depth: usize,
        raw_range: Option<ByteRange>,
        reader: &mut dyn Read,
        target_member: Option<&[String]>,
    ) -> Result<(), DripError> {
        if let Some(range) = raw_range {
            if self.archive_opts.max_member_size > 0
                && range.len > self.archive_opts.max_member_size
            {
                return Err(DripError::MemberTooLarge(format!(
                    "archive member exceeded max size limit ({} bytes)",
                    self.archive_opts.max_member_size
                )));
            }
            match nested_kind {
                ArchiveKind::Zip | ArchiveKind::MzPeak | ArchiveKind::TacoZip => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    return self.scan_zip_archive(cursor, false, child_path, depth, target_member);
                }
                ArchiveKind::Tar => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    return self.scan_tar_archive(cursor, false, child_path, depth, target_member);
                }
                ArchiveKind::TarGz => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    let decoder = MultiGzDecoder::new(BufReader::with_capacity(64 * 1024, cursor));
                    return self.scan_tar_archive(decoder, false, child_path, depth, target_member);
                }
                ArchiveKind::TarZst => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    let decoder = zstd::stream::read::Decoder::new(BufReader::with_capacity(
                        64 * 1024,
                        cursor,
                    ))?;
                    return self.scan_tar_archive(decoder, false, child_path, depth, target_member);
                }
                ArchiveKind::TarBz2 => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    let decoder = MultiBzDecoder::new(BufReader::with_capacity(64 * 1024, cursor));
                    return self.scan_tar_archive(decoder, false, child_path, depth, target_member);
                }
                ArchiveKind::TarXz => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    let decoder = XzReader::new(BufReader::with_capacity(64 * 1024, cursor), true);
                    return self.scan_tar_archive(decoder, false, child_path, depth, target_member);
                }
                ArchiveKind::SevenZ => {
                    let cursor = FileSliceCursor::open(self.outer_path, range)?;
                    return self.scan_sevenz_archive(cursor, child_path, depth, target_member);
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

        self.scan_extracted_nested_archive(nested_kind, extracted, child_path, depth, target_member)
    }

    pub(super) fn scan_zip_archive<R: Read + Seek>(
        &mut self,
        reader: R,
        top_level_file: bool,
        parent_archive_path: Vec<String>,
        depth: usize,
        target_member: Option<&[String]>,
    ) -> Result<(), DripError> {
        let mut archive = ZipArchive::new(reader)
            .map_err(|e| DripError::Archive(format!("failed to read ZIP archive: {e}")))?;

        let mut skipped_compressed = 0u64;
        let target_split = target_member.and_then(|chain| chain.split_first());
        let mut found_target = false;
        let len = archive.len();

        let fast_hit = target_split.and_then(|(want, _)| {
            let idx = archive.index_for_name(want)?;
            let entry = archive.by_index_data(idx).ok()?;
            if entry.is_dir() || entry.is_symlink() {
                return None;
            }
            let raw_name = entry.name().ok()?;
            (normalize_archive_member(&raw_name).as_deref() == Some(want.as_str())).then_some(idx)
        });
        let indices: Vec<usize> = match fast_hit {
            Some(idx) => vec![idx],
            None => (0..len).collect(),
        };

        for i in indices {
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
                (norm, entry.compression(), entry.encrypted(), entry.size())
            };

            let nested_target = if let Some((want, rest)) = target_split {
                if normalized_member != *want {
                    continue;
                }
                if !rest.is_empty() && ArchiveKind::from_name(&normalized_member).is_none() {
                    break;
                }
                found_target = true;
                (!rest.is_empty()).then_some(rest)
            } else {
                None
            };

            let mut child_path = parent_archive_path.clone();
            child_path.push(normalized_member.clone());

            let is_stored = compression == zip::CompressionMethod::Stored;

            // 1. Nested archive member
            if let Some(nested_kind) = ArchiveKind::from_name(&normalized_member) {
                if (nested_kind.is_compressed_container() || !is_stored) && !self.allow_compressed {
                    skipped_compressed += 1;
                    if target_split.is_some() {
                        break;
                    }
                    continue;
                }
                if depth >= self.archive_opts.max_depth {
                    self.emit_warning(
                        child_path,
                        Some(WarningCode::ArchiveDepthExceeded),
                        format!(
                            "skipped nested archive exceeding max archive depth ({})",
                            self.archive_opts.max_depth
                        ),
                    );
                    if target_split.is_some() {
                        break;
                    }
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
                        nested_target,
                    );
                    if target_split.is_some() {
                        break;
                    }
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
                        if let Err(err) = self.open_nested_archive(
                            nested_kind,
                            child_path.clone(),
                            depth + 1,
                            Some(range),
                            &mut io::empty(),
                            nested_target,
                        ) {
                            self.emit_warning(
                                child_path,
                                err.warning_code().or(Some(WarningCode::Corrupt)),
                                err.to_string(),
                            );
                        }
                        if target_split.is_some() {
                            break;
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
                            nested_target,
                        ) {
                            self.emit_warning(
                                child_path,
                                err.warning_code().or(Some(WarningCode::Corrupt)),
                                err.to_string(),
                            );
                        }
                    }
                    Err(err) => {
                        self.emit_warning(
                            child_path,
                            Some(WarningCode::Corrupt),
                            format!("failed to read nested archive: {err}"),
                        );
                    }
                }
                if target_split.is_some() {
                    break;
                }
                continue;
            }

            // 2. Special container JSON manifest metadata (mzpeak_index.json / COLLECTION.json)
            if depth == 0 && is_container_json_manifest(self.outer_kind, &normalized_member) {
                if !is_stored && !self.allow_compressed {
                    skipped_compressed += 1;
                    if target_split.is_some() {
                        break;
                    }
                    continue;
                }
                if !encrypted && let Ok(mut zf) = archive.by_index(i) {
                    if let Err(err) =
                        self.search_mzpeak_manifest_stream(&child_path, &mut zf, !is_stored)
                        && !self.cancel.load(Ordering::Relaxed)
                    {
                        self.emit_member_error(child_path.clone(), Format::Json, err);
                    }
                    if target_split.is_some() {
                        break;
                    }
                    continue;
                }
            }

            // 3. Regular data member (or .db needing magic sniffing)
            let is_db = normalized_member.to_ascii_lowercase().ends_with(".db");
            let known_fmt = Format::from_member_name(&normalized_member);
            if !is_db {
                let Some(fmt) = known_fmt else {
                    if target_split.is_some() {
                        break;
                    }
                    continue;
                };
                if !accept_member_format(fmt, self.walk_opts) {
                    if target_split.is_some() {
                        break;
                    }
                    continue;
                }
            } else if !might_accept_db_member(self.walk_opts) {
                if target_split.is_some() {
                    break;
                }
                continue;
            }

            if !is_stored && !self.allow_compressed {
                skipped_compressed += 1;
                if target_split.is_some() {
                    break;
                }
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
                if target_split.is_some() {
                    break;
                }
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
                    if target_split.is_some() {
                        break;
                    }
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
                        self.emit_member_error(
                            child_path,
                            fmt,
                            DripError::Archive(format!("failed to read ZIP entry: {err}")),
                        );
                    } else {
                        self.emit_warning(
                            child_path,
                            Some(WarningCode::Corrupt),
                            format!("failed to read ZIP entry: {err}"),
                        );
                    }
                }
            }
            if target_split.is_some() {
                break;
            }
        }

        if let Some(chain) = target_member
            && !chain.is_empty()
            && !found_target
            && !self.cancel.load(Ordering::Relaxed)
        {
            let mut missing = parent_archive_path.clone();
            missing.extend_from_slice(chain);
            self.emit_warning(missing, None, "archive member not found".to_owned());
        } else if skipped_compressed > 0 && !self.cancel.load(Ordering::Relaxed) {
            self.emit_warning(
                parent_archive_path,
                Some(WarningCode::CompressedArchiveSkipped),
                format!(
                    "skipped {skipped_compressed} compressed archive member(s); pass -z to search compressed archives"
                ),
            );
        }

        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn search_encrypted_nested_zip_entry<R: Read + Seek>(
        &mut self,
        archive: &mut ZipArchive<R>,
        index: usize,
        nested_kind: ArchiveKind,
        parent_archive_path: &[String],
        child_path: Vec<String>,
        next_depth: usize,
        target_member: Option<&[String]>,
    ) {
        let candidates = self.password_candidates(CredentialTarget::archive_member(
            self.outer_path,
            &child_path,
        ));

        if candidates.is_empty() {
            self.emit_warning(
                child_path,
                Some(WarningCode::Encrypted),
                "encrypted ZIP archive member requires a password (use --password, --password-file, or --try-default-passwords)".to_owned(),
            );
            return;
        }

        for pw in candidates {
            if self.cancel.load(Ordering::Relaxed) {
                return;
            }
            match archive.by_index_decrypt(index, pw.as_bytes()) {
                Ok(mut zf) => {
                    let bounded =
                        BoundedReader::new(&mut zf, self.archive_opts.max_member_size, self.cancel);
                    match extract_bounded(
                        bounded,
                        self.archive_opts.max_member_size,
                        self.spill_budget,
                        self.cancel,
                    ) {
                        Ok(None) => return,
                        Ok(Some(extracted)) => {
                            self.cache_archive_password(parent_archive_path, &pw);
                            let res = self.scan_extracted_nested_archive(
                                nested_kind,
                                extracted,
                                child_path.clone(),
                                next_depth,
                                target_member,
                            );
                            if let Err(err) = res {
                                self.emit_warning(
                                    child_path,
                                    err.warning_code().or(Some(WarningCode::Corrupt)),
                                    err.to_string(),
                                );
                            }
                            return;
                        }
                        Err(DripError::MemberTooLarge(msg)) => {
                            self.emit_warning(child_path, Some(WarningCode::MemberTooLarge), msg);
                            return;
                        }
                        Err(_) => continue,
                    }
                }
                Err(ref err) if is_zip_encrypted_error(err) => continue,
                Err(err) => {
                    self.emit_warning(
                        child_path,
                        Some(WarningCode::Corrupt),
                        format!("failed to decrypt nested archive: {err}"),
                    );
                    return;
                }
            }
        }

        self.emit_warning(
            child_path,
            Some(WarningCode::Encrypted),
            "encrypted ZIP archive member could not be decrypted with the supplied password(s)"
                .to_owned(),
        );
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
        let candidates = self.password_candidates(CredentialTarget::archive_member(
            self.outer_path,
            &child_path,
        ));

        if candidates.is_empty() {
            let err = DripError::Encrypted(
                "encrypted ZIP archive member requires a password (use --password, --password-file, or --try-default-passwords)".to_owned(),
            );
            if let Some(fmt) = known_fmt {
                self.emit_member_error(child_path, fmt, err);
            } else {
                self.emit_warning(child_path, Some(WarningCode::Encrypted), err.to_string());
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
                    let bounded =
                        BoundedReader::new(&mut zf, self.archive_opts.max_member_size, self.cancel);
                    match extract_bounded(
                        bounded,
                        self.archive_opts.max_member_size,
                        self.spill_budget,
                        self.cancel,
                    ) {
                        Ok(None) => return,
                        Ok(Some(ExtractedData::Memory(bytes))) => {
                            self.cache_archive_password(parent_archive_path, &pw);
                            let _ = self.search_stream_member(
                                child_path,
                                member_name,
                                Cursor::new(bytes),
                            );
                            return;
                        }
                        Ok(Some(ExtractedData::TempFile(tf, _permit))) => {
                            self.cache_archive_password(parent_archive_path, &pw);
                            if let Ok(file) = File::open(&tf) {
                                let _ = self.search_stream_member(child_path, member_name, file);
                            }
                            return;
                        }
                        Err(DripError::MemberTooLarge(msg)) => {
                            let err = DripError::MemberTooLarge(msg);
                            if let Some(fmt) = known_fmt {
                                self.emit_member_error(child_path, fmt, err);
                            } else {
                                self.emit_warning(
                                    child_path,
                                    Some(WarningCode::MemberTooLarge),
                                    err.to_string(),
                                );
                            }
                            return;
                        }
                        Err(_) => continue,
                    }
                }
                Err(ref err) if is_zip_encrypted_error(err) => continue,
                Err(err) => {
                    let drip_err =
                        DripError::Archive(format!("failed to decrypt ZIP entry: {err}"));
                    if let Some(fmt) = known_fmt {
                        self.emit_member_error(child_path, fmt, drip_err);
                    } else {
                        self.emit_warning(
                            child_path,
                            Some(WarningCode::Corrupt),
                            drip_err.to_string(),
                        );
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
            self.emit_member_error(child_path, fmt, err);
        } else {
            self.emit_warning(child_path, Some(WarningCode::Encrypted), err.to_string());
        }
    }

    pub(super) fn scan_tar_archive<R: Read>(
        &mut self,
        reader: R,
        top_level_uncompressed: bool,
        parent_archive_path: Vec<String>,
        depth: usize,
        target_member: Option<&[String]>,
    ) -> Result<(), DripError> {
        let mut archive = TarArchive::new(reader);
        let entries = archive
            .entries()
            .map_err(|e| DripError::Archive(format!("failed to read TAR archive: {e}")))?;

        let mut skipped_compressed = 0u64;
        let target_split = target_member.and_then(|chain| chain.split_first());
        let mut found_target = false;

        for entry_res in entries {
            if self.cancel.load(Ordering::Relaxed) {
                break;
            }
            let mut entry =
                entry_res.map_err(|e| DripError::Archive(format!("corrupt TAR entry: {e}")))?;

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

            let nested_target = if let Some((want, rest)) = target_split {
                if normalized_member != *want {
                    continue;
                }
                if !rest.is_empty() && ArchiveKind::from_name(&normalized_member).is_none() {
                    break;
                }
                found_target = true;
                (!rest.is_empty()).then_some(rest)
            } else {
                None
            };

            let mut child_path = parent_archive_path.clone();
            child_path.push(normalized_member.clone());

            let raw_offset = entry.raw_file_position();
            let entry_size = entry.size();

            // 1. Nested archive member
            if let Some(nested_kind) = ArchiveKind::from_name(&normalized_member) {
                if nested_kind.is_compressed_container() && !self.allow_compressed {
                    skipped_compressed += 1;
                    if target_split.is_some() {
                        break;
                    }
                    continue;
                }
                if depth >= self.archive_opts.max_depth {
                    self.emit_warning(
                        child_path,
                        Some(WarningCode::ArchiveDepthExceeded),
                        format!(
                            "skipped nested archive exceeding max archive depth ({})",
                            self.archive_opts.max_depth
                        ),
                    );
                    if target_split.is_some() {
                        break;
                    }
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
                    nested_target,
                ) {
                    self.emit_warning(
                        child_path,
                        err.warning_code().or(Some(WarningCode::Corrupt)),
                        err.to_string(),
                    );
                }
                if target_split.is_some() {
                    break;
                }
                continue;
            }

            // 2. Data member
            let is_db = normalized_member.to_ascii_lowercase().ends_with(".db");
            if !is_db {
                let Some(fmt) = Format::from_member_name(&normalized_member) else {
                    if target_split.is_some() {
                        break;
                    }
                    continue;
                };
                if !accept_member_format(fmt, self.walk_opts) {
                    if target_split.is_some() {
                        break;
                    }
                    continue;
                }
            } else if !might_accept_db_member(self.walk_opts) {
                if target_split.is_some() {
                    break;
                }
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
            if target_split.is_some() {
                break;
            }
        }

        if let Some(chain) = target_member
            && !chain.is_empty()
            && !found_target
            && !self.cancel.load(Ordering::Relaxed)
        {
            let mut missing = parent_archive_path.clone();
            missing.extend_from_slice(chain);
            self.emit_warning(missing, None, "archive member not found".to_owned());
        } else if skipped_compressed > 0 && !self.cancel.load(Ordering::Relaxed) {
            self.emit_warning(
                parent_archive_path,
                Some(WarningCode::CompressedArchiveSkipped),
                format!(
                    "skipped {skipped_compressed} compressed archive member(s); pass -z to search compressed archives"
                ),
            );
        }

        Ok(())
    }

    pub(super) fn scan_sevenz_archive<R: Read + Seek>(
        &mut self,
        mut reader: R,
        parent_archive_path: Vec<String>,
        depth: usize,
        target_member: Option<&[String]>,
    ) -> Result<(), DripError> {
        reader.seek(SeekFrom::Start(0))?;
        let header_encrypted = match SevenZArchiveReader::new(&mut reader, SevenZPassword::empty())
        {
            Ok(mut sz) if !sevenz_archive_is_encrypted(sz.archive()) => {
                return self
                    .scan_sevenz_entries(
                        &mut sz,
                        &parent_archive_path,
                        depth,
                        false,
                        false,
                        target_member,
                    )
                    .map(|_| ());
            }
            Ok(_) => {
                // Unencrypted header, encrypted data block(s)
                false
            }
            Err(err) if is_sevenz_password_error(&err) => {
                // Encrypted header
                true
            }
            Err(err) => {
                return Err(DripError::Archive(format!(
                    "failed to read 7z archive: {err}"
                )));
            }
        };

        let candidates = self.password_candidates(CredentialTarget::archive_member(
            self.outer_path,
            &parent_archive_path,
        ));
        if candidates.is_empty() {
            return Err(DripError::Encrypted(
                "encrypted 7z archive requires a password (use --password, --password-file, or --try-default-passwords)"
                    .to_owned(),
            ));
        }

        for pw in candidates {
            if self.cancel.load(Ordering::Relaxed) {
                return Ok(());
            }
            reader.seek(SeekFrom::Start(0))?;
            let mut sz = match SevenZArchiveReader::new(&mut reader, SevenZPassword::new(&pw)) {
                Ok(sz) => sz,
                Err(err) if is_sevenz_password_error(&err) => continue,
                Err(err) => {
                    return Err(DripError::Archive(format!(
                        "failed to read 7z archive: {err}"
                    )));
                }
            };

            // Buffer events while probing the candidate password so failed attempts
            // emit zero spurious warnings or duplicate Begin events.
            let mut buf_search: Vec<Vec<SearchEvent>> = Vec::new();
            let mut buf_head: Vec<HeadEvent> = Vec::new();
            let probe_res = match &self.mode {
                ArchiveMode::Search {
                    query, file_opts, ..
                } => {
                    let mut probe_ctx = ArchiveContext {
                        outer_path: self.outer_path,
                        outer_kind: self.outer_kind,
                        allow_compressed: self.allow_compressed,
                        walk_opts: self.walk_opts,
                        archive_opts: self.archive_opts,
                        engine_budget: self.engine_budget,
                        spill_budget: self.spill_budget,
                        cancel: self.cancel,
                        mode: ArchiveMode::Search {
                            query,
                            file_opts,
                            emit: &mut |ev| buf_search.push(ev),
                        },
                    };
                    probe_ctx.scan_sevenz_entries(
                        &mut sz,
                        &parent_archive_path,
                        depth,
                        true,
                        header_encrypted,
                        target_member,
                    )
                }
                ArchiveMode::Head { head_opts, .. } => {
                    let mut probe_ctx = ArchiveContext {
                        outer_path: self.outer_path,
                        outer_kind: self.outer_kind,
                        allow_compressed: self.allow_compressed,
                        walk_opts: self.walk_opts,
                        archive_opts: self.archive_opts,
                        engine_budget: self.engine_budget,
                        spill_budget: self.spill_budget,
                        cancel: self.cancel,
                        mode: ArchiveMode::Head {
                            head_opts,
                            emit: &mut |ev| buf_head.push(ev),
                        },
                    };
                    probe_ctx.scan_sevenz_entries(
                        &mut sz,
                        &parent_archive_path,
                        depth,
                        true,
                        header_encrypted,
                        target_member,
                    )
                }
            };

            match probe_res {
                Ok(verified_password) => {
                    if header_encrypted || verified_password {
                        self.cache_archive_password(&parent_archive_path, &pw);
                    }
                    match &mut self.mode {
                        ArchiveMode::Search { emit, .. } => {
                            for batch in buf_search {
                                emit(batch);
                            }
                        }
                        ArchiveMode::Head { emit, .. } => {
                            for ev in buf_head {
                                emit(ev);
                            }
                        }
                    }
                    return Ok(());
                }
                Err(DripError::Encrypted(_)) => {
                    // Wrong password — discard buffered probe events and try the next candidate.
                    continue;
                }
                Err(err) => {
                    match &mut self.mode {
                        ArchiveMode::Search { emit, .. } => {
                            for batch in buf_search {
                                emit(batch);
                            }
                        }
                        ArchiveMode::Head { emit, .. } => {
                            for ev in buf_head {
                                emit(ev);
                            }
                        }
                    }
                    return Err(err);
                }
            }
        }

        Err(DripError::Encrypted(
            "encrypted 7z archive could not be decrypted with the supplied password(s)".to_owned(),
        ))
    }

    fn scan_sevenz_entries<R: Read + Seek>(
        &mut self,
        sz: &mut SevenZArchiveReader<R>,
        parent_archive_path: &[String],
        depth: usize,
        probing_password: bool,
        header_encrypted: bool,
        target_member: Option<&[String]>,
    ) -> Result<bool, DripError> {
        let mut skipped_compressed = 0u64;
        let max_member_size = self.archive_opts.max_member_size;
        let max_depth = self.archive_opts.max_depth;
        let allow_compressed = self.allow_compressed;
        let target_split = target_member.and_then(|chain| chain.split_first());
        let mut found_target = false;
        let mut verified_password = header_encrypted;

        let res = sz.for_each_entries_with_decision(|entry, content_reader| {
            if self.cancel.load(Ordering::Relaxed) {
                return Ok(SevenZEntryDecision::Stop);
            }
            if entry.is_directory() || entry.is_anti_item() || is_sevenz_symlink(entry) {
                return Ok(SevenZEntryDecision::Continue);
            }

            let Some(normalized_member) = normalize_archive_member(entry.name()) else {
                return Ok(SevenZEntryDecision::Continue);
            };

            let nested_target = if let Some((want, rest)) = target_split {
                if normalized_member != *want {
                    return Ok(SevenZEntryDecision::Continue);
                }
                if !rest.is_empty() && ArchiveKind::from_name(&normalized_member).is_none() {
                    return Ok(SevenZEntryDecision::Stop);
                }
                found_target = true;
                (!rest.is_empty()).then_some(rest)
            } else {
                None
            };
            let done_decision = if target_split.is_some() {
                SevenZEntryDecision::Stop
            } else {
                SevenZEntryDecision::Continue
            };

            let mut child_path = parent_archive_path.to_vec();
            child_path.push(normalized_member.clone());

            // 1. Nested archive member
            if let Some(nested_kind) = ArchiveKind::from_name(&normalized_member) {
                if nested_kind.is_compressed_container() && !allow_compressed {
                    skipped_compressed += 1;
                    return Ok(done_decision);
                }
                if depth >= max_depth {
                    self.emit_warning(
                        child_path,
                        Some(WarningCode::ArchiveDepthExceeded),
                        format!("skipped nested archive exceeding max archive depth ({max_depth})"),
                    );
                    return Ok(done_decision);
                }
                if max_member_size > 0 && entry.size() > max_member_size {
                    self.emit_warning(
                        child_path,
                        Some(WarningCode::MemberTooLarge),
                        format!("archive member exceeded max size limit ({max_member_size} bytes)"),
                    );
                    return Ok(if target_split.is_some() {
                        SevenZEntryDecision::Stop
                    } else {
                        SevenZEntryDecision::SkipBlock
                    });
                }
                let mut saw_read_err = false;
                let (nested_res, drain_err) = {
                    let mut probe_reader = ProbeReader {
                        inner: content_reader,
                        saw_err: &mut saw_read_err,
                    };
                    let nr = self.open_nested_archive(
                        nested_kind,
                        child_path.clone(),
                        depth + 1,
                        None,
                        &mut probe_reader,
                        nested_target,
                    );
                    let de = if probing_password
                        && (nr.is_err() || (!header_encrypted && !verified_password))
                    {
                        io::copy(&mut probe_reader, &mut io::sink()).err()
                    } else {
                        None
                    };
                    (nr, de)
                };
                if probing_password && (saw_read_err || drain_err.is_some()) {
                    return Err(SevenZError::PasswordRequired);
                }
                if let Err(err) = nested_res {
                    if probing_password && !header_encrypted && !verified_password && !entry.has_crc
                    {
                        return Err(SevenZError::PasswordRequired);
                    }
                    self.emit_warning(
                        child_path,
                        err.warning_code().or(Some(WarningCode::Corrupt)),
                        err.to_string(),
                    );
                } else if probing_password
                    && !header_encrypted
                    && !verified_password
                    && entry.has_crc
                {
                    verified_password = true;
                }
                return Ok(done_decision);
            }

            // 2. Data member
            let is_db = normalized_member.to_ascii_lowercase().ends_with(".db");
            let known_fmt = Format::from_member_name(&normalized_member);
            if !is_db {
                let Some(fmt) = known_fmt else {
                    return Ok(done_decision);
                };
                if !accept_member_format(fmt, self.walk_opts) {
                    return Ok(done_decision);
                }
            } else if !might_accept_db_member(self.walk_opts) {
                return Ok(done_decision);
            }

            if max_member_size > 0 && entry.size() > max_member_size {
                let err = DripError::MemberTooLarge(format!(
                    "archive member exceeded max size limit ({max_member_size} bytes)"
                ));
                if let Some(fmt) = known_fmt {
                    self.emit_member_error(child_path, fmt, err);
                } else {
                    self.emit_warning(
                        child_path,
                        Some(WarningCode::MemberTooLarge),
                        err.to_string(),
                    );
                }
                return Ok(if target_split.is_some() {
                    SevenZEntryDecision::Stop
                } else {
                    SevenZEntryDecision::SkipBlock
                });
            }

            let mut saw_read_err = false;
            let (member_res, drain_err) = {
                let mut probe_reader = ProbeReader {
                    inner: content_reader,
                    saw_err: &mut saw_read_err,
                };
                let mr = self.search_stream_member(
                    child_path.clone(),
                    &normalized_member,
                    &mut probe_reader,
                );
                let de = if probing_password
                    && (mr.is_err() || (!header_encrypted && !verified_password))
                {
                    io::copy(&mut probe_reader, &mut io::sink()).err()
                } else {
                    None
                };
                (mr, de)
            };
            if probing_password && (saw_read_err || drain_err.is_some()) {
                return Err(SevenZError::PasswordRequired);
            }
            if let Err(err) = member_res {
                if matches!(err, DripError::Encrypted(_))
                    || (probing_password
                        && !header_encrypted
                        && !verified_password
                        && !entry.has_crc
                        && known_fmt.is_some())
                {
                    return Err(SevenZError::PasswordRequired);
                }
                if let Some(fmt) = known_fmt {
                    self.emit_member_error(child_path, fmt, err);
                } else {
                    self.emit_warning(
                        child_path,
                        err.warning_code().or(Some(WarningCode::Corrupt)),
                        err.to_string(),
                    );
                }
            } else if probing_password && !header_encrypted && !verified_password && entry.has_crc {
                verified_password = true;
            }

            Ok(done_decision)
        });

        match res {
            Ok(()) => {
                if let Some(chain) = target_member
                    && !chain.is_empty()
                    && !found_target
                    && !self.cancel.load(Ordering::Relaxed)
                {
                    let mut missing = parent_archive_path.to_vec();
                    missing.extend_from_slice(chain);
                    self.emit_warning(missing, None, "archive member not found".to_owned());
                } else if skipped_compressed > 0 && !self.cancel.load(Ordering::Relaxed) {
                    self.emit_warning(
                        parent_archive_path.to_vec(),
                        Some(WarningCode::CompressedArchiveSkipped),
                        format!(
                            "skipped {skipped_compressed} compressed archive member(s); pass -z to search compressed archives"
                        ),
                    );
                }
                Ok(verified_password)
            }
            Err(err)
                if is_sevenz_password_error(&err)
                    || (probing_password
                        && matches!(err, SevenZError::ChecksumVerificationFailed)) =>
            {
                Err(DripError::Encrypted(
                    "encrypted 7z archive could not be decrypted with the supplied password(s)"
                        .to_owned(),
                ))
            }
            Err(err) => Err(DripError::Archive(format!(
                "corrupt 7z archive entry: {err}"
            ))),
        }
    }
}

struct ProbeReader<'r> {
    inner: &'r mut dyn Read,
    saw_err: &'r mut bool,
}

impl Read for ProbeReader<'_> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        match self.inner.read(buf) {
            Ok(n) => Ok(n),
            Err(err) => {
                *self.saw_err = true;
                Err(err)
            }
        }
    }
}

fn is_sevenz_password_error(err: &SevenZError) -> bool {
    matches!(
        err,
        SevenZError::PasswordRequired | SevenZError::MaybeBadPassword(_)
    )
}

fn sevenz_archive_is_encrypted(archive: &SevenZArchive) -> bool {
    (0..archive.files.len()).any(|i| archive.is_file_encrypted(i))
}

fn is_sevenz_symlink(entry: &sevenz_rust2::ArchiveEntry) -> bool {
    if !entry.has_windows_attributes {
        return false;
    }
    let attrs = entry.windows_attributes;
    // Unix st_mode stored in upper 16 bits flagged by 0x8000 (S_IFLNK = 0o120000).
    let unix_symlink = (attrs & 0x8000) != 0 && ((attrs >> 16) & 0o170000) == 0o120000;
    // Windows FILE_ATTRIBUTE_REPARSE_POINT (0x0400) for symlinks/junctions.
    let win_reparse = (attrs & 0x0400) != 0;
    unix_symlink || win_reparse
}
