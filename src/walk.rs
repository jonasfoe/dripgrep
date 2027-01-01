//! Directory traversal powered by `ignore::WalkBuilder`.
//!
//! By design, `dripgrep` does **not** respect `.gitignore` rules by default,
//! because datasets are commonly gitignored. Set `respect_gitignore: true` to
//! opt in.

use std::fs;
use std::io::ErrorKind;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};

use ignore::overrides::{Override, OverrideBuilder};
use ignore::{WalkBuilder, WalkState};

use crate::error::DripError;
use crate::format::container::normalize_archive_member;
use crate::model::{
    ArchiveKind, DiscoveryStats, Format, PathFormatProbe, WarningCode, probe_path_format,
    unsupported_data_extension,
};

/// Options controlling recursive file discovery.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WalkOptions {
    pub respect_gitignore: bool,
    pub hidden: bool,
    pub follow_links: bool,
    pub max_depth: Option<usize>,
    pub globs: Vec<String>,
    pub iglobs: Vec<String>,
    pub no_text: bool,
    pub search_zip: bool,
    pub no_archives: bool,
    pub include_types: Vec<Format>,
    pub exclude_types: Vec<Format>,
}

fn build_overrides(root: &Path, opts: &WalkOptions) -> Result<Option<Override>, DripError> {
    if opts.globs.is_empty() && opts.iglobs.is_empty() {
        return Ok(None);
    }
    let mut builder = OverrideBuilder::new(root);
    if !opts.globs.is_empty() {
        builder
            .case_insensitive(false)
            .map_err(|e| DripError::InvalidArgument(format!("invalid glob option: {e}")))?;
        for glob in &opts.globs {
            builder
                .add(glob)
                .map_err(|e| DripError::InvalidArgument(format!("invalid glob '{glob}': {e}")))?;
        }
    }
    if !opts.iglobs.is_empty() {
        builder
            .case_insensitive(true)
            .map_err(|e| DripError::InvalidArgument(format!("invalid iglob option: {e}")))?;
        for glob in &opts.iglobs {
            builder
                .add(glob)
                .map_err(|e| DripError::InvalidArgument(format!("invalid iglob '{glob}': {e}")))?;
        }
    }
    let overrides = builder
        .build()
        .map_err(|e| DripError::InvalidArgument(format!("invalid glob pattern: {e}")))?;
    Ok(Some(overrides))
}

/// Validate `-g` / `--iglob` patterns upfront so malformed globs fail before traversal begins.
pub(crate) fn validate_walk_options(opts: &WalkOptions) -> Result<(), DripError> {
    let _ = build_overrides(Path::new("."), opts)?;
    Ok(())
}

/// Validate that explicit CLI paths exist (or resolve to valid virtual `archive!/member` paths).
pub(crate) fn validate_explicit_paths(paths: &[PathBuf]) -> Result<(), DripError> {
    for path in paths {
        let err = match fs::metadata(path) {
            Ok(_) => continue,
            Err(err) => err,
        };
        match resolve_virtual_archive_path(path) {
            ResolvedVirtualPath::ArchiveMember { .. } => continue,
            ResolvedVirtualPath::InvalidMember { raw_path, .. } => {
                return Err(DripError::InvalidArgument(format!(
                    "invalid archive member path in '{raw_path}' (empty segment or '..' traversal is not allowed)"
                )));
            }
            ResolvedVirtualPath::NotVirtual => {
                return Err(DripError::Io(std::io::Error::new(
                    err.kind(),
                    format!("{}: {err}", path.display()),
                )));
            }
        }
    }
    Ok(())
}

fn accepted_format(path: &Path, opts: &WalkOptions) -> Option<Format> {
    let fmt = Format::from_path(path)?;
    if !opts.include_types.is_empty() {
        if !opts.include_types.contains(&fmt) {
            return None;
        }
    } else if !fmt.default_enabled() {
        return None;
    }
    if opts.exclude_types.contains(&fmt) {
        return None;
    }
    if opts.no_text && fmt.is_text_format() {
        return None;
    }
    Some(fmt)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum TargetKind {
    Data(Format),
    Archive {
        kind: ArchiveKind,
        explicit_file: bool,
        member_path: Option<Vec<String>>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DiscoveredTarget {
    pub path: PathBuf,
    pub kind: TargetKind,
    pub size_bytes: u64,
}

impl DiscoveredTarget {
    pub(crate) fn member_path(&self) -> Option<&[String]> {
        match &self.kind {
            TargetKind::Archive { member_path, .. } => member_path.as_deref(),
            TargetKind::Data(_) => None,
        }
    }

    pub(crate) fn dedup_key(&self) -> (&Path, Option<&[String]>) {
        (&self.path, self.member_path())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ResolvedVirtualPath {
    ArchiveMember {
        outer_path: PathBuf,
        kind: ArchiveKind,
        member_path: Vec<String>,
    },
    InvalidMember {
        outer_path: PathBuf,
        raw_path: String,
    },
    NotVirtual,
}

/// Resolve a path that may contain virtual `archive!/member` segments.
///
/// Checks disk existence first before splitting right-to-left on `!/` so real
/// files or directories containing `!` are never misinterpreted as archive links.
pub(crate) fn resolve_virtual_archive_path(path: &Path) -> ResolvedVirtualPath {
    if path.exists() {
        return ResolvedVirtualPath::NotVirtual;
    }
    let Some(raw) = path.to_str() else {
        return ResolvedVirtualPath::NotVirtual;
    };
    if !raw.contains("!/") {
        return ResolvedVirtualPath::NotVirtual;
    }

    let split_indices: Vec<usize> = raw.match_indices("!/").map(|(idx, _)| idx).collect();
    for idx in split_indices.into_iter().rev() {
        let outer_str = &raw[..idx];
        let rest = &raw[idx + 2..];
        let outer_path = PathBuf::from(outer_str);
        if !outer_path.is_file() {
            continue;
        }
        let Some(kind) = ArchiveKind::from_path(&outer_path) else {
            return ResolvedVirtualPath::NotVirtual;
        };
        let mut member_path = Vec::new();
        for seg in rest.split("!/") {
            match normalize_archive_member(seg) {
                Some(norm) => member_path.push(norm),
                None => {
                    return ResolvedVirtualPath::InvalidMember {
                        outer_path,
                        raw_path: raw.to_owned(),
                    };
                }
            }
        }
        if member_path.is_empty() {
            return ResolvedVirtualPath::InvalidMember {
                outer_path,
                raw_path: raw.to_owned(),
            };
        }
        return ResolvedVirtualPath::ArchiveMember {
            outer_path,
            kind,
            member_path,
        };
    }

    ResolvedVirtualPath::NotVirtual
}

/// Validate that any virtual `archive!/member` paths in `paths` have safe, non-empty member segments.
pub(crate) fn validate_virtual_paths(paths: &[PathBuf]) -> Result<(), DripError> {
    for path in paths {
        if let ResolvedVirtualPath::InvalidMember { raw_path, .. } =
            resolve_virtual_archive_path(path)
        {
            return Err(DripError::InvalidArgument(format!(
                "invalid archive member path in '{raw_path}' (empty segment or '..' traversal is not allowed)"
            )));
        }
    }
    Ok(())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WalkWarning {
    pub path: PathBuf,
    pub code: Option<WarningCode>,
    pub message: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DiscoveredItem {
    Target(DiscoveredTarget),
    Warning(WalkWarning),
}

struct LocalStatsGuard {
    shared: Arc<Mutex<DiscoveryStats>>,
    local: DiscoveryStats,
}

impl LocalStatsGuard {
    fn new(shared: Arc<Mutex<DiscoveryStats>>) -> Self {
        Self {
            shared,
            local: DiscoveryStats::default(),
        }
    }
}

impl Drop for LocalStatsGuard {
    fn drop(&mut self) {
        if self.local.has_skips()
            && let Ok(mut guard) = self.shared.lock()
        {
            guard.merge_skips(&self.local);
        }
    }
}

fn format_exclusion_reason(fmt: Format, opts: &WalkOptions) -> Option<String> {
    if opts.exclude_types.contains(&fmt) {
        return Some(format!("file excluded by -T/--type-not ({})", fmt.id()));
    }
    if opts.no_text && fmt.is_text_format() {
        return Some("text file excluded by --no-text".to_owned());
    }
    if !opts.include_types.is_empty() && !opts.include_types.contains(&fmt) {
        let allowed: Vec<&str> = opts.include_types.iter().map(|f| f.id()).collect();
        return Some(format!(
            "file excluded by -t/--type filter (allowed: {})",
            allowed.join(", ")
        ));
    }
    None
}

fn io_error_warning(path: &Path, err: &std::io::Error) -> WalkWarning {
    let code = match err.kind() {
        ErrorKind::PermissionDenied => Some(WarningCode::PermissionDenied),
        ErrorKind::InvalidData | ErrorKind::UnexpectedEof => Some(WarningCode::Corrupt),
        _ => None,
    };
    WalkWarning {
        path: path.to_path_buf(),
        code,
        message: err.to_string(),
    }
}

fn extract_ignore_error(
    err: &ignore::Error,
    fallback: &Path,
) -> (PathBuf, Option<WarningCode>, String) {
    match err {
        ignore::Error::WithPath { path, err: inner } => {
            let (_, code, msg) = extract_ignore_error(inner, path);
            (path.clone(), code, msg)
        }
        ignore::Error::WithDepth { err: inner, .. } => extract_ignore_error(inner, fallback),
        ignore::Error::WithLineNumber { err: inner, .. } => extract_ignore_error(inner, fallback),
        ignore::Error::Io(io_err) => {
            let code = match io_err.kind() {
                ErrorKind::PermissionDenied => Some(WarningCode::PermissionDenied),
                ErrorKind::InvalidData | ErrorKind::UnexpectedEof => Some(WarningCode::Corrupt),
                _ => None,
            };
            (fallback.to_path_buf(), code, io_err.to_string())
        }
        ignore::Error::Partial(errs) => {
            if let Some(first) = errs.first() {
                extract_ignore_error(first, fallback)
            } else {
                (fallback.to_path_buf(), None, err.to_string())
            }
        }
        other => (fallback.to_path_buf(), None, other.to_string()),
    }
}

fn classify_target(
    path: &Path,
    opts: &WalkOptions,
    explicit_file: bool,
    size_bytes: u64,
    stats: &mut DiscoveryStats,
) -> Option<DiscoveredItem> {
    if explicit_file {
        match probe_path_format(path) {
            PathFormatProbe::IoError(err) => {
                return Some(DiscoveredItem::Warning(io_error_warning(path, &err)));
            }
            PathFormatProbe::Format(fmt) => {
                if let Some(reason) = format_exclusion_reason(fmt, opts) {
                    stats.skipped_by_filter += 1;
                    return Some(DiscoveredItem::Warning(WalkWarning {
                        path: path.to_path_buf(),
                        code: Some(WarningCode::ExcludedByFilter),
                        message: reason,
                    }));
                }
                return Some(DiscoveredItem::Target(DiscoveredTarget {
                    path: path.to_path_buf(),
                    kind: TargetKind::Data(fmt),
                    size_bytes,
                }));
            }
            PathFormatProbe::NetCdf3 => {
                stats.record_unsupported(".nc");
                return Some(DiscoveredItem::Warning(WalkWarning {
                    path: path.to_path_buf(),
                    code: Some(WarningCode::UnsupportedFormat),
                    message: "classic NetCDF-3 file is not supported (only NetCDF-4 / HDF5 .nc files are supported)".to_owned(),
                }));
            }
            PathFormatProbe::UnrecognizedDb => {
                stats.record_unsupported(".db");
                return Some(DiscoveredItem::Warning(WalkWarning {
                    path: path.to_path_buf(),
                    code: Some(WarningCode::UnsupportedFormat),
                    message: "unrecognized .db file (not SQLite or DuckDB)".to_owned(),
                }));
            }
            PathFormatProbe::Unknown => {
                if let Some(kind) = ArchiveKind::from_path(path) {
                    if opts.no_archives {
                        stats.skipped_by_filter += 1;
                        return Some(DiscoveredItem::Warning(WalkWarning {
                            path: path.to_path_buf(),
                            code: Some(WarningCode::ExcludedByFilter),
                            message: "archive skipped because archive traversal is disabled (--no-archives)".to_owned(),
                        }));
                    }
                    return Some(DiscoveredItem::Target(DiscoveredTarget {
                        path: path.to_path_buf(),
                        kind: TargetKind::Archive {
                            kind,
                            explicit_file: true,
                            member_path: None,
                        },
                        size_bytes,
                    }));
                }
                if let Some(ext) = unsupported_data_extension(path) {
                    stats.record_unsupported(ext);
                }
                return Some(DiscoveredItem::Warning(WalkWarning {
                    path: path.to_path_buf(),
                    code: Some(WarningCode::UnsupportedFormat),
                    message: "unsupported file format (run --type-list to see supported formats)"
                        .to_owned(),
                }));
            }
        }
    }

    // Directory walk: never warn on unrelated files or default-gated JSON.
    match probe_path_format(path) {
        PathFormatProbe::IoError(err) => {
            Some(DiscoveredItem::Warning(io_error_warning(path, &err)))
        }
        PathFormatProbe::Format(fmt) => {
            if format_exclusion_reason(fmt, opts).is_some() {
                stats.skipped_by_filter += 1;
                return None;
            }
            if opts.include_types.is_empty() && !fmt.default_enabled() {
                stats.skipped_opt_in_json += 1;
                return None;
            }
            Some(DiscoveredItem::Target(DiscoveredTarget {
                path: path.to_path_buf(),
                kind: TargetKind::Data(fmt),
                size_bytes,
            }))
        }
        PathFormatProbe::NetCdf3 => {
            stats.record_unsupported(".nc");
            None
        }
        PathFormatProbe::UnrecognizedDb => {
            stats.record_unsupported(".db");
            None
        }
        PathFormatProbe::Unknown => {
            if let Some(kind) = ArchiveKind::from_path(path) {
                if opts.no_archives {
                    stats.skipped_by_filter += 1;
                    return None;
                }
                if kind.is_compressed_container() && !opts.search_zip {
                    stats.skipped_compressed_archives += 1;
                    return Some(DiscoveredItem::Warning(WalkWarning {
                        path: path.to_path_buf(),
                        code: Some(WarningCode::CompressedArchiveSkipped),
                        message:
                            "compressed archive skipped; pass -z to search compressed archives"
                                .to_owned(),
                    }));
                }
                return Some(DiscoveredItem::Target(DiscoveredTarget {
                    path: path.to_path_buf(),
                    kind: TargetKind::Archive {
                        kind,
                        explicit_file: false,
                        member_path: None,
                    },
                    size_bytes,
                }));
            }
            if let Some(ext) = unsupported_data_extension(path) {
                stats.record_unsupported(ext);
            }
            None
        }
    }
}

/// Discover all supported data files, archive containers, and walk warnings under `paths`
/// in deterministic order, populating skip counters in `stats`.
pub(crate) fn discover_items_with_stats(
    paths: &[PathBuf],
    opts: &WalkOptions,
    stats: &mut DiscoveryStats,
) -> Vec<DiscoveredItem> {
    let mut targets = Vec::new();
    let mut warnings = Vec::new();

    for root in paths {
        if root.is_file() {
            let size_bytes = fs::metadata(root).map(|m| m.len()).unwrap_or(0);
            match classify_target(root, opts, true, size_bytes, stats) {
                Some(DiscoveredItem::Target(t)) => targets.push(t),
                Some(DiscoveredItem::Warning(w)) => warnings.push(w),
                None => {}
            }
            continue;
        }
        match resolve_virtual_archive_path(root) {
            ResolvedVirtualPath::ArchiveMember {
                outer_path,
                kind,
                member_path,
            } => {
                if opts.no_archives {
                    stats.skipped_by_filter += 1;
                    warnings.push(WalkWarning {
                        path: root.clone(),
                        code: Some(WarningCode::ExcludedByFilter),
                        message: "archive member skipped because archive traversal is disabled (--no-archives)".to_owned(),
                    });
                } else {
                    let size_bytes = fs::metadata(&outer_path).map(|m| m.len()).unwrap_or(0);
                    targets.push(DiscoveredTarget {
                        path: outer_path,
                        kind: TargetKind::Archive {
                            kind,
                            explicit_file: true,
                            member_path: Some(member_path),
                        },
                        size_bytes,
                    });
                }
                continue;
            }
            ResolvedVirtualPath::InvalidMember { .. } => continue,
            ResolvedVirtualPath::NotVirtual => {}
        }

        let mut builder = WalkBuilder::new(root);
        configure_walk_builder(&mut builder, root, opts);

        for result in builder.build() {
            match result {
                Ok(entry) => {
                    if entry.file_type().is_some_and(|ft| ft.is_file()) {
                        let size_bytes = entry.metadata().map(|m| m.len()).unwrap_or(0);
                        match classify_target(entry.path(), opts, false, size_bytes, stats) {
                            Some(DiscoveredItem::Target(t)) => targets.push(t),
                            Some(DiscoveredItem::Warning(w)) => warnings.push(w),
                            None => {}
                        }
                    }
                }
                Err(err) => {
                    let (path, code, message) = extract_ignore_error(&err, root);
                    warnings.push(WalkWarning {
                        path,
                        code,
                        message,
                    });
                }
            }
        }
    }

    targets.sort_by(|a, b| a.dedup_key().cmp(&b.dedup_key()));
    targets.dedup_by(|a, b| a.dedup_key() == b.dedup_key());
    warnings.sort_by(|a, b| a.path.cmp(&b.path).then_with(|| a.message.cmp(&b.message)));
    warnings.dedup();

    let mut out = Vec::with_capacity(targets.len() + warnings.len());
    out.extend(targets.into_iter().map(DiscoveredItem::Target));
    out.extend(warnings.into_iter().map(DiscoveredItem::Warning));
    out
}

/// Stream supported data files, archive containers, and walk warnings under `paths`,
/// merging skip counters into `stats` as each walker thread finishes.
pub(crate) fn discover_items_streaming_with_stats(
    paths: &[PathBuf],
    opts: &WalkOptions,
    walk_threads: usize,
    cancel: &Arc<AtomicBool>,
    tx: mpsc::SyncSender<DiscoveredItem>,
    stats: Arc<Mutex<DiscoveryStats>>,
) {
    if paths.is_empty() || cancel.load(Ordering::Relaxed) {
        return;
    }

    let mut dirs = Vec::new();
    {
        let mut root_stats = LocalStatsGuard::new(Arc::clone(&stats));
        for root in paths {
            if cancel.load(Ordering::Relaxed) {
                return;
            }
            if root.is_file() {
                let size_bytes = fs::metadata(root).map(|m| m.len()).unwrap_or(0);
                if let Some(item) =
                    classify_target(root, opts, true, size_bytes, &mut root_stats.local)
                    && tx.send(item).is_err()
                {
                    return;
                }
            } else {
                match resolve_virtual_archive_path(root) {
                    ResolvedVirtualPath::ArchiveMember {
                        outer_path,
                        kind,
                        member_path,
                    } => {
                        if opts.no_archives {
                            root_stats.local.skipped_by_filter += 1;
                            if tx
                                .send(DiscoveredItem::Warning(WalkWarning {
                                    path: root.clone(),
                                    code: Some(WarningCode::ExcludedByFilter),
                                    message: "archive member skipped because archive traversal is disabled (--no-archives)".to_owned(),
                                }))
                                .is_err()
                            {
                                return;
                            }
                        } else {
                            let size_bytes =
                                fs::metadata(&outer_path).map(|m| m.len()).unwrap_or(0);
                            if tx
                                .send(DiscoveredItem::Target(DiscoveredTarget {
                                    path: outer_path,
                                    kind: TargetKind::Archive {
                                        kind,
                                        explicit_file: true,
                                        member_path: Some(member_path),
                                    },
                                    size_bytes,
                                }))
                                .is_err()
                            {
                                return;
                            }
                        }
                    }
                    ResolvedVirtualPath::InvalidMember { .. } => {}
                    ResolvedVirtualPath::NotVirtual => {
                        dirs.push(root);
                    }
                }
            }
        }
    }

    if dirs.is_empty() || cancel.load(Ordering::Relaxed) {
        return;
    }

    let has_globs = !opts.globs.is_empty() || !opts.iglobs.is_empty();
    let dir_groups: Vec<Vec<&PathBuf>> = if has_globs && dirs.len() > 1 {
        dirs.into_iter().map(|d| vec![d]).collect()
    } else {
        vec![dirs]
    };

    for group in dir_groups {
        if cancel.load(Ordering::Relaxed) {
            return;
        }
        let mut builder = WalkBuilder::new(group[0]);
        for dir in &group[1..] {
            builder.add(dir);
        }
        configure_walk_builder(&mut builder, group[0], opts);
        builder.threads(walk_threads.clamp(1, 4));
        let opts = opts.clone();
        let fallback_root = group[0].clone();

        builder.build_parallel().run(|| {
            let tx = tx.clone();
            let cancel = Arc::clone(cancel);
            let opts = opts.clone();
            let fallback_root = fallback_root.clone();
            let mut local_stats = LocalStatsGuard::new(Arc::clone(&stats));
            Box::new(move |result| {
                if cancel.load(Ordering::Relaxed) {
                    return WalkState::Quit;
                }
                match result {
                    Ok(entry) => {
                        if entry.file_type().is_some_and(|ft| ft.is_file()) {
                            let size_bytes = entry.metadata().map(|m| m.len()).unwrap_or(0);
                            if let Some(item) = classify_target(
                                entry.path(),
                                &opts,
                                false,
                                size_bytes,
                                &mut local_stats.local,
                            ) && tx.send(item).is_err()
                            {
                                return WalkState::Quit;
                            }
                        }
                    }
                    Err(err) => {
                        let (path, code, message) = extract_ignore_error(&err, &fallback_root);
                        if tx
                            .send(DiscoveredItem::Warning(WalkWarning {
                                path,
                                code,
                                message,
                            }))
                            .is_err()
                        {
                            return WalkState::Quit;
                        }
                    }
                }
                WalkState::Continue
            })
        });
    }
}

/// A discovered structured data file with format and size metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredFile {
    pub path: PathBuf,
    pub format: Format,
    pub size_bytes: u64,
}

fn configure_walk_builder(builder: &mut WalkBuilder, root: &Path, opts: &WalkOptions) {
    builder
        .git_ignore(opts.respect_gitignore)
        .git_global(opts.respect_gitignore)
        .git_exclude(opts.respect_gitignore)
        .ignore(opts.respect_gitignore)
        .hidden(!opts.hidden)
        .follow_links(opts.follow_links)
        .max_depth(opts.max_depth);
    if opts.hidden {
        builder.filter_entry(|entry| {
            !(entry.depth() > 0
                && entry.file_type().is_some_and(|ft| ft.is_dir())
                && entry.file_name() == ".git")
        });
    }
    if let Ok(Some(overrides)) = build_overrides(root, opts) {
        builder.overrides(overrides);
    }
}

/// Discover all supported data files under `paths` in deterministic order.
pub fn discover_files(paths: &[PathBuf], opts: &WalkOptions) -> Vec<(PathBuf, Format)> {
    let mut results = Vec::new();

    for root in paths {
        if root.is_file() {
            if let Some(format) = accepted_format(root, opts) {
                results.push((root.clone(), format));
            }
            continue;
        }

        let mut builder = WalkBuilder::new(root);
        configure_walk_builder(&mut builder, root, opts);

        for entry in builder.build().flatten() {
            if entry.file_type().is_some_and(|ft| ft.is_file())
                && let Some(format) = accepted_format(entry.path(), opts)
            {
                results.push((entry.into_path(), format));
            }
        }
    }

    results.sort_by(|a, b| a.0.cmp(&b.0));
    results.dedup_by(|a, b| a.0 == b.0);
    results
}

/// Stream supported data files discovered under `paths` using parallel traversal.
///
/// Stops promptly if `cancel` is set or if the receiver drops `tx`.
pub fn discover_files_streaming(
    paths: &[PathBuf],
    opts: &WalkOptions,
    walk_threads: usize,
    cancel: &Arc<AtomicBool>,
    tx: mpsc::SyncSender<DiscoveredFile>,
) {
    if paths.is_empty() || cancel.load(Ordering::Relaxed) {
        return;
    }

    let mut dirs = Vec::new();
    for root in paths {
        if cancel.load(Ordering::Relaxed) {
            return;
        }
        if root.is_file() {
            if let Some(format) = accepted_format(root, opts) {
                let size_bytes = fs::metadata(root).map(|m| m.len()).unwrap_or(0);
                if tx
                    .send(DiscoveredFile {
                        path: root.clone(),
                        format,
                        size_bytes,
                    })
                    .is_err()
                {
                    return;
                }
            }
        } else {
            dirs.push(root);
        }
    }

    if dirs.is_empty() || cancel.load(Ordering::Relaxed) {
        return;
    }

    let mut builder = WalkBuilder::new(dirs[0]);
    for dir in &dirs[1..] {
        builder.add(dir);
    }
    configure_walk_builder(&mut builder, dirs[0], opts);
    builder.threads(walk_threads.clamp(1, 4));
    let opts = opts.clone();

    builder.build_parallel().run(|| {
        let tx = tx.clone();
        let cancel = Arc::clone(cancel);
        let opts = opts.clone();
        Box::new(move |result| {
            if cancel.load(Ordering::Relaxed) {
                return WalkState::Quit;
            }
            let Ok(entry) = result else {
                return WalkState::Continue;
            };
            if entry.file_type().is_some_and(|ft| ft.is_file())
                && let Some(format) = accepted_format(entry.path(), &opts)
            {
                let size_bytes = entry.metadata().map(|m| m.len()).unwrap_or(0);
                if tx
                    .send(DiscoveredFile {
                        path: entry.into_path(),
                        format,
                        size_bytes,
                    })
                    .is_err()
                {
                    return WalkState::Quit;
                }
            }
            WalkState::Continue
        })
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_virtual_archive_paths_with_disk_first_precedence() {
        let dir = tempfile::tempdir().unwrap();

        // Real directory named `dir!` containing a real file `data.csv` and an archive `bundle.zip`
        let bang_dir = dir.path().join("dir!");
        fs::create_dir(&bang_dir).unwrap();
        let real_csv = bang_dir.join("data.csv");
        fs::write(&real_csv, "a,b\n1,2\n").unwrap();
        let real_zip = bang_dir.join("bundle.zip");
        fs::write(&real_zip, b"PK\x05\x06\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0\0").unwrap();
        let plain_file = dir.path().join("notes.txt");
        fs::write(&plain_file, "hello").unwrap();

        // Disk-first: existing real file with `!/` in its path is NOT virtual
        assert_eq!(
            resolve_virtual_archive_path(&real_csv),
            ResolvedVirtualPath::NotVirtual
        );

        // Existing directory `dir!` containing `bundle.zip` with virtual member
        let nested_in_bang = PathBuf::from(format!("{}/bundle.zip!/sub/a.csv", bang_dir.display()));
        assert_eq!(
            resolve_virtual_archive_path(&nested_in_bang),
            ResolvedVirtualPath::ArchiveMember {
                outer_path: real_zip.clone(),
                kind: ArchiveKind::Zip,
                member_path: vec!["sub/a.csv".to_owned()],
            }
        );

        // Nested archive chain + backslash & ./ normalization
        let nested_chain = PathBuf::from(format!(
            "{}!/./inner.zip!/dir\\table.parquet",
            real_zip.display()
        ));
        assert_eq!(
            resolve_virtual_archive_path(&nested_chain),
            ResolvedVirtualPath::ArchiveMember {
                outer_path: real_zip.clone(),
                kind: ArchiveKind::Zip,
                member_path: vec!["inner.zip".to_owned(), "dir/table.parquet".to_owned()],
            }
        );

        // Non-archive outer file stays NotVirtual
        let not_archive = PathBuf::from(format!("{}!/inner.csv", plain_file.display()));
        assert_eq!(
            resolve_virtual_archive_path(&not_archive),
            ResolvedVirtualPath::NotVirtual
        );

        // Invalid empty or `..` traversal member segments are rejected
        for bad in [
            format!("{}!/", real_zip.display()),
            format!("{}!/../escape.csv", real_zip.display()),
            format!("{}!/inner.zip!/../escape.csv", real_zip.display()),
            format!("{}!/inner.zip!/", real_zip.display()),
        ] {
            let p = PathBuf::from(&bad);
            assert!(
                matches!(
                    resolve_virtual_archive_path(&p),
                    ResolvedVirtualPath::InvalidMember { .. }
                ),
                "expected InvalidMember for {bad}"
            );
            assert!(validate_virtual_paths(&[p]).is_err());
        }
    }

    #[test]
    fn validate_explicit_paths_handles_existing_missing_and_virtual() {
        let dir = tempfile::tempdir().unwrap();
        let plain = dir.path().join("ok.csv");
        let zip_path = dir.path().join("arc.zip");
        fs::write(&plain, "a\n1\n").unwrap();
        fs::write(&zip_path, b"").unwrap();

        assert!(validate_explicit_paths(&[plain]).is_ok());

        let virtual_path = PathBuf::from(format!("{}!/data.csv", zip_path.display()));
        assert!(validate_explicit_paths(&[virtual_path]).is_ok());

        let missing = dir.path().join("does_not_exist.csv");
        let err = validate_explicit_paths(&[missing]).expect_err("missing path must fail");
        match err {
            DripError::Io(io_err) => assert_eq!(io_err.kind(), std::io::ErrorKind::NotFound),
            other => panic!("expected DripError::Io(NotFound), got {other:?}"),
        }
    }
}
