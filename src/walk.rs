//! Directory traversal powered by `ignore::WalkBuilder`.
//!
//! By design, `dripgrep` does **not** respect `.gitignore` rules by default,
//! because datasets are commonly gitignored. Set `respect_gitignore: true` to
//! opt in.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc;

use ignore::{WalkBuilder, WalkState};

use crate::error::DripError;
use crate::format::container::normalize_archive_member;
use crate::model::{ArchiveKind, Format};

/// Options controlling recursive file discovery.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct WalkOptions {
    pub respect_gitignore: bool,
    pub follow_links: bool,
    pub max_depth: Option<usize>,
    pub no_text: bool,
    pub search_zip: bool,
    pub no_archives: bool,
    pub include_types: Vec<Format>,
    pub exclude_types: Vec<Format>,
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

fn accepted_target(path: &Path, opts: &WalkOptions, explicit_file: bool) -> Option<TargetKind> {
    if let Some(fmt) = accepted_format(path, opts) {
        return Some(TargetKind::Data(fmt));
    }
    if !opts.no_archives
        && let Some(kind) = ArchiveKind::from_path(path)
        && (!kind.is_compressed_container() || opts.search_zip || explicit_file)
    {
        return Some(TargetKind::Archive {
            kind,
            explicit_file,
            member_path: None,
        });
    }
    None
}

/// A discovered structured data file with format and size metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscoveredFile {
    pub path: PathBuf,
    pub format: Format,
    pub size_bytes: u64,
}

fn configure_walk_builder(builder: &mut WalkBuilder, opts: &WalkOptions) {
    builder
        .git_ignore(opts.respect_gitignore)
        .git_global(opts.respect_gitignore)
        .git_exclude(opts.respect_gitignore)
        .ignore(opts.respect_gitignore)
        .follow_links(opts.follow_links)
        .max_depth(opts.max_depth);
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
        configure_walk_builder(&mut builder, opts);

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
    configure_walk_builder(&mut builder, opts);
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

/// Discover all supported data files and archive containers under `paths` in deterministic order.
pub(crate) fn discover_targets(paths: &[PathBuf], opts: &WalkOptions) -> Vec<DiscoveredTarget> {
    let mut results = Vec::new();

    for root in paths {
        if root.is_file() {
            if let Some(kind) = accepted_target(root, opts, true) {
                let size_bytes = fs::metadata(root).map(|m| m.len()).unwrap_or(0);
                results.push(DiscoveredTarget {
                    path: root.clone(),
                    kind,
                    size_bytes,
                });
            }
            continue;
        }
        match resolve_virtual_archive_path(root) {
            ResolvedVirtualPath::ArchiveMember {
                outer_path,
                kind,
                member_path,
            } => {
                if !opts.no_archives {
                    let size_bytes = fs::metadata(&outer_path).map(|m| m.len()).unwrap_or(0);
                    results.push(DiscoveredTarget {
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
        configure_walk_builder(&mut builder, opts);

        for entry in builder.build().flatten() {
            if entry.file_type().is_some_and(|ft| ft.is_file())
                && let Some(kind) = accepted_target(entry.path(), opts, false)
            {
                let size_bytes = entry.metadata().map(|m| m.len()).unwrap_or(0);
                results.push(DiscoveredTarget {
                    path: entry.into_path(),
                    kind,
                    size_bytes,
                });
            }
        }
    }

    results.sort_by(|a, b| a.dedup_key().cmp(&b.dedup_key()));
    results.dedup_by(|a, b| a.dedup_key() == b.dedup_key());
    results
}

/// Stream supported data files and archive containers discovered under `paths`.
pub(crate) fn discover_targets_streaming(
    paths: &[PathBuf],
    opts: &WalkOptions,
    walk_threads: usize,
    cancel: &Arc<AtomicBool>,
    tx: mpsc::SyncSender<DiscoveredTarget>,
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
            if let Some(kind) = accepted_target(root, opts, true) {
                let size_bytes = fs::metadata(root).map(|m| m.len()).unwrap_or(0);
                if tx
                    .send(DiscoveredTarget {
                        path: root.clone(),
                        kind,
                        size_bytes,
                    })
                    .is_err()
                {
                    return;
                }
            }
        } else {
            match resolve_virtual_archive_path(root) {
                ResolvedVirtualPath::ArchiveMember {
                    outer_path,
                    kind,
                    member_path,
                } => {
                    if !opts.no_archives {
                        let size_bytes = fs::metadata(&outer_path).map(|m| m.len()).unwrap_or(0);
                        if tx
                            .send(DiscoveredTarget {
                                path: outer_path,
                                kind: TargetKind::Archive {
                                    kind,
                                    explicit_file: true,
                                    member_path: Some(member_path),
                                },
                                size_bytes,
                            })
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

    if dirs.is_empty() || cancel.load(Ordering::Relaxed) {
        return;
    }

    let mut builder = WalkBuilder::new(dirs[0]);
    for dir in &dirs[1..] {
        builder.add(dir);
    }
    configure_walk_builder(&mut builder, opts);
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
                && let Some(kind) = accepted_target(entry.path(), &opts, false)
            {
                let size_bytes = entry.metadata().map(|m| m.len()).unwrap_or(0);
                if tx
                    .send(DiscoveredTarget {
                        path: entry.into_path(),
                        kind,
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
}
