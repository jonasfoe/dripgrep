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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TargetKind {
    Data(Format),
    Archive {
        kind: ArchiveKind,
        explicit_file: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DiscoveredTarget {
    pub path: PathBuf,
    pub kind: TargetKind,
    pub size_bytes: u64,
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

    results.sort_by(|a, b| a.path.cmp(&b.path));
    results.dedup_by(|a, b| a.path == b.path);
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
