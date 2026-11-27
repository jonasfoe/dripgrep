//! Directory traversal powered by `ignore::WalkBuilder`.
//!
//! By design, `dripgrep` does **not** respect `.gitignore` rules by default,
//! because datasets are commonly gitignored. Set `respect_gitignore: true` to
//! opt in.

use std::path::PathBuf;

use ignore::WalkBuilder;

use crate::model::Format;

/// Options controlling recursive file discovery.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct WalkOptions {
    pub respect_gitignore: bool,
    pub follow_links: bool,
    pub max_depth: Option<usize>,
}

/// Discover all supported data files under `paths` in deterministic order.
pub fn discover_files(paths: &[PathBuf], opts: &WalkOptions) -> Vec<(PathBuf, Format)> {
    let mut results = Vec::new();

    for root in paths {
        if root.is_file() {
            if let Some(format) = Format::from_path(root) {
                results.push((root.clone(), format));
            }
            continue;
        }

        let mut builder = WalkBuilder::new(root);
        builder
            .git_ignore(opts.respect_gitignore)
            .git_global(opts.respect_gitignore)
            .git_exclude(opts.respect_gitignore)
            .ignore(opts.respect_gitignore)
            .follow_links(opts.follow_links)
            .max_depth(opts.max_depth);

        for entry in builder.build().flatten() {
            if entry.file_type().is_some_and(|ft| ft.is_file())
                && let Some(format) = Format::from_path(entry.path())
            {
                results.push((entry.into_path(), format));
            }
        }
    }

    results.sort_by(|a, b| a.0.cmp(&b.0));
    results.dedup_by(|a, b| a.0 == b.0);
    results
}
