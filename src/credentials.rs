//! Archive-ready credential resolution for password-protected files and containers.
//!
//! Supports `<glob>:<password>` and fallback `<password>` rules via `--password`,
//! `--password-file`, `DRIPGREP_PASSWORD_FILE` / `DRIPGREP_PASSWORDS`, and opt-in
//! `--try-default-passwords`, with secret redaction in `Debug` output and a per-file
//! KDF attempt cap.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use globset::{GlobBuilder, GlobMatcher};

use crate::error::DripError;

/// Conservative built-in default passwords tried only when `--try-default-passwords` is enabled.
pub const DEFAULT_PASSWORDS: &[&str] = &["VelvetSweatshop", "", "password", "1234", "123456"];

/// Maximum number of candidate passwords attempted per encrypted file/member (KDF stall guard).
pub const DEFAULT_MAX_PASSWORD_ATTEMPTS: usize = 16;

/// Target descriptor passed to [`PasswordStore::candidates`].
#[derive(Debug, Clone, Copy)]
pub struct CredentialTarget<'a> {
    pub path: &'a Path,
    pub archive_path: &'a [String],
}

impl<'a> CredentialTarget<'a> {
    /// Construct a credential target for a regular file on disk.
    pub fn file(path: &'a Path) -> Self {
        Self {
            path,
            archive_path: &[],
        }
    }

    /// Construct a credential target for a file or member (with empty `archive_path` for top-level files).
    pub fn archive_member(path: &'a Path, archive_path: &'a [String]) -> Self {
        Self { path, archive_path }
    }
}

/// Configuration for password rules, password files, environment lookup, and defaults.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct PasswordConfig {
    /// Raw `<glob>:<password>` or `<password>` rules (e.g. from `--password`).
    pub rules: Vec<String>,
    /// Paths to password rule files (one rule per line, `#` comments ignored).
    pub files: Vec<PathBuf>,
    /// Try [`DEFAULT_PASSWORDS`] after user-supplied rules.
    pub try_default_passwords: bool,
    /// Also read `DRIPGREP_PASSWORD_FILE` and `DRIPGREP_PASSWORDS` from process environment.
    pub read_env: bool,
}

impl fmt::Debug for PasswordConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PasswordConfig")
            .field("rules", &format!("[REDACTED; {} rules]", self.rules.len()))
            .field("files", &self.files)
            .field("try_default_passwords", &self.try_default_passwords)
            .field("read_env", &self.read_env)
            .finish()
    }
}

enum ParsedRule {
    Glob {
        matcher: GlobMatcher,
        password: String,
        has_archive_sep: bool,
    },
    GlobalFallback(String),
}

/// Parse a `<glob>:<password>` or bare `<password>` rule.
///
/// Splits on the first unescaped `:`, treating `\:` as a literal `:` and preserving
/// Windows drive prefixes (`C:\...` / `C:/...`). A `lhs` of `*` or a rule with no
/// unescaped `:` becomes a global fallback password.
fn parse_password_rule(raw: &str) -> Result<ParsedRule, DripError> {
    let bytes = raw.as_bytes();
    let mut lhs = String::with_capacity(raw.len());
    let mut i = 0usize;

    while i < bytes.len() {
        // Preserve Windows drive colon (e.g., `C:\finance\*.xlsx:pw`).
        if i == 1
            && bytes.len() >= 3
            && bytes[0].is_ascii_alphabetic()
            && bytes[1] == b':'
            && matches!(bytes[2], b'/' | b'\\')
        {
            lhs.push(':');
            i += 1;
            continue;
        }

        if raw[i..].starts_with("\\:") {
            lhs.push(':');
            i += 2;
            continue;
        }

        if bytes[i] == b':' {
            let password = raw[i + 1..].to_owned();
            let norm_glob = lhs.replace('\\', "/");
            if norm_glob == "*" {
                return Ok(ParsedRule::GlobalFallback(password));
            }
            let has_archive_sep = norm_glob.contains("!/");
            let matcher = GlobBuilder::new(&norm_glob).build()?.compile_matcher();
            return Ok(ParsedRule::Glob {
                matcher,
                password,
                has_archive_sep,
            });
        }

        let ch = raw[i..].chars().next().expect("valid UTF-8 char boundary");
        lhs.push(ch);
        i += ch.len_utf8();
    }

    Ok(ParsedRule::GlobalFallback(lhs))
}

fn load_rules_from_text(text: &str, out: &mut Vec<String>) {
    for raw_line in text.lines() {
        let line = raw_line.strip_suffix('\r').unwrap_or(raw_line);
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        out.push(line.to_owned());
    }
}

struct GlobRule {
    matcher: GlobMatcher,
    password: String,
    has_archive_sep: bool,
}

/// Compiled, thread-safe password resolver with per-archive password caching and secret redaction.
pub struct PasswordStore {
    glob_rules: Vec<GlobRule>,
    global_fallbacks: Vec<String>,
    try_default_passwords: bool,
    max_attempts: usize,
    archive_cache: Mutex<HashMap<(PathBuf, Vec<String>), String>>,
}

impl fmt::Debug for PasswordStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let cached_count = self.archive_cache.lock().map(|g| g.len()).unwrap_or(0);
        f.debug_struct("PasswordStore")
            .field(
                "glob_rules",
                &format!("[REDACTED; {} rules]", self.glob_rules.len()),
            )
            .field(
                "global_fallbacks",
                &format!("[REDACTED; {} entries]", self.global_fallbacks.len()),
            )
            .field("try_default_passwords", &self.try_default_passwords)
            .field("max_attempts", &self.max_attempts)
            .field("archive_cache_entries", &cached_count)
            .finish()
    }
}

impl PasswordStore {
    /// Compile rules from `config`, loading `--password-file` entries and (when enabled) env vars.
    pub fn from_config(config: &PasswordConfig) -> Result<Self, DripError> {
        let mut raw_rules = Vec::with_capacity(config.rules.len());
        raw_rules.extend(config.rules.iter().cloned());

        for file_path in &config.files {
            let content = fs::read_to_string(file_path)?;
            load_rules_from_text(&content, &mut raw_rules);
        }

        if config.read_env {
            if let Ok(env_file) = std::env::var("DRIPGREP_PASSWORD_FILE") {
                let trimmed = env_file.trim();
                if !trimmed.is_empty() {
                    let content = fs::read_to_string(trimmed)?;
                    load_rules_from_text(&content, &mut raw_rules);
                }
            }
            if let Ok(env_rules) = std::env::var("DRIPGREP_PASSWORDS")
                && !env_rules.is_empty()
            {
                load_rules_from_text(&env_rules, &mut raw_rules);
            }
        }

        let mut glob_rules = Vec::new();
        let mut global_fallbacks = Vec::new();

        for raw in &raw_rules {
            match parse_password_rule(raw)? {
                ParsedRule::Glob {
                    matcher,
                    password,
                    has_archive_sep,
                } => glob_rules.push(GlobRule {
                    matcher,
                    password,
                    has_archive_sep,
                }),
                ParsedRule::GlobalFallback(pw) => global_fallbacks.push(pw),
            }
        }

        Ok(Self {
            glob_rules,
            global_fallbacks,
            try_default_passwords: config.try_default_passwords,
            max_attempts: DEFAULT_MAX_PASSWORD_ATTEMPTS,
            archive_cache: Mutex::new(HashMap::new()),
        })
    }

    /// Return an empty store with no configured passwords and defaults disabled.
    pub fn empty() -> Self {
        Self {
            glob_rules: Vec::new(),
            global_fallbacks: Vec::new(),
            try_default_passwords: false,
            max_attempts: DEFAULT_MAX_PASSWORD_ATTEMPTS,
            archive_cache: Mutex::new(HashMap::new()),
        }
    }

    /// Return `true` if no rules, fallbacks, or default passwords are configured.
    pub fn is_empty(&self) -> bool {
        self.glob_rules.is_empty()
            && self.global_fallbacks.is_empty()
            && !self.try_default_passwords
    }

    /// Cache a working password for `archive_path` (at nested `chain`) in memory for the current run.
    pub fn cache_archive_password(&self, archive_path: &Path, chain: &[String], password: &str) {
        if let Ok(mut guard) = self.archive_cache.lock() {
            guard.insert(
                (archive_path.to_path_buf(), chain.to_vec()),
                password.to_owned(),
            );
        }
    }

    /// Retrieve a previously cached working password for `archive_path` (at nested `chain`), if any.
    pub fn cached_archive_password(&self, archive_path: &Path, chain: &[String]) -> Option<String> {
        self.archive_cache.lock().ok().and_then(|guard| {
            guard
                .get(&(archive_path.to_path_buf(), chain.to_vec()))
                .cloned()
        })
    }

    /// Resolve ordered, deduplicated candidate passwords for `target`, capped by `max_attempts`.
    pub fn candidates(&self, target: CredentialTarget<'_>) -> Vec<String> {
        let mut out = Vec::new();
        let mut seen = HashSet::new();
        let cap = self.max_attempts;
        if cap == 0 {
            return out;
        }

        let mut push_candidate = |pw: &str| -> bool {
            if out.len() >= cap {
                return false;
            }
            if seen.insert(pw.to_owned()) {
                out.push(pw.to_owned());
            }
            out.len() < cap
        };

        let norm_path = target.path.to_string_lossy().replace('\\', "/");
        let basename = target
            .path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned());

        if target.archive_path.is_empty() {
            if let Some(cached) = self.cached_archive_password(target.path, &[])
                && !push_candidate(&cached)
            {
                return out;
            }

            for rule in &self.glob_rules {
                if rule.has_archive_sep {
                    continue;
                }
                let matched = rule.matcher.is_match(&norm_path)
                    || basename
                        .as_deref()
                        .is_some_and(|b| rule.matcher.is_match(b));
                if matched && !push_candidate(&rule.password) {
                    return out;
                }
            }
        } else {
            let joined_members = target.archive_path.join("!/");
            let full_display = format!("{norm_path}!/{joined_members}");
            let base_display = basename
                .as_deref()
                .map(|b| format!("{b}!/{joined_members}"));

            // Tier 1a: explicit `archive!/member` rules beat generic member rules regardless of rule order
            for rule in &self.glob_rules {
                if !rule.has_archive_sep {
                    continue;
                }
                let matched = rule.matcher.is_match(&full_display)
                    || base_display
                        .as_deref()
                        .is_some_and(|b| rule.matcher.is_match(b));
                if matched && !push_candidate(&rule.password) {
                    return out;
                }
            }

            // Tier 1b: rules matching inner member path or inner filename
            let last_member = target.archive_path.last().map(String::as_str);
            let inner_basename = last_member
                .and_then(|m| Path::new(m).file_name())
                .map(|n| n.to_string_lossy().into_owned());
            for rule in &self.glob_rules {
                if rule.has_archive_sep {
                    continue;
                }
                let matched = rule.matcher.is_match(&joined_members)
                    || last_member.is_some_and(|m| rule.matcher.is_match(m))
                    || inner_basename
                        .as_deref()
                        .is_some_and(|b| rule.matcher.is_match(b));
                if matched && !push_candidate(&rule.password) {
                    return out;
                }
            }

            // Tier 2a: cached working password of the enclosing archive chain (innermost to outer)
            for depth in (0..target.archive_path.len()).rev() {
                if let Some(cached) =
                    self.cached_archive_password(target.path, &target.archive_path[..depth])
                    && !push_candidate(&cached)
                {
                    return out;
                }
            }

            // Tier 2b: rules matching an enclosing archive path/basename
            for depth in (1..target.archive_path.len()).rev() {
                let prefix = target.archive_path[..depth].join("!/");
                let enc_full = format!("{norm_path}!/{prefix}");
                let enc_base = basename.as_deref().map(|b| format!("{b}!/{prefix}"));
                for rule in &self.glob_rules {
                    if !rule.has_archive_sep {
                        continue;
                    }
                    let matched = rule.matcher.is_match(&enc_full)
                        || enc_base
                            .as_deref()
                            .is_some_and(|b| rule.matcher.is_match(b));
                    if matched && !push_candidate(&rule.password) {
                        return out;
                    }
                }
            }
            for rule in &self.glob_rules {
                if rule.has_archive_sep {
                    continue;
                }
                let matched = rule.matcher.is_match(&norm_path)
                    || basename
                        .as_deref()
                        .is_some_and(|b| rule.matcher.is_match(b));
                if matched && !push_candidate(&rule.password) {
                    return out;
                }
            }
        }

        // Tier 3: global fallback passwords
        for pw in &self.global_fallbacks {
            if !push_candidate(pw) {
                return out;
            }
        }

        // Tier 4: opt-in built-in default passwords
        if self.try_default_passwords {
            for &pw in DEFAULT_PASSWORDS {
                if !push_candidate(pw) {
                    return out;
                }
            }
        }

        out
    }
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use tempfile::NamedTempFile;

    use super::*;

    #[test]
    fn parses_glob_colons_windows_paths_escaped_colons_and_fallbacks() {
        let mut pw_file = NamedTempFile::new().unwrap();
        writeln!(pw_file, "# comment line").unwrap();
        writeln!(pw_file, "   ").unwrap();
        writeln!(pw_file, "finance/*.xlsx:hunter2").unwrap();
        writeln!(pw_file, "*secret*.duckdb:pass:with:colons").unwrap();
        writeln!(pw_file, r"C:\finance\*.xlsx:win_pw").unwrap();
        writeln!(pw_file, r"weird\:name.xlsx:esc_pw").unwrap();
        writeln!(pw_file, r"*:star_fallback").unwrap();
        writeln!(pw_file, "bare_fallback").unwrap();
        writeln!(pw_file, r"bare\:with_colon").unwrap();
        pw_file.flush().unwrap();

        let cfg = PasswordConfig {
            rules: vec!["cli_only.xlsx:cli_pw".to_owned()],
            files: vec![pw_file.path().to_path_buf()],
            try_default_passwords: true,
            read_env: false,
        };
        let store = PasswordStore::from_config(&cfg).unwrap();

        // Debug output must never leak any password
        let dbg_cfg = format!("{cfg:?}");
        let dbg_store = format!("{store:?}");
        for secret in [
            "hunter2",
            "pass:with:colons",
            "win_pw",
            "esc_pw",
            "star_fallback",
            "bare_fallback",
            "bare:with_colon",
            "cli_pw",
        ] {
            assert!(!dbg_cfg.contains(secret), "leaked secret in cfg Debug");
            assert!(!dbg_store.contains(secret), "leaked secret in store Debug");
        }

        // Colons in password preserved
        assert_eq!(
            store.candidates(CredentialTarget::file(Path::new("db/my_secret.duckdb"))),
            vec![
                "pass:with:colons",
                "star_fallback",
                "bare_fallback",
                "bare:with_colon",
                "VelvetSweatshop",
                "",
                "password",
                "1234",
                "123456",
            ]
        );

        // Windows drive path rule matches normalized path
        assert_eq!(
            store.candidates(CredentialTarget::file(Path::new(r"C:\finance\q4.xlsx")))[0],
            "win_pw"
        );

        // Escaped colon in glob matches literal colon filename
        assert_eq!(
            store.candidates(CredentialTarget::file(Path::new("weird:name.xlsx")))[0],
            "esc_pw"
        );
    }

    #[test]
    fn resolves_archive_member_precedence_and_caps_attempts() {
        let mut rules = vec![
            "*.xlsx:generic_member_pw".to_owned(),
            "backups/*.zip:zip_pw".to_owned(),
            "payroll.xlsx:member_pw".to_owned(),
            // Appears AFTER generic *.xlsx, yet still wins Tier 1a because it contains `!/`
            "backups/*.zip!/*.xlsx:arch_member_pw".to_owned(),
            "*:global_pw".to_owned(),
        ];
        for i in 0..20 {
            rules.push(format!("extra_{i}"));
        }

        let store = PasswordStore::from_config(&PasswordConfig {
            rules,
            files: Vec::new(),
            try_default_passwords: true,
            read_env: false,
        })
        .unwrap();

        // Simulate having already unlocked the enclosing archive
        store.cache_archive_password(Path::new("backups/q4.zip"), &[], "zip_pw");

        // Top-level archive lookup uses cached archive password first without duplicates
        let archive_cands = store.candidates(CredentialTarget::file(Path::new("backups/q4.zip")));
        assert_eq!(archive_cands.len(), DEFAULT_MAX_PASSWORD_ATTEMPTS);
        assert_eq!(&archive_cands[..2], &["zip_pw", "global_pw"]);

        // Archive member lookup follows: archive!/member -> member rules -> cached archive pw -> global -> extra fallbacks (capped at 16)
        let member = vec!["hr/payroll.xlsx".to_owned()];
        let member_cands = store.candidates(CredentialTarget::archive_member(
            Path::new("backups/q4.zip"),
            &member,
        ));
        assert_eq!(member_cands.len(), DEFAULT_MAX_PASSWORD_ATTEMPTS);
        assert_eq!(
            &member_cands[..5],
            &[
                "arch_member_pw",
                "generic_member_pw",
                "member_pw",
                "zip_pw",
                "global_pw",
            ]
        );
    }

    #[test]
    fn invalid_glob_fails_without_exposing_password() {
        let err = PasswordStore::from_config(&PasswordConfig {
            rules: vec!["[unclosed:super_secret_pw".to_owned()],
            ..Default::default()
        })
        .unwrap_err();
        assert!(!err.to_string().contains("super_secret_pw"));
    }

    #[test]
    fn archive_member_fallback_and_nested_cache_isolation() {
        let store = PasswordStore::from_config(&PasswordConfig {
            rules: vec![
                "outer.zip:outer_pw".to_owned(),
                "outer.zip!/inner.zip:inner_pw".to_owned(),
            ],
            files: Vec::new(),
            try_default_passwords: false,
            read_env: false,
        })
        .unwrap();

        let inner_chain = vec!["inner.zip".to_owned()];
        let sibling_chain = vec!["sibling.zip".to_owned()];
        let deep_member = vec!["inner.zip".to_owned(), "data.csv".to_owned()];
        let sibling_member = vec!["sibling.zip".to_owned(), "data.csv".to_owned()];

        store.cache_archive_password(Path::new("dir/outer.zip"), &inner_chain, "cached_inner");

        let deep_cands = store.candidates(CredentialTarget::archive_member(
            Path::new("dir/outer.zip"),
            &deep_member,
        ));
        assert_eq!(deep_cands, vec!["cached_inner", "inner_pw", "outer_pw"]);

        let sib_cands = store.candidates(CredentialTarget::archive_member(
            Path::new("dir/outer.zip"),
            &sibling_member,
        ));
        assert!(!sib_cands.contains(&"cached_inner".to_owned()));
        assert!(!sib_cands.contains(&"inner_pw".to_owned()));
        assert_eq!(sib_cands, vec!["outer_pw"]);

        let outer_cands = store.candidates(CredentialTarget::file(Path::new("dir/outer.zip")));
        assert_eq!(outer_cands, vec!["outer_pw"]);

        assert_eq!(
            store.cached_archive_password(Path::new("dir/outer.zip"), &sibling_chain),
            None
        );
    }
}
