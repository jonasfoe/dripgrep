//! Command-line interface for `dripgrep`.

use std::io::{self, BufWriter, IsTerminal, Write};
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use clap::{Parser, ValueEnum};

use crate::SearchConfig;
use crate::catalog::{CatalogPrinter, catalog_paths_cancellable};
use crate::credentials::PasswordConfig;
use crate::error::DripError;
use crate::format::SearchScope;
use crate::format::archive::parse_byte_size;
use crate::head::{DEFAULT_HEAD_ROWS, HeadConfig, HeadPrinter, head_paths_cancellable};
use crate::matcher::MatcherOptions;
use crate::mcp::{McpRootPolicy, McpServerOptions, run_stdio_server_with_options};
use crate::model::{Format, SearchEvent, format_event_path};
use crate::output::{
    ANSI_WARN, OutputFormat, PrintMode, Printer, StatsReport, write_stats_human, write_stats_json,
    write_styled,
};
use crate::search_paths_cancellable;
use crate::walk::{WalkOptions, validate_explicit_paths};

/// Output ordering mode selectable via `--sort`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum SortChoice {
    /// Default fast parallel completion order.
    None,
    /// Deterministic sorted path order (runs single-threaded for search/catalog).
    Path,
}

enum ErrWriter<W: io::Write> {
    Stream(W),
    Sink,
}

impl<W: io::Write> io::Write for ErrWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        match self {
            Self::Stream(w) => w.write(buf),
            Self::Sink => Ok(buf.len()),
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        match self {
            Self::Stream(w) => w.flush(),
            Self::Sink => Ok(()),
        }
    }
}

/// Target scopes selectable via `--scope`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum ScopeChoice {
    /// Search all targets (tables/sheets, schema columns, values, and metadata).
    All,
    /// Search structural schema names (tables/sheets and column/nested field names).
    Schema,
    /// Search only table or sheet names.
    Tables,
    /// Search text cell values.
    Values,
    /// Search file/container metadata entries.
    Metadata,
}

/// Controls when ANSI colors are emitted in human-readable output.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, ValueEnum)]
pub enum ColorChoice {
    /// Enable colors when writing to a terminal (honors `NO_COLOR` and `TERM=dumb`).
    #[default]
    Auto,
    /// Always emit ANSI color escapes in human-readable output (ignored with `--json`).
    #[value(alias = "ansi")]
    Always,
    /// Never emit ANSI color escapes.
    Never,
}

fn env_disables_color() -> bool {
    let no_color = std::env::var_os("NO_COLOR").is_some_and(|v| !v.is_empty());
    let dumb_term = std::env::var("TERM").is_ok_and(|t| t == "dumb");
    no_color || dumb_term
}

fn resolve_color(choice: ColorChoice, is_terminal: bool) -> bool {
    match choice {
        ColorChoice::Always => true,
        ColorChoice::Never => false,
        ColorChoice::Auto => is_terminal && !env_disables_color(),
    }
}

/// ripgrep-class search for structured columnar data — dripping with speed.
#[derive(Debug, Parser)]
#[command(
    name = "dripgrep",
    version,
    about = "ripgrep-class search for structured columnar data — dripping with speed.",
    override_usage = "dripgrep [OPTIONS] <PATTERN> [PATHS]...\n       dripgrep [OPTIONS] --where <COL:VALUE>... [PATHS]...\n       dripgrep [OPTIONS] --catalog [PATHS]...\n       dripgrep [OPTIONS] --head [PATHS]...\n       dripgrep --mcp [--mcp-root <DIR>]... [--mcp-allow-any-path]"
)]
pub struct Cli {
    /// Run a read-only stdio MCP server exposing catalog, head, search, and where tools.
    #[arg(
        long,
        help_heading = "Modes",
        conflicts_with_all = ["catalog", "head", "where_clauses", "values_only", "metadata_only", "type_list", "json"]
    )]
    pub mcp: bool,

    /// Workspace directory root allowed in --mcp mode (repeatable; defaults to client roots/cwd).
    #[arg(
        long = "mcp-root",
        value_name = "DIR",
        help_heading = "Modes",
        requires = "mcp"
    )]
    pub mcp_roots: Vec<PathBuf>,

    /// Allow --mcp tool calls to access any filesystem path (for externally sandboxed agents).
    #[arg(long = "mcp-allow-any-path", help_heading = "Modes", requires = "mcp")]
    pub mcp_allow_any_path: bool,

    /// Emit a compact, metadata-fast schema catalog of data files (skips row scanning and <PATTERN>).
    #[arg(
        long,
        help_heading = "Modes",
        conflicts_with_all = ["head", "where_clauses", "values_only", "metadata_only", "type_list"]
    )]
    pub catalog: bool,

    /// Preview the first rows of data files/tables (defaults to 5 rows; use -m <N> to override; skips <PATTERN>).
    #[arg(
        long,
        help_heading = "Modes",
        conflicts_with_all = ["catalog", "mcp", "where_clauses", "schema_only", "values_only", "metadata_only", "scopes", "type_list"]
    )]
    pub head: bool,

    /// Restrict search, where, catalog, or head to tables/sheets/groups matching GLOB (case-insensitive; repeatable).
    #[arg(
        long = "table",
        value_name = "GLOB",
        help_heading = "Filtering & Limits"
    )]
    pub tables: Vec<String>,

    /// Typed COLUMN_GLOB:VALUE predicate (repeatable, ANDed per row; skips PATTERN).
    #[arg(
        long = "where",
        value_name = "COL:VALUE",
        help_heading = "Modes",
        conflicts_with_all = ["schema_only", "metadata_only"]
    )]
    pub where_clauses: Vec<String>,

    /// Regular expression (or literal string with -F) followed by optional paths, or paths only with --where, --catalog, or --head.
    #[arg(value_name = "PATTERN_OR_PATH")]
    pub args: Vec<String>,

    /// Case-insensitive search.
    #[arg(short = 'i', long, help_heading = "Search & Matching")]
    pub ignore_case: bool,

    /// Case-insensitive unless the pattern contains uppercase characters.
    #[arg(short = 'S', long, help_heading = "Search & Matching")]
    pub smart_case: bool,

    /// Treat PATTERN as a literal string instead of a regular expression.
    #[arg(short = 'F', long, help_heading = "Search & Matching")]
    pub fixed_strings: bool,

    /// Additional regex or literal pattern ORed with other -e patterns (repeatable; handles patterns starting with '-').
    #[arg(
        short = 'e',
        long = "regexp",
        value_name = "PATTERN",
        allow_hyphen_values = true,
        help_heading = "Search & Matching",
        conflicts_with_all = ["catalog", "head", "where_clauses", "mcp", "type_list"]
    )]
    pub patterns: Vec<String>,

    /// Match pattern only at word boundaries (wraps pattern in `\b(?:...)\b`).
    #[arg(
        short = 'w',
        long = "word-regexp",
        help_heading = "Search & Matching",
        conflicts_with_all = ["catalog", "head", "where_clauses", "mcp", "type_list"]
    )]
    pub word_regexp: bool,

    /// Composable search scopes: all, schema, tables, values, metadata (repeatable or comma-separated).
    #[arg(
        long = "scope",
        value_enum,
        value_delimiter = ',',
        value_name = "SCOPE",
        help_heading = "Search & Matching",
        conflicts_with_all = ["schema_only", "values_only", "metadata_only"]
    )]
    pub scopes: Vec<ScopeChoice>,

    /// Search only schema (table/sheet names and column/nested field names), skipping cell values and metadata.
    #[arg(long, help_heading = "Search & Matching", conflicts_with_all = ["values_only", "metadata_only", "scopes"])]
    pub schema_only: bool,

    /// Search only text cell values, skipping schema and metadata.
    #[arg(long, help_heading = "Search & Matching", conflicts_with_all = ["schema_only", "metadata_only", "scopes"])]
    pub values_only: bool,

    /// Search only file/container metadata entries, skipping schema and values.
    #[arg(long, help_heading = "Search & Matching", conflicts_with_all = ["schema_only", "values_only", "scopes"])]
    pub metadata_only: bool,

    /// Restrict search to columns matching GLOB (case-sensitive, supports nested paths like address.city; repeatable).
    #[arg(
        short = 'c',
        long = "column",
        value_name = "GLOB",
        help_heading = "Filtering & Limits"
    )]
    pub columns: Vec<String>,

    /// Restrict search to columns matching GLOB (case-insensitive, supports nested paths; repeatable).
    #[arg(
        long = "icolumn",
        value_name = "GLOB",
        help_heading = "Filtering & Limits"
    )]
    pub icolumns: Vec<String>,

    /// Limit per-file matches (search/where), displayed columns per table (--catalog), or rows per table (--head).
    #[arg(
        short = 'm',
        long = "max-count",
        value_name = "N",
        help_heading = "Filtering & Limits"
    )]
    pub max_count: Option<u64>,

    /// Maximum nested field depth to descend (0 = top-level columns only; default safety cap 64 emits a warning when exceeded).
    #[arg(
        long = "max-field-depth",
        value_name = "N",
        help_heading = "Filtering & Limits"
    )]
    pub max_field_depth: Option<usize>,

    /// Emit streaming NDJSON events instead of human-readable output.
    #[arg(long, help_heading = "Output")]
    pub json: bool,

    /// Print only paths of files/archive members with at least one match.
    #[arg(
        short = 'l',
        long = "files-with-matches",
        help_heading = "Output",
        conflicts_with_all = ["count", "catalog", "head", "mcp", "type_list"]
    )]
    pub files_with_matches: bool,

    /// Print the match count for each matching file/archive member (`<path>:<count>`).
    #[arg(
        long = "count",
        help_heading = "Output",
        conflicts_with_all = ["files_with_matches", "catalog", "head", "mcp", "type_list"]
    )]
    pub count: bool,

    /// Print scan and skip coverage statistics (to stderr in human mode, or as a final summary frame with --json).
    #[arg(
        long = "stats",
        help_heading = "Output",
        conflicts_with_all = ["mcp", "type_list"]
    )]
    pub stats: bool,

    /// Do not print anything to stdout; exit 0 on the first match, 1 if no matches, 2 on error.
    #[arg(
        short = 'q',
        long = "quiet",
        help_heading = "Output",
        conflicts_with_all = ["catalog", "head", "mcp", "type_list", "stats", "files_with_matches", "count", "json"]
    )]
    pub quiet: bool,

    /// Suppress non-fatal error and warning messages on stderr.
    #[arg(
        long = "no-messages",
        help_heading = "Output",
        conflicts_with_all = ["mcp", "type_list"]
    )]
    pub no_messages: bool,

    /// Sort results deterministically (`none` for fast parallel order, or `path`).
    #[arg(
        long = "sort",
        value_enum,
        value_name = "SORTBY",
        help_heading = "Output",
        conflicts_with_all = ["mcp", "type_list"]
    )]
    pub sort: Option<SortChoice>,

    /// Print file paths above grouped matches (default when stdout is a terminal).
    #[arg(long, help_heading = "Output", overrides_with = "no_heading")]
    pub heading: bool,

    /// Print file path prefix on every match line (default when stdout is piped).
    #[arg(
        long = "no-heading",
        help_heading = "Output",
        overrides_with = "heading"
    )]
    pub no_heading: bool,

    /// Controls when to use ANSI colors in human-readable output (auto, always, ansi, never).
    #[arg(
        long = "color",
        value_enum,
        default_value_t = ColorChoice::Auto,
        value_name = "WHEN",
        help_heading = "Output"
    )]
    pub color: ColorChoice,

    /// Respect .gitignore / .ignore rules (disabled by default).
    #[arg(long, help_heading = "Filtering & Limits")]
    pub respect_gitignore: bool,

    /// Also search hidden files and dot-directories (e.g. .cache, .dvc; skips .git subdirectories).
    #[arg(short = '.', long = "hidden", help_heading = "Filtering & Limits")]
    pub hidden: bool,

    /// Follow symbolic links while traversing directories.
    #[arg(short = 'L', long = "follow", help_heading = "Filtering & Limits")]
    pub follow: bool,

    /// Maximum directory traversal depth (0 = explicit paths only).
    #[arg(
        short = 'd',
        long = "max-depth",
        alias = "maxdepth",
        value_name = "NUM",
        help_heading = "Filtering & Limits"
    )]
    pub max_depth: Option<usize>,

    /// Include or exclude files/directories matching GLOB (case-sensitive; prefix with `!` to exclude; repeatable).
    #[arg(
        short = 'g',
        long = "glob",
        value_name = "GLOB",
        help_heading = "Filtering & Limits"
    )]
    pub globs: Vec<String>,

    /// Include or exclude files/directories matching GLOB (case-insensitive; prefix with `!` to exclude; repeatable).
    #[arg(
        long = "iglob",
        value_name = "GLOB",
        help_heading = "Filtering & Limits"
    )]
    pub iglobs: Vec<String>,

    /// Skip text-based formats (CSV, TSV, JSONL, JSON), including compressed and archived copies, searching binary formats only.
    #[arg(long, help_heading = "Filtering & Limits")]
    pub no_text: bool,

    /// Search inside compressed archives (.zip Deflate/Zstd, .tar.gz, .tgz, .tar.zst, .tzst, .tar.bz2, .tbz2, .tbz, .tar.xz, .txz, .7z).
    #[arg(
        short = 'z',
        long = "search-zip",
        help_heading = "Archives & Encryption"
    )]
    pub search_zip: bool,

    /// Disable all archive traversal (including uncompressed .tar, Stored .zip, and .mzpeak).
    #[arg(long = "no-archives", help_heading = "Archives & Encryption")]
    pub no_archives: bool,

    /// Maximum decompressed/extracted bytes allowed per archive member (e.g. 512M, 1G, or 0 for unlimited).
    #[arg(
        long = "max-archive-member-size",
        value_name = "SIZE",
        help_heading = "Archives & Encryption"
    )]
    pub max_archive_member_size: Option<String>,

    /// Maximum nested archive-in-archive recursion depth (default 1).
    #[arg(
        long = "max-archive-depth",
        value_name = "N",
        help_heading = "Archives & Encryption"
    )]
    pub max_archive_depth: Option<usize>,

    /// Search non-text scalar values (numbers, booleans, dates, VARIANT) in addition to strings.
    #[arg(long, help_heading = "Search & Matching")]
    pub all_types: bool,

    /// Search raw binary and BLOB columns as strict UTF-8 text (invalid UTF-8 cells skipped).
    #[arg(long = "binary-as-utf8", help_heading = "Search & Matching")]
    pub binary_as_utf8: bool,

    /// Only search files matching TYPE (repeatable; run --type-list to see types).
    #[arg(
        short = 't',
        long = "type",
        value_name = "TYPE",
        help_heading = "Filtering & Limits"
    )]
    pub include_types: Vec<String>,

    /// Exclude files matching TYPE (repeatable; run --type-list to see types).
    #[arg(
        short = 'T',
        long = "type-not",
        value_name = "TYPE",
        help_heading = "Filtering & Limits"
    )]
    pub exclude_types: Vec<String>,

    /// List all supported file format types and extensions, then exit.
    #[arg(long, help_heading = "Modes")]
    pub type_list: bool,

    /// Number of worker threads (0 = automatic).
    #[arg(
        short = 'j',
        long = "threads",
        value_name = "NUM",
        default_value_t = 0,
        help_heading = "Performance"
    )]
    pub threads: usize,

    /// Password rule (`<GLOB>:<PASSWORD>` or fallback `<PASSWORD>`; repeatable; prefer `--password-file` for real secrets).
    #[arg(
        long = "password",
        value_name = "RULE",
        help_heading = "Archives & Encryption"
    )]
    pub passwords: Vec<String>,

    /// File containing one password rule per line (`#` comments and empty lines ignored; repeatable).
    #[arg(
        long = "password-file",
        value_name = "FILE",
        help_heading = "Archives & Encryption"
    )]
    pub password_files: Vec<PathBuf>,

    /// Try conservative built-in default passwords (Excel's VelvetSweatshop, empty, password, 1234, 123456) after user-supplied rules.
    #[arg(long, help_heading = "Archives & Encryption")]
    pub try_default_passwords: bool,
}

fn parse_format_list(raw: &[String]) -> Result<Vec<Format>, DripError> {
    raw.iter()
        .map(|s| Format::parse_type_name(s).ok_or_else(|| DripError::UnknownFormat(s.clone())))
        .collect()
}

impl Cli {
    /// Convert parsed CLI arguments into a [`SearchConfig`], validating `-t` / `-T` types.
    pub fn try_into_config(self) -> Result<SearchConfig, DripError> {
        let include_types = parse_format_list(&self.include_types)?;
        let exclude_types = parse_format_list(&self.exclude_types)?;
        let max_archive_member_size = self
            .max_archive_member_size
            .as_deref()
            .map(parse_byte_size)
            .transpose()?;
        let scope = if !self.scopes.is_empty() {
            let mut combined = SearchScope::none();
            for s in &self.scopes {
                match s {
                    ScopeChoice::All => combined = SearchScope::default(),
                    ScopeChoice::Schema => {
                        combined.schema = true;
                        combined.tables = true;
                    }
                    ScopeChoice::Tables => combined.tables = true,
                    ScopeChoice::Values => combined.values = true,
                    ScopeChoice::Metadata => combined.metadata = true,
                }
            }
            combined
        } else if self.schema_only {
            SearchScope::schema_only()
        } else if self.values_only {
            SearchScope::values_only()
        } else if self.metadata_only {
            SearchScope::metadata_only()
        } else {
            SearchScope::default()
        };

        if !self.where_clauses.is_empty() && !scope.values {
            return Err(DripError::InvalidArgument(
                "--where requires a scope that includes values (cannot be combined with --schema-only, --metadata-only, or --scope without values)".to_owned(),
            ));
        }

        let (pattern, paths) = if self.catalog
            || self.head
            || !self.where_clauses.is_empty()
            || !self.patterns.is_empty()
        {
            let paths = if self.args.is_empty() {
                vec![PathBuf::from(".")]
            } else {
                self.args.into_iter().map(PathBuf::from).collect()
            };
            (String::new(), paths)
        } else {
            let mut it = self.args.into_iter();
            let pattern = it.next().unwrap_or_default();
            let rest: Vec<PathBuf> = it.map(PathBuf::from).collect();
            let paths = if rest.is_empty() {
                vec![PathBuf::from(".")]
            } else {
                rest
            };
            (pattern, paths)
        };

        let threads = if self.sort == Some(SortChoice::Path) {
            1
        } else {
            self.threads
        };

        Ok(SearchConfig {
            pattern,
            patterns: self.patterns,
            where_clauses: self.where_clauses,
            paths,
            matcher: MatcherOptions {
                ignore_case: self.ignore_case,
                smart_case: self.smart_case,
                fixed_strings: self.fixed_strings,
                word_regexp: self.word_regexp,
            },
            walk: WalkOptions {
                respect_gitignore: self.respect_gitignore,
                hidden: self.hidden,
                follow_links: self.follow,
                max_depth: self.max_depth,
                globs: self.globs,
                iglobs: self.iglobs,
                no_text: self.no_text,
                search_zip: self.search_zip,
                no_archives: self.no_archives,
                include_types,
                exclude_types,
            },
            scope,
            columns: self.columns,
            icolumns: self.icolumns,
            tables: self.tables,
            all_types: self.all_types,
            binary_as_utf8: self.binary_as_utf8,
            max_count: self.max_count,
            max_field_depth: self.max_field_depth,
            max_archive_member_size,
            max_archive_depth: self.max_archive_depth,
            threads,
            passwords: PasswordConfig {
                rules: self.passwords,
                files: self.password_files,
                try_default_passwords: self.try_default_passwords,
                read_env: true,
            },
        })
    }

    /// Convert parsed CLI arguments into a [`HeadConfig`], validating `-t` / `-T` types and byte limits.
    pub fn try_into_head_config(self) -> Result<HeadConfig, DripError> {
        let include_types = parse_format_list(&self.include_types)?;
        let exclude_types = parse_format_list(&self.exclude_types)?;
        let max_archive_member_size = self
            .max_archive_member_size
            .as_deref()
            .map(parse_byte_size)
            .transpose()?;
        let paths = if self.args.is_empty() {
            vec![PathBuf::from(".")]
        } else {
            self.args.into_iter().map(PathBuf::from).collect()
        };
        let rows = self
            .max_count
            .map(|n| usize::try_from(n).unwrap_or(usize::MAX))
            .unwrap_or(DEFAULT_HEAD_ROWS);

        Ok(HeadConfig {
            paths,
            walk: WalkOptions {
                respect_gitignore: self.respect_gitignore,
                hidden: self.hidden,
                follow_links: self.follow,
                max_depth: self.max_depth,
                globs: self.globs,
                iglobs: self.iglobs,
                no_text: self.no_text,
                search_zip: self.search_zip,
                no_archives: self.no_archives,
                include_types,
                exclude_types,
            },
            columns: self.columns,
            icolumns: self.icolumns,
            tables: self.tables,
            rows,
            max_columns: None,
            binary_as_utf8: self.binary_as_utf8,
            max_archive_member_size,
            max_archive_depth: self.max_archive_depth,
            passwords: PasswordConfig {
                rules: self.passwords,
                files: self.password_files,
                try_default_passwords: self.try_default_passwords,
                read_env: true,
            },
            sort_by_path: self.sort == Some(SortChoice::Path),
        })
    }

    /// Convert parsed CLI arguments into a [`SearchConfig`].
    pub fn into_config(self) -> SearchConfig {
        self.try_into_config().expect("valid CLI arguments")
    }
}

/// Parse CLI flags, run the search, and return an `rg`-style exit code:
/// `0` if matches were found, `1` if no matches were found, `2` on error.
pub fn run() -> ExitCode {
    let cli = Cli::parse();
    if cli.mcp {
        let policy = if cli.mcp_roots.is_empty() {
            match std::env::current_dir() {
                Ok(dir) => McpRootPolicy::Dynamic { fallback_cwd: dir },
                Err(err) => {
                    eprintln!("dripgrep: failed to resolve current directory: {err}");
                    return ExitCode::from(2);
                }
            }
        } else {
            McpRootPolicy::Pinned(cli.mcp_roots)
        };
        return match run_stdio_server_with_options(McpServerOptions {
            policy,
            allow_any_path: cli.mcp_allow_any_path,
        }) {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("dripgrep: {err}");
                ExitCode::from(2)
            }
        };
    }
    if cli.type_list {
        let stdout = io::stdout();
        let mut lock = stdout.lock();
        if cli.json {
            let res = serde_json::to_writer(&mut lock, Format::all_specs())
                .map_err(io::Error::other)
                .and_then(|()| {
                    use std::io::Write;
                    writeln!(lock)
                });
            if let Err(err) = res {
                if err.kind() == io::ErrorKind::BrokenPipe {
                    return ExitCode::SUCCESS;
                }
                eprintln!("dripgrep: write error: {err}");
                return ExitCode::from(2);
            }
            return ExitCode::SUCCESS;
        }
        use std::io::Write;
        for spec in Format::all_specs() {
            let exts: Vec<String> = spec.extensions.iter().map(|e| format!("*{e}")).collect();
            let note = if spec.default_enabled {
                ""
            } else {
                " (off by default; enable with -t)"
            };
            if let Err(err) = writeln!(lock, "{}: {}{note}", spec.id, exts.join(", ")) {
                if err.kind() == io::ErrorKind::BrokenPipe {
                    return ExitCode::SUCCESS;
                }
                eprintln!("dripgrep: write error: {err}");
                return ExitCode::from(2);
            }
        }
        return ExitCode::SUCCESS;
    }

    if !cli.catalog
        && !cli.head
        && cli.where_clauses.is_empty()
        && cli.patterns.is_empty()
        && cli.args.is_empty()
    {
        eprintln!(
            "dripgrep: missing search <PATTERN> (or specify -e <PATTERN>, --where <COL:VALUE>, --catalog, or --head)"
        );
        return ExitCode::from(2);
    }
    if cli.catalog
        && !cli.scopes.is_empty()
        && !cli.scopes.iter().any(|s| {
            matches!(
                s,
                ScopeChoice::All | ScopeChoice::Schema | ScopeChoice::Tables
            )
        })
    {
        eprintln!("dripgrep: --catalog only supports --scope schema, tables, or all");
        return ExitCode::from(2);
    }
    let is_json = cli.json;
    let output_format = if is_json {
        OutputFormat::Json
    } else {
        OutputFormat::Human
    };
    let stdout = io::stdout();
    let stderr = io::stderr();
    let heading = if cli.heading {
        true
    } else if cli.no_heading {
        false
    } else {
        stdout.is_terminal()
    };
    let color_out = !cli.json && resolve_color(cli.color, stdout.is_terminal());
    let color_err = !cli.json && resolve_color(cli.color, stderr.is_terminal());
    let is_catalog = cli.catalog;
    let is_head = cli.head;
    let show_stats = cli.stats;
    let is_quiet = cli.quiet;
    let no_messages = cli.no_messages;
    let print_mode = if cli.files_with_matches {
        PrintMode::FilesWithMatches
    } else if cli.count {
        PrintMode::Count
    } else {
        PrintMode::Matches
    };

    if is_head {
        let head_config = match cli.try_into_head_config() {
            Ok(cfg) => cfg,
            Err(err) => {
                eprintln!("dripgrep: {err}");
                return ExitCode::from(2);
            }
        };
        if let Err(err) = validate_explicit_paths(&head_config.paths) {
            eprintln!("dripgrep: {err}");
            return ExitCode::from(2);
        }
        let err_out = if no_messages {
            ErrWriter::Sink
        } else {
            ErrWriter::Stream(stderr.lock())
        };
        let mut printer = HeadPrinter::new(output_format, BufWriter::new(stdout.lock()), err_out)
            .with_heading(heading)
            .with_color_streams(color_out, color_err);
        let cancel = Arc::new(AtomicBool::new(false));
        let mut io_err: Option<io::Error> = None;
        let res = head_paths_cancellable(&head_config, cancel, &mut |event| {
            if let Err(err) = printer.write_event(&event) {
                io_err = Some(err);
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        });

        if io_err.is_none()
            && let Err(err) = printer.flush()
        {
            io_err = Some(err);
        }

        if let Some(err) = io_err {
            if err.kind() == io::ErrorKind::BrokenPipe {
                return ExitCode::SUCCESS;
            }
            eprintln!("dripgrep: write error: {err}");
            return ExitCode::from(2);
        }

        return match res {
            Ok(summary) => {
                if show_stats {
                    let report = StatsReport {
                        files_scanned: summary.discovery.total_scanned(),
                        matches: None,
                        rows_scanned: None,
                        warnings: summary.warnings,
                        discovery: &summary.discovery,
                    };
                    let stats_res = if is_json {
                        write_stats_json(&mut io::stdout().lock(), &report)
                    } else {
                        write_stats_human(&mut io::stderr().lock(), &report, color_err)
                    };
                    if let Err(err) = stats_res
                        && err.kind() != io::ErrorKind::BrokenPipe
                    {
                        eprintln!("dripgrep: write error: {err}");
                        return ExitCode::from(2);
                    }
                }
                if summary.files_sampled > 0 {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::from(1)
                }
            }
            Err(err) => {
                eprintln!("dripgrep: {err}");
                ExitCode::from(2)
            }
        };
    }

    let mut config = match cli.try_into_config() {
        Ok(cfg) => cfg,
        Err(err) => {
            eprintln!("dripgrep: {err}");
            return ExitCode::from(2);
        }
    };
    if let Err(err) = validate_explicit_paths(&config.paths) {
        eprintln!("dripgrep: {err}");
        return ExitCode::from(2);
    }
    if print_mode == PrintMode::FilesWithMatches || is_quiet {
        config.max_count = match config.max_count {
            Some(0) => Some(0),
            _ => Some(1),
        };
    }

    if is_quiet {
        let cancel = Arc::new(AtomicBool::new(false));
        let mut found = false;
        let mut err_lock = stderr.lock();
        let res = search_paths_cancellable(&config, cancel, &mut |event| match event {
            SearchEvent::Match { .. } => {
                found = true;
                ControlFlow::Break(())
            }
            SearchEvent::Warning {
                path,
                archive_path,
                message,
                ..
            } => {
                if !no_messages {
                    let display_path = format_event_path(&path, &archive_path);
                    let _ = write_styled(&mut err_lock, "warning:", ANSI_WARN, color_err);
                    let _ = writeln!(err_lock, " {display_path}: {message}");
                }
                ControlFlow::Continue(())
            }
            _ => ControlFlow::Continue(()),
        });
        return match res {
            Ok(_) => {
                if found {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::from(1)
                }
            }
            Err(err) => {
                eprintln!("dripgrep: {err}");
                ExitCode::from(2)
            }
        };
    }

    if is_catalog {
        let err_out = if no_messages {
            ErrWriter::Sink
        } else {
            ErrWriter::Stream(stderr.lock())
        };
        let mut printer =
            CatalogPrinter::new(output_format, BufWriter::new(stdout.lock()), err_out)
                .with_heading(heading)
                .with_color_streams(color_out, color_err);
        let cancel = Arc::new(AtomicBool::new(false));
        let mut io_err: Option<io::Error> = None;
        let res = catalog_paths_cancellable(&config, cancel, &mut |event| {
            if let Err(err) = printer.write_event(&event) {
                io_err = Some(err);
                return ControlFlow::Break(());
            }
            ControlFlow::Continue(())
        });

        if io_err.is_none()
            && let Err(err) = printer.flush()
        {
            io_err = Some(err);
        }

        if let Some(err) = io_err {
            if err.kind() == io::ErrorKind::BrokenPipe {
                return ExitCode::SUCCESS;
            }
            eprintln!("dripgrep: write error: {err}");
            return ExitCode::from(2);
        }

        return match res {
            Ok(summary) => {
                if show_stats {
                    let report = StatsReport {
                        files_scanned: summary.discovery.total_scanned(),
                        matches: None,
                        rows_scanned: None,
                        warnings: summary.warnings,
                        discovery: &summary.discovery,
                    };
                    let stats_res = if is_json {
                        write_stats_json(&mut io::stdout().lock(), &report)
                    } else {
                        write_stats_human(&mut io::stderr().lock(), &report, color_err)
                    };
                    if let Err(err) = stats_res
                        && err.kind() != io::ErrorKind::BrokenPipe
                    {
                        eprintln!("dripgrep: write error: {err}");
                        return ExitCode::from(2);
                    }
                }
                if summary.files_cataloged > 0 {
                    ExitCode::SUCCESS
                } else {
                    ExitCode::from(1)
                }
            }
            Err(err) => {
                eprintln!("dripgrep: {err}");
                ExitCode::from(2)
            }
        };
    }

    let err_out = if no_messages {
        ErrWriter::Sink
    } else {
        ErrWriter::Stream(stderr.lock())
    };
    let mut printer = Printer::new(output_format, BufWriter::new(stdout.lock()), err_out)
        .with_mode(print_mode)
        .with_heading(heading)
        .with_color_streams(color_out, color_err);

    let cancel = Arc::new(AtomicBool::new(false));
    let mut io_err: Option<io::Error> = None;
    let res = search_paths_cancellable(&config, cancel, &mut |event| {
        if let Err(err) = printer.write_event(&event) {
            io_err = Some(err);
            return ControlFlow::Break(());
        }
        ControlFlow::Continue(())
    });

    if io_err.is_none()
        && let Err(err) = printer.flush()
    {
        io_err = Some(err);
    }

    if let Some(err) = io_err {
        if err.kind() == io::ErrorKind::BrokenPipe {
            return ExitCode::SUCCESS;
        }
        eprintln!("dripgrep: write error: {err}");
        return ExitCode::from(2);
    }

    match res {
        Ok(summary) => {
            if show_stats {
                let report = StatsReport {
                    files_scanned: summary.discovery.total_scanned(),
                    matches: Some(summary.total_matches),
                    rows_scanned: Some(summary.discovery.rows_scanned),
                    warnings: summary.warnings,
                    discovery: &summary.discovery,
                };
                let stats_res = if is_json {
                    write_stats_json(&mut io::stdout().lock(), &report)
                } else {
                    write_stats_human(&mut io::stderr().lock(), &report, color_err)
                };
                if let Err(err) = stats_res
                    && err.kind() != io::ErrorKind::BrokenPipe
                {
                    eprintln!("dripgrep: write error: {err}");
                    return ExitCode::from(2);
                }
            }
            if summary.total_matches > 0 {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            }
        }
        Err(err) => {
            eprintln!("dripgrep: {err}");
            ExitCode::from(2)
        }
    }
}
