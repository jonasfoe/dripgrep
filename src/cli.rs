//! Command-line interface for `dripgrep` / `dg`.

use std::io::{self, BufWriter, IsTerminal};
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use clap::Parser;

use crate::SearchConfig;
use crate::format::SearchScope;
use crate::matcher::MatcherOptions;
use crate::output::{OutputFormat, Printer};
use crate::search_paths_cancellable;
use crate::walk::WalkOptions;

/// ripgrep-class search for structured columnar data — dripping with speed.
#[derive(Debug, Parser)]
#[command(
    name = "dripgrep",
    version,
    about = "ripgrep-class search for structured columnar data — dripping with speed.",
    override_usage = "dripgrep [OPTIONS] <PATTERN> [PATHS]...\n       dripgrep [OPTIONS] --where <COL:VALUE>... [PATHS]..."
)]
pub struct Cli {
    /// Typed COLUMN_GLOB:VALUE predicate (repeatable, ANDed per row; skips PATTERN).
    #[arg(long = "where", value_name = "COL:VALUE")]
    pub where_clauses: Vec<String>,

    /// Regular expression (or literal string with -F) followed by optional paths (or paths only with --where).
    #[arg(value_name = "PATTERN_OR_PATH")]
    pub args: Vec<String>,

    /// Case-insensitive search.
    #[arg(short = 'i', long)]
    pub ignore_case: bool,

    /// Case-insensitive unless the pattern contains uppercase characters.
    #[arg(short = 'S', long)]
    pub smart_case: bool,

    /// Treat PATTERN as a literal string instead of a regular expression.
    #[arg(short = 'F', long)]
    pub fixed_strings: bool,

    /// Search only schema (column and nested field names), skipping cell values and metadata.
    #[arg(long, conflicts_with_all = ["values_only", "metadata_only"])]
    pub schema_only: bool,

    /// Search only text cell values, skipping schema and metadata.
    #[arg(long, conflicts_with_all = ["schema_only", "metadata_only"])]
    pub values_only: bool,

    /// Search only file/container metadata entries, skipping schema and values.
    #[arg(long, conflicts_with_all = ["schema_only", "values_only"])]
    pub metadata_only: bool,

    /// Restrict search to the specified column name (repeatable).
    #[arg(short = 'c', long = "column", value_name = "NAME")]
    pub columns: Vec<String>,

    /// Stop searching a file after N matches.
    #[arg(short = 'm', long = "max-count", value_name = "N")]
    pub max_count: Option<u64>,

    /// Emit streaming NDJSON events instead of human-readable output.
    #[arg(long)]
    pub json: bool,

    /// Print file paths above grouped matches (default when stdout is a terminal).
    #[arg(long, overrides_with = "no_heading")]
    pub heading: bool,

    /// Print file path prefix on every match line (default when stdout is piped).
    #[arg(long = "no-heading", overrides_with = "heading")]
    pub no_heading: bool,

    /// Respect .gitignore / .ignore rules (disabled by default).
    #[arg(long)]
    pub respect_gitignore: bool,

    /// Skip uncompressed plain-text formats (.csv, .tsv, .jsonl, .ndjson) while keeping binary and .gz files.
    #[arg(long)]
    pub no_text: bool,

    /// Number of worker threads (0 = automatic).
    #[arg(short = 'j', long = "threads", value_name = "NUM", default_value_t = 0)]
    pub threads: usize,
}

impl Cli {
    /// Convert parsed CLI arguments into a [`SearchConfig`].
    pub fn into_config(self) -> SearchConfig {
        let scope = if self.schema_only {
            SearchScope::schema_only()
        } else if self.values_only {
            SearchScope::values_only()
        } else if self.metadata_only {
            SearchScope::metadata_only()
        } else {
            SearchScope::default()
        };

        let (pattern, paths) = if self.where_clauses.is_empty() {
            let mut it = self.args.into_iter();
            let pattern = it.next().unwrap_or_default();
            let rest: Vec<PathBuf> = it.map(PathBuf::from).collect();
            let paths = if rest.is_empty() {
                vec![PathBuf::from(".")]
            } else {
                rest
            };
            (pattern, paths)
        } else {
            let paths = if self.args.is_empty() {
                vec![PathBuf::from(".")]
            } else {
                self.args.into_iter().map(PathBuf::from).collect()
            };
            (String::new(), paths)
        };

        SearchConfig {
            pattern,
            where_clauses: self.where_clauses,
            paths,
            matcher: MatcherOptions {
                ignore_case: self.ignore_case,
                smart_case: self.smart_case,
                fixed_strings: self.fixed_strings,
            },
            walk: WalkOptions {
                respect_gitignore: self.respect_gitignore,
                no_text: self.no_text,
                ..WalkOptions::default()
            },
            scope,
            columns: self.columns,
            max_count: self.max_count,
            threads: self.threads,
        }
    }
}

/// Parse CLI flags, run the search, and return an `rg`-style exit code:
/// `0` if matches were found, `1` if no matches were found, `2` on error.
pub fn run() -> ExitCode {
    let cli = Cli::parse();
    if cli.where_clauses.is_empty() && cli.args.is_empty() {
        eprintln!("dripgrep: missing search <PATTERN> (or specify --where <COL:VALUE>)");
        return ExitCode::from(2);
    }
    let output_format = if cli.json {
        OutputFormat::Json
    } else {
        OutputFormat::Human
    };
    let stdout = io::stdout();
    let heading = if cli.heading {
        true
    } else if cli.no_heading {
        false
    } else {
        stdout.is_terminal()
    };
    let config = cli.into_config();

    let stderr = io::stderr();
    let mut printer = Printer::new(output_format, BufWriter::new(stdout.lock()), stderr.lock())
        .with_heading(heading);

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
