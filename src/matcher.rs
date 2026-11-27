//! Pattern compilation and span matching backed by `regex`.

use regex::{Regex, RegexBuilder};

use crate::error::DripError;
use crate::model::MatchSpan;

/// Configuration flags controlling how a search pattern is compiled.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MatcherOptions {
    pub ignore_case: bool,
    pub smart_case: bool,
    pub fixed_strings: bool,
}

/// Compiled pattern matcher supporting full Rust regular expressions and literal mode.
#[derive(Debug, Clone)]
pub struct Matcher {
    regex: Regex,
}

impl Matcher {
    /// Compile `pattern` with `opts`.
    pub fn new(pattern: &str, opts: MatcherOptions) -> Result<Self, DripError> {
        let expr = if opts.fixed_strings {
            regex::escape(pattern)
        } else {
            pattern.to_owned()
        };

        let case_insensitive =
            opts.ignore_case || (opts.smart_case && !pattern.chars().any(char::is_uppercase));

        let regex = RegexBuilder::new(&expr)
            .case_insensitive(case_insensitive)
            .build()?;

        Ok(Self { regex })
    }

    /// Return `true` if `text` matches anywhere.
    pub fn is_match(&self, text: &str) -> bool {
        self.regex.is_match(text)
    }

    /// Find all non-overlapping match byte spans `[start, end)` in `text`.
    pub fn find_spans(&self, text: &str) -> Vec<MatchSpan> {
        self.regex
            .find_iter(text)
            .map(|m| MatchSpan {
                start: m.start(),
                end: m.end(),
            })
            .collect()
    }
}
