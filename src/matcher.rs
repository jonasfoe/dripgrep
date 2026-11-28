//! Pattern compilation, typed `column:value` predicates, and span matching.

use arrow_schema::DataType;
use globset::{GlobBuilder, GlobMatcher};
use regex::{Regex, RegexBuilder};

use crate::error::DripError;
use crate::model::MatchSpan;

/// Configuration flags controlling how a search pattern or predicate is compiled.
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

/// Compiled `column_glob:value` predicate for typed cross-column matching.
#[derive(Debug, Clone)]
pub struct FieldPredicate {
    column_glob: GlobMatcher,
    raw_value: String,
    value_i64: Option<i64>,
    value_u64: Option<u64>,
    value_f64: Option<f64>,
    value_bool: Option<bool>,
    case_insensitive: bool,
    string_glob: Option<GlobMatcher>,
}

impl FieldPredicate {
    /// Parse a `COLUMN_GLOB:VALUE` predicate specification.
    pub fn parse(spec: &str, opts: MatcherOptions) -> Result<Self, DripError> {
        let Some((raw_col, val)) = spec.split_once(':') else {
            return Err(DripError::InvalidWhere(format!(
                "expected COLUMN:VALUE, got '{spec}'"
            )));
        };

        let col_glob = raw_col.trim();
        if col_glob.is_empty() {
            return Err(DripError::InvalidWhere(format!(
                "column glob cannot be empty in '{spec}'"
            )));
        }

        let column_glob = GlobBuilder::new(col_glob)
            .case_insensitive(true)
            .build()?
            .compile_matcher();

        let value_i64 = val.parse::<i64>().ok();
        let value_u64 = val.parse::<u64>().ok();
        let value_f64 = val.parse::<f64>().ok().filter(|f| f.is_finite());
        let value_bool = match val.to_ascii_lowercase().as_str() {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        };

        let case_insensitive =
            opts.ignore_case || (opts.smart_case && !val.chars().any(char::is_uppercase));

        let string_glob = if val.contains('*') || val.contains('?') {
            Some(
                GlobBuilder::new(val)
                    .case_insensitive(case_insensitive)
                    .build()?
                    .compile_matcher(),
            )
        } else {
            None
        };

        Ok(Self {
            column_glob,
            raw_value: val.to_owned(),
            value_i64,
            value_u64,
            value_f64,
            value_bool,
            case_insensitive,
            string_glob,
        })
    }

    /// Return `true` if `full_column_path` matches the column glob.
    pub fn matches_column(&self, full_column_path: &str) -> bool {
        self.column_glob.is_match(full_column_path)
    }

    /// Return `true` if a scalar Arrow `DataType` can match this predicate's value.
    pub fn is_compatible_scalar_type(&self, dt: &DataType) -> bool {
        match dt {
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => true,
            DataType::Dictionary(_, value_type) => matches!(
                value_type.as_ref(),
                DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
            ),
            DataType::Int8 => self.value_i64.is_some_and(|v| i8::try_from(v).is_ok()),
            DataType::Int16 => self.value_i64.is_some_and(|v| i16::try_from(v).is_ok()),
            DataType::Int32 => self.value_i64.is_some_and(|v| i32::try_from(v).is_ok()),
            DataType::Int64 => self.value_i64.is_some(),
            DataType::UInt8 => self.value_u64.is_some_and(|v| u8::try_from(v).is_ok()),
            DataType::UInt16 => self.value_u64.is_some_and(|v| u16::try_from(v).is_ok()),
            DataType::UInt32 => self.value_u64.is_some_and(|v| u32::try_from(v).is_ok()),
            DataType::UInt64 => self.value_u64.is_some(),
            DataType::Float32 | DataType::Float64 => self.value_f64.is_some(),
            DataType::Boolean => self.value_bool.is_some(),
            _ => false,
        }
    }

    /// Match a UTF-8 string value against this predicate.
    pub fn matches_str(&self, s: &str) -> bool {
        if let Some(glob) = &self.string_glob {
            return glob.is_match(s);
        }
        if self.case_insensitive {
            if s.is_ascii() && self.raw_value.is_ascii() {
                s.eq_ignore_ascii_case(&self.raw_value)
            } else {
                s.to_lowercase() == self.raw_value.to_lowercase()
            }
        } else {
            s == self.raw_value
        }
    }

    /// Match a plain-text (CSV/TSV) cell against this predicate without upfront type inference.
    pub fn matches_text_cell(&self, cell: &str) -> bool {
        if self.matches_str(cell) {
            return true;
        }
        if self.string_glob.is_some() {
            return false;
        }
        let trimmed = cell.trim();
        if trimmed != cell && self.matches_str(trimmed) {
            return true;
        }
        if let Some(target) = self.value_i64
            && trimmed.parse::<i64>().ok() == Some(target)
        {
            return true;
        }
        if let Some(target) = self.value_u64
            && trimmed.parse::<u64>().ok() == Some(target)
        {
            return true;
        }
        if let Some(target) = self.value_f64
            && trimmed
                .parse::<f64>()
                .ok()
                .filter(|f| f.is_finite())
                .is_some_and(|v| v == target)
        {
            return true;
        }
        if let Some(target) = self.value_bool {
            if target && trimmed.eq_ignore_ascii_case("true") {
                return true;
            }
            if !target && trimmed.eq_ignore_ascii_case("false") {
                return true;
            }
        }
        false
    }

    /// Match a JSON scalar value against this predicate, returning its string representation on hit.
    pub fn matches_json_scalar(&self, val: &serde_json::Value) -> Option<String> {
        match val {
            serde_json::Value::String(s) => self.matches_str(s).then(|| s.clone()),
            serde_json::Value::Number(n) => {
                let matched = n.as_i64().is_some_and(|v| self.value_i64 == Some(v))
                    || n.as_u64().is_some_and(|v| self.value_u64 == Some(v))
                    || n.as_f64()
                        .is_some_and(|v| v.is_finite() && self.value_f64 == Some(v));
                matched.then(|| n.to_string())
            }
            serde_json::Value::Bool(b) => (self.value_bool == Some(*b)).then(|| b.to_string()),
            _ => None,
        }
    }

    pub fn value_i64(&self) -> Option<i64> {
        self.value_i64
    }

    pub fn value_u64(&self) -> Option<u64> {
        self.value_u64
    }

    pub fn value_f64(&self) -> Option<f64> {
        self.value_f64
    }

    pub fn value_bool(&self) -> Option<bool> {
        self.value_bool
    }
}

/// Active search query mode: regex/literal pattern or typed `column:value` predicates.
#[derive(Debug, Clone)]
pub enum SearchQuery {
    Pattern(Matcher),
    Where(Vec<FieldPredicate>),
}
