//! Pattern compilation, typed `column:value` predicates, and span matching.

use std::borrow::Cow;

use arrow_schema::DataType;
use globset::{GlobBuilder, GlobMatcher};
use regex::{Regex, RegexBuilder};

use crate::error::DripError;
use crate::model::MatchSpan;

/// Escape dripgrep's array wildcard `[]` as `[[]]` so `globset` matches literal `[]`
/// instead of rejecting `[]` as an empty/unclosed character class.
fn escape_array_wildcard_for_glob(pat: &str) -> Cow<'_, str> {
    if pat.contains("[]") {
        Cow::Owned(pat.replace("[]", "[[]]"))
    } else {
        Cow::Borrowed(pat)
    }
}

/// Configuration flags controlling how a search pattern or predicate is compiled.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MatcherOptions {
    pub ignore_case: bool,
    pub smart_case: bool,
    pub fixed_strings: bool,
    pub word_regexp: bool,
}

/// Compiled pattern matcher supporting full Rust regular expressions and literal mode.
#[derive(Debug, Clone)]
pub struct Matcher {
    regex: Regex,
}

impl Matcher {
    /// Compile a single `pattern` with `opts`.
    pub fn new(pattern: &str, opts: MatcherOptions) -> Result<Self, DripError> {
        Self::new_many(&[pattern.to_owned()], opts)
    }

    /// Compile one or more OR-combined `patterns` with `opts` (matching `-e` / `--regexp`).
    pub fn new_many(patterns: &[String], opts: MatcherOptions) -> Result<Self, DripError> {
        if patterns.is_empty() {
            return Self::new("", opts);
        }
        let escaped: Vec<Cow<'_, str>> = patterns
            .iter()
            .map(|p| {
                if opts.fixed_strings {
                    Cow::Owned(regex::escape(p))
                } else {
                    Cow::Borrowed(p.as_str())
                }
            })
            .collect();

        let mut expr = if escaped.len() == 1 {
            escaped[0].to_string()
        } else {
            escaped
                .iter()
                .map(|p| format!("(?:{p})"))
                .collect::<Vec<_>>()
                .join("|")
        };

        if opts.word_regexp {
            expr = format!(r"\b(?:{expr})\b");
        }

        let case_insensitive = opts.ignore_case
            || (opts.smart_case && !patterns.iter().any(|p| p.chars().any(char::is_uppercase)));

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

fn is_plain_integer_str(s: &str) -> bool {
    let digits = s.strip_prefix(['-', '+']).unwrap_or(s);
    !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit())
}

/// Compiled `column_glob:value` predicate for typed cross-column matching.
#[derive(Debug, Clone)]
pub struct FieldPredicate {
    column_glob: GlobMatcher,
    raw_value: String,
    value_i64: Option<i64>,
    value_u64: Option<u64>,
    value_i128: Option<i128>,
    value_u128: Option<u128>,
    value_is_int: bool,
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

        let escaped_col_glob = escape_array_wildcard_for_glob(col_glob);
        let column_glob = GlobBuilder::new(&escaped_col_glob)
            .case_insensitive(true)
            .build()?
            .compile_matcher();

        let value_i64 = val.parse::<i64>().ok();
        let value_u64 = val.parse::<u64>().ok();
        let value_i128 = val.parse::<i128>().ok();
        let value_u128 = val.parse::<u128>().ok();
        let value_is_int = is_plain_integer_str(val);
        let value_f64 = val.parse::<f64>().ok().filter(|f| f.is_finite());
        let value_bool = match val.to_ascii_lowercase().as_str() {
            "true" => Some(true),
            "false" => Some(false),
            _ => None,
        };

        let case_insensitive =
            opts.ignore_case || (opts.smart_case && !val.chars().any(char::is_uppercase));

        let string_glob = if !opts.fixed_strings && (val.contains('*') || val.contains('?')) {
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
            value_i128,
            value_u128,
            value_is_int,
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
            DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => true,
            DataType::Boolean => self.value_bool.is_some(),
            _ => false,
        }
    }

    /// Return `true` if a scalar Arrow `DataType` can match this predicate, optionally treating
    /// raw binary types as strict UTF-8 strings when `binary_as_utf8` is enabled.
    pub fn is_compatible_scalar_type_with_binary(
        &self,
        dt: &DataType,
        binary_as_utf8: bool,
    ) -> bool {
        self.is_compatible_scalar_type(dt) || (binary_as_utf8 && crate::text::is_binary_type(dt))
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
        if let Ok(v) = trimmed.parse::<i128>() {
            if self.matches_i128(v) {
                return true;
            }
        } else if let Ok(v) = trimmed.parse::<u128>() {
            if self.matches_u128(v) {
                return true;
            }
        } else if !is_plain_integer_str(trimmed)
            && let Some(target) = self.value_f64
            && let Ok(v) = trimmed.parse::<f64>()
            && v.is_finite()
            && v == target
        {
            if self.value_i128.is_none() && self.value_u128.is_none() && !self.value_is_int {
                return true;
            }
            if v.fract() == 0.0 && v.abs() <= (1u64 << 53) as f64 {
                return true;
            }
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
                let matched = if let Some(v) = n.as_i64() {
                    self.matches_i64(v)
                } else if let Some(v) = n.as_u64() {
                    self.matches_u64(v)
                } else {
                    n.as_f64()
                        .is_some_and(|v| v.is_finite() && self.value_f64 == Some(v))
                };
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

    /// Return the exact literal value if this predicate is case-sensitive and contains no wildcards.
    pub fn exact_case_sensitive_str(&self) -> Option<&str> {
        (!self.case_insensitive && self.string_glob.is_none()).then_some(self.raw_value.as_str())
    }

    /// Match a signed 64-bit integer without losing precision above 2^53.
    pub fn matches_i64(&self, v: i64) -> bool {
        if self.value_i64 == Some(v) {
            return true;
        }
        if v >= 0 && self.value_u64 == Some(v as u64) {
            return true;
        }
        if self.value_i64.is_none()
            && self.value_u64.is_none()
            && v.unsigned_abs() <= (1u64 << 53)
            && let Some(f) = self.value_f64
        {
            return f == v as f64;
        }
        false
    }

    fn matches_i128(&self, v: i128) -> bool {
        if self.value_i128 == Some(v) {
            return true;
        }
        if v >= 0 && self.value_u128 == Some(v as u128) {
            return true;
        }
        if self.value_i128.is_none()
            && self.value_u128.is_none()
            && !self.value_is_int
            && v.unsigned_abs() <= (1u128 << 53)
            && let Some(f) = self.value_f64
        {
            return f == v as f64;
        }
        false
    }

    fn matches_u128(&self, v: u128) -> bool {
        if self.value_u128 == Some(v) {
            return true;
        }
        if let Ok(iv) = i128::try_from(v)
            && self.value_i128 == Some(iv)
        {
            return true;
        }
        if self.value_i128.is_none()
            && self.value_u128.is_none()
            && !self.value_is_int
            && v <= (1u128 << 53)
            && let Some(f) = self.value_f64
        {
            return f == v as f64;
        }
        false
    }

    /// Match an unsigned 64-bit integer without losing precision above 2^53.
    pub fn matches_u64(&self, v: u64) -> bool {
        if self.value_u64 == Some(v) {
            return true;
        }
        if let Ok(iv) = i64::try_from(v)
            && self.value_i64 == Some(iv)
        {
            return true;
        }
        if self.value_i64.is_none()
            && self.value_u64.is_none()
            && v <= (1u64 << 53)
            && let Some(f) = self.value_f64
        {
            return f == v as f64;
        }
        false
    }

    /// Return a non-empty literal prefix before any glob metacharacter when case-sensitive.
    pub fn case_sensitive_prefix(&self) -> Option<&str> {
        if self.case_insensitive {
            return None;
        }
        if self.string_glob.is_none() {
            return (!self.raw_value.is_empty()).then_some(self.raw_value.as_str());
        }
        let cutoff = self
            .raw_value
            .find(['*', '?', '[', ']', '{', '}', '\\'])
            .unwrap_or(self.raw_value.len());
        let prefix = &self.raw_value[..cutoff];
        (!prefix.is_empty()).then_some(prefix)
    }
}

/// Active search query mode: regex/literal pattern or typed `column:value` predicates.
#[derive(Debug, Clone)]
pub enum SearchQuery {
    Pattern(Matcher),
    Where(Vec<FieldPredicate>),
}

#[derive(Debug, Clone)]
struct ColumnRule {
    exact_glob: GlobMatcher,
    literal_root: Option<String>,
    case_insensitive: bool,
}

/// Compiled `-c` / `--column` and `--icolumn` path/glob/subtree filter.
#[derive(Debug, Clone, Default)]
pub struct ColumnFilter {
    rules: Vec<ColumnRule>,
}

impl ColumnFilter {
    /// Compile case-sensitive (`columns`) and case-insensitive (`icolumns`) column globs.
    pub fn new(columns: &[String], icolumns: &[String]) -> Result<Self, DripError> {
        let mut rules = Vec::with_capacity(columns.len() + icolumns.len());
        for (patterns, case_insensitive) in [(columns, false), (icolumns, true)] {
            for pat in patterns {
                let escaped = escape_array_wildcard_for_glob(pat);
                let exact_glob = GlobBuilder::new(&escaped)
                    .case_insensitive(case_insensitive)
                    .build()?
                    .compile_matcher();
                let split_idx = [pat.find('.'), pat.find("[]")]
                    .into_iter()
                    .flatten()
                    .min()
                    .unwrap_or(pat.len());
                let prefix = &pat[..split_idx];
                let literal_root = (!prefix.is_empty()
                    && !prefix.contains(['*', '?', '[', '{', '}']))
                .then(|| prefix.to_owned());
                rules.push(ColumnRule {
                    exact_glob,
                    literal_root,
                    case_insensitive,
                });
            }
        }
        Ok(Self { rules })
    }

    /// Return `true` when no column filters are configured.
    pub fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    /// Return `true` if a flat (non-nested) column name matches any configured rule.
    pub fn matches_flat(&self, col: &str) -> bool {
        self.rules.is_empty() || self.rules.iter().any(|r| r.exact_glob.is_match(col))
    }

    /// Return `true` if a full column path (e.g. `address.city` or `tags[].name`) matches any rule.
    pub fn matches_path(&self, full_path: &str) -> bool {
        self.rules.is_empty() || self.rules.iter().any(|r| r.exact_glob.is_match(full_path))
    }

    /// Return `true` if a top-level nested container `top_col` could match directly or via a child rule.
    pub fn may_match_container(&self, top_col: &str) -> bool {
        self.rules.is_empty()
            || self.rules.iter().any(|r| {
                if r.exact_glob.is_match(top_col) {
                    return true;
                }
                match &r.literal_root {
                    None => true,
                    Some(root) if r.case_insensitive => {
                        if top_col.is_ascii() && root.is_ascii() {
                            top_col.eq_ignore_ascii_case(root)
                        } else {
                            top_col.to_lowercase() == root.to_lowercase()
                        }
                    }
                    Some(root) => top_col == root,
                }
            })
    }
}

/// Compiled case-insensitive glob filter for intra-file tables, sheets, and dataset groups.
#[derive(Debug, Clone, Default)]
pub struct TableFilter {
    matchers: Vec<GlobMatcher>,
}

impl TableFilter {
    /// Compile case-insensitive table/sheet/group globs (empty patterns are ignored).
    pub fn new(patterns: &[String]) -> Result<Self, DripError> {
        let mut matchers = Vec::with_capacity(patterns.len());
        for pat in patterns {
            let trimmed = pat.trim();
            if trimmed.is_empty() {
                continue;
            }
            let glob = GlobBuilder::new(trimmed)
                .case_insensitive(true)
                .build()?
                .compile_matcher();
            matchers.push(glob);
        }
        Ok(Self { matchers })
    }

    /// Return `true` when no table filters are configured.
    pub fn is_empty(&self) -> bool {
        self.matchers.is_empty()
    }

    /// Return `true` if a named table, sheet, or dataset group matches any configured glob.
    pub fn matches_named(&self, name: &str) -> bool {
        self.matchers.is_empty() || self.matchers.iter().any(|m| m.is_match(name))
    }

    /// Return `true` when unnamed single-table files (e.g. CSV, Parquet) are allowed.
    pub fn allows_unnamed(&self) -> bool {
        self.matchers.is_empty()
    }
}
