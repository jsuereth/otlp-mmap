#![deny(unsafe_code)]

//! Iterative linear-time OpenTelemetry glob matcher (`*` and `?` wildcards only).
//!
//! Zero recursion, zero regex backtracking (immune to ReDoS), and zero external dependencies.

use anyhow::{Result, bail};

/// Hard cap on glob pattern length to bound startup/cold-registration work.
pub const MAX_GLOB_PATTERN_CHARS: usize = 256;

/// Pre-parsed OpenTelemetry glob pattern supporting `*` (0+ chars) and `?` (1 char).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GlobPattern {
    raw: String,
    chars: Vec<char>,
    case_insensitive_ascii: bool,
    has_wildcard: bool,
}

impl GlobPattern {
    /// Compiles a case-sensitive glob pattern.
    pub fn compile(pattern: &str) -> Result<Self> {
        Self::compile_inner(pattern, false)
    }

    /// Compiles an ASCII-case-insensitive glob pattern (used for OTel View `instrument_name`).
    pub fn compile_ascii_case_insensitive(pattern: &str) -> Result<Self> {
        Self::compile_inner(pattern, true)
    }

    fn compile_inner(pattern: &str, case_insensitive_ascii: bool) -> Result<Self> {
        let chars: Vec<char> = pattern.chars().collect();
        if chars.len() > MAX_GLOB_PATTERN_CHARS {
            bail!("glob pattern exceeds maximum length of {MAX_GLOB_PATTERN_CHARS} characters");
        }
        // Collapse consecutive '*' into a single '*' so worst-case matching stays tight.
        let mut normalized = Vec::with_capacity(chars.len());
        let mut prev_star = false;
        let mut has_wildcard = false;
        for ch in chars {
            if ch == '*' {
                has_wildcard = true;
                if !prev_star {
                    normalized.push('*');
                    prev_star = true;
                }
            } else {
                if ch == '?' {
                    has_wildcard = true;
                }
                normalized.push(if case_insensitive_ascii {
                    ch.to_ascii_lowercase()
                } else {
                    ch
                });
                prev_star = false;
            }
        }
        Ok(Self {
            raw: pattern.to_owned(),
            chars: normalized,
            case_insensitive_ascii,
            has_wildcard,
        })
    }

    #[inline]
    pub fn as_str(&self) -> &str {
        &self.raw
    }

    #[inline]
    pub fn has_wildcard(&self) -> bool {
        self.has_wildcard
    }

    /// Evaluates whether `text` matches this pattern using an iterative two-pointer algorithm.
    pub fn is_match(&self, text: &str) -> bool {
        if !self.has_wildcard {
            return if self.case_insensitive_ascii {
                self.raw.eq_ignore_ascii_case(text)
            } else {
                self.raw == text
            };
        }
        if self.chars.len() == 1 && self.chars[0] == '*' {
            return true;
        }
        let pat = &self.chars;
        let mut p_idx = 0usize;
        let mut star_idx: Option<usize> = None;
        let mut star_match_byte = 0usize;
        let mut t_byte = 0usize;
        let bytes = text.as_bytes();

        while t_byte < bytes.len() {
            let ch = text[t_byte..].chars().next().expect("valid UTF-8");
            let ch_len = ch.len_utf8();
            let norm_ch = if self.case_insensitive_ascii {
                ch.to_ascii_lowercase()
            } else {
                ch
            };

            if p_idx < pat.len() && (pat[p_idx] == '?' || pat[p_idx] == norm_ch) {
                p_idx += 1;
                t_byte += ch_len;
            } else if p_idx < pat.len() && pat[p_idx] == '*' {
                star_idx = Some(p_idx);
                star_match_byte = t_byte;
                p_idx += 1;
            } else if let Some(si) = star_idx {
                let prev_ch = text[star_match_byte..].chars().next().expect("valid UTF-8");
                star_match_byte += prev_ch.len_utf8();
                t_byte = star_match_byte;
                p_idx = si + 1;
            } else {
                return false;
            }
        }

        while p_idx < pat.len() && pat[p_idx] == '*' {
            p_idx += 1;
        }
        p_idx == pat.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn glob_matches_exact_wildcards_and_unicode() {
        let g = GlobPattern::compile("http.*.duration").unwrap();
        assert!(g.is_match("http.server.duration"));
        assert!(g.is_match("http..duration"));
        assert!(!g.is_match("grpc.server.duration"));

        let q = GlobPattern::compile("log_?_test").unwrap();
        assert!(q.is_match("log_a_test"));
        assert!(q.is_match("log_é_test"));
        assert!(!q.is_match("log_ab_test"));

        let ci = GlobPattern::compile_ascii_case_insensitive("HTTP.Server.*").unwrap();
        assert!(ci.is_match("http.server.request.duration"));
    }

    #[test]
    fn glob_rejects_oversized_pattern_and_handles_pathological_stars() {
        let huge = "a".repeat(MAX_GLOB_PATTERN_CHARS + 1);
        assert!(GlobPattern::compile(&huge).is_err());

        let pathological = GlobPattern::compile("*a*a*a*a*a*a*a*a*b").unwrap();
        let text = "a".repeat(4096);
        assert!(!pathological.is_match(&text));
    }
}
