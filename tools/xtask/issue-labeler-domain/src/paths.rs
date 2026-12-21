// SPDX-License-Identifier: Apache-2.0
use alloc::collections::BTreeSet;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;

use crate::classify::should_emit_label;
use crate::label_rule::LabelRule;

const TEMPLATE_PLACEHOLDERS: &[&str] = &[
  "(Production crate defect, Quint counterexample, upstream Pekko v2.0.0 comparison, real CI/operational failure, etc.)",
  "(Persisted data, public API, invariants/safety, or observed impact)",
  "(All PRs and commit messages must be in English using Conventional Commits; no OpenJDK/GPL/LGPL/AGPL code or dependencies.)",
  "(All PRs and commit messages must be in English using Conventional Commits; Apache Pekko v2.0.0 compatibility; no OpenJDK/GPL/LGPL/AGPL code or dependencies.)",
];

const TEMPLATE_PROMPT_PREFIXES: &[&str] =
  &["- Escape cause category (", "- Earliest stage that could have caught it (", "- Check to add at that stage ("];

fn strip_html_comments(text: &str) -> String {
  let mut out = String::with_capacity(text.len());
  let mut rest = text;
  while let Some(start) = rest.find("<!--") {
    out.push_str(&rest[..start]);
    let after = &rest[start + 4..];
    if let Some(end) = after.find("-->") {
      rest = &after[end + 3..];
    } else {
      return out;
    }
  }
  out.push_str(rest);
  out
}

fn clean_template_line(line: &str) -> Option<&str> {
  let trimmed = line.trim();
  if trimmed.starts_with('>') {
    return None;
  }
  if TEMPLATE_PLACEHOLDERS.contains(&trimmed) {
    return None;
  }
  for prefix in TEMPLATE_PROMPT_PREFIXES {
    if let Some(after) = trimmed.strip_prefix(prefix) {
      if let Some((_, tail)) = after.split_once("):") {
        let answer = tail.trim();
        return (!answer.is_empty()).then_some(answer);
      }
      return None;
    }
  }
  Some(line)
}

/// Removes HTML comments, Markdown blockquotes, and unmodified repository issue-template
/// guidance lines so boilerplate instructions do not trigger false-positive labels.
#[must_use]
pub fn strip_untrusted_boilerplate(body: &str) -> String {
  let without_comments = strip_html_comments(body);
  let mut out = String::with_capacity(without_comments.len());
  for line in without_comments.lines() {
    if let Some(kept) = clean_template_line(line) {
      out.push_str(kept);
      out.push('\n');
    }
  }
  out
}

fn is_path_delimiter(ch: char) -> bool {
  ch.is_whitespace()
    || matches!(
      ch,
      '`'
        | '\''
        | '"'
        | '('
        | ')'
        | '['
        | ']'
        | '{'
        | '}'
        | '<'
        | '>'
        | ','
        | ';'
        | '|'
        | '='
        | '。'
        | '、'
        | '（'
        | '）'
        | '「'
        | '」'
        | '『'
        | '』'
        | '【'
        | '】'
        | '・'
        | '：'
        | '；'
    )
}

fn strip_line_col_suffix(mut token: &str) -> &str {
  for _ in 0..2 {
    if let Some((head, tail)) = token.rsplit_once(':') {
      if !head.is_empty() && !tail.is_empty() && tail.bytes().all(|b| b.is_ascii_digit()) {
        token = head;
        continue;
      }
    }
    break;
  }
  token
}

fn normalize_candidate(raw: &str) -> Option<String> {
  if raw.contains("://") {
    return None;
  }
  let mut token = raw.trim_start_matches([',', ':', ';', '!', '?']).trim_end_matches(['.', ',', ':', ';', '!', '?']);
  if let Some((before_hash, _)) = token.split_once('#') {
    token = before_hash;
  }
  token = strip_line_col_suffix(token);
  while let Some(stripped) = token.strip_prefix("./") {
    token = stripped;
  }
  if let Some(stripped) = token.strip_prefix('/') {
    token = stripped;
  }
  if token.is_empty() || token.contains('\\') || token.bytes().any(|b| b < 0x20) {
    return None;
  }
  if token.split('/').any(|seg| seg == "..") {
    return None;
  }
  let has_slash = token.contains('/');
  let looks_like_file = token.rsplit_once('.').is_some_and(|(stem, ext)| {
    !stem.is_empty() && !ext.is_empty() && ext.len() <= 10 && ext.bytes().all(|b| b.is_ascii_alphanumeric())
  });
  if !has_slash && !looks_like_file {
    return None;
  }
  Some(token.to_string())
}

/// Extracts normalized repository-relative path candidates from untrusted issue text.
#[must_use]
pub fn extract_candidate_paths(text: &str) -> Vec<String> {
  let mut seen = BTreeSet::new();
  let mut paths = Vec::new();
  for raw in text.split(is_path_delimiter) {
    let Some(candidate) = normalize_candidate(raw) else {
      continue;
    };
    if seen.insert(candidate.clone()) {
      paths.push(candidate.clone());
    }
    if candidate.contains('/') && !candidate.ends_with('/') {
      let last = candidate.rsplit('/').next().unwrap_or("");
      if !last.is_empty() && !last.contains('.') {
        let dir_form = format!("{candidate}/");
        if seen.insert(dir_form.clone()) {
          paths.push(dir_form);
        }
      }
    }
  }
  paths
}

/// Matches all `paths` against `.github/labeler.yml` `rules`, preserving overlapping matches.
#[must_use]
pub fn match_rules_for_paths(rules: &[LabelRule], paths: &[String]) -> BTreeSet<String> {
  let mut labels = BTreeSet::new();
  for rule in rules {
    let matched = paths.iter().any(|path| rule.matches_path(path));
    if should_emit_label(true, matched, false, false) {
      labels.insert(rule.label.clone());
    }
  }
  labels
}
