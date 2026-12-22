// SPDX-License-Identifier: Apache-2.0
//! Rust test scanning for `#[ignore]` counted tests, mirroring `ledger_rust_source.py`,
//! `ledger_case_names.py`, `ledger_case_fields._check_not_counted`, and `ledger_ignored_cases.py`.

use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::{Path, PathBuf},
};

use super::{
  paths::{check_docs_paths, find_docs_tokens, open_difference_issues, resolve_repo_path},
  yaml::YamlValue,
};

#[derive(Clone, Debug)]
pub struct RustTest {
  pub name:            String,
  pub comments:        Vec<String>,
  pub section_heading: Option<String>,
  pub ignored:         bool,
}

/// Cache of parsed Rust test files and open difference issues to avoid redundant disk reads.
#[derive(Default)]
pub struct ScanCache {
  tests_by_path: BTreeMap<PathBuf, Vec<RustTest>>,
  open_issues:   Option<BTreeSet<u64>>,
}

impl ScanCache {
  fn tests_for(&mut self, repo_root: &Path, raw_file: Option<&str>) -> (Option<PathBuf>, Vec<RustTest>) {
    let Some(file) = raw_file.filter(|s| !s.is_empty()) else {
      return (None, Vec::new());
    };
    let Some(resolved) = resolve_repo_path(repo_root, file) else {
      return (None, Vec::new());
    };
    if !resolved.is_file() {
      return (Some(resolved), Vec::new());
    }
    if let Some(cached) = self.tests_by_path.get(&resolved) {
      return (Some(resolved), cached.clone());
    }
    let parsed = parse_rust_tests(&resolved).unwrap_or_default();
    self.tests_by_path.insert(resolved.clone(), parsed.clone());
    (Some(resolved), parsed)
  }

  fn open_issues(&mut self, repo_root: &Path) -> &BTreeSet<u64> {
    self.open_issues.get_or_insert_with(|| open_difference_issues(repo_root))
  }
}

fn match_char_literal(s: &str) -> Option<usize> {
  let bytes = s.as_bytes();
  if bytes.first() != Some(&b'\'') {
    return None;
  }
  let mut chars = s[1..].char_indices();
  let (_, first) = chars.next()?;
  if first == '\\' {
    let (idx, ch) = chars.next()?;
    let after = 1 + idx + ch.len_utf8();
    if s.as_bytes().get(after) == Some(&b'\'') {
      return Some(after + 1);
    }
    return None;
  }
  if first == '\'' {
    return None;
  }
  let after = 1 + first.len_utf8();
  if s.as_bytes().get(after) == Some(&b'\'') {
    Some(after + 1)
  } else {
    None
  }
}

fn match_raw_string(s: &str) -> Option<usize> {
  if !s.starts_with('r') {
    return None;
  }
  let hashes = s[1..].bytes().take_while(|&b| b == b'#').count();
  if s.as_bytes().get(1 + hashes) != Some(&b'"') {
    return None;
  }
  let content_start = 1 + hashes + 1;
  let mut terminator = String::with_capacity(1 + hashes);
  terminator.push('"');
  for _ in 0..hashes {
    terminator.push('#');
  }
  match s[content_start..].find(&terminator) {
    | Some(end) => Some(content_start + end + terminator.len()),
    | None => Some(s.len()),
  }
}

fn match_string_literal(s: &str) -> Option<usize> {
  if !s.starts_with('"') {
    return None;
  }
  let bytes = s.as_bytes();
  let mut i = 1;
  while i < bytes.len() {
    if bytes[i] == b'\\' {
      i += 2;
      continue;
    }
    if bytes[i] == b'"' {
      return Some(i + 1);
    }
    i += 1;
  }
  Some(bytes.len())
}

fn blank_rust_strings(text: &str) -> String {
  let mut out = String::with_capacity(text.len());
  let mut i = 0;
  while i < text.len() {
    let slice = &text[i..];
    if let Some(len) =
      match_char_literal(slice).or_else(|| match_raw_string(slice)).or_else(|| match_string_literal(slice))
    {
      let char_count = slice[..len].chars().count();
      for _ in 0..char_count {
        out.push(' ');
      }
      i += len;
      continue;
    }
    let ch = slice.chars().next().unwrap_or(' ');
    out.push(ch);
    i += ch.len_utf8();
  }
  out
}

fn strip_rust_line(line: &str, mut block_depth: usize) -> (String, String, Option<String>, usize) {
  let mut code = String::new();
  let mut comment = None;
  let mut i = 0;
  while i < line.len() {
    let slice = &line[i..];
    if block_depth > 0 {
      if slice.starts_with("/*") {
        block_depth += 1;
        i += 2;
      } else if slice.starts_with("*/") {
        block_depth -= 1;
        i += 2;
      } else {
        let ch = slice.chars().next().unwrap_or(' ');
        i += ch.len_utf8();
      }
      continue;
    }
    if let Some(rest) = slice.strip_prefix("//") {
      comment = Some(rest.to_owned());
      break;
    }
    if slice.starts_with("/*") {
      block_depth = 1;
      i += 2;
      continue;
    }
    if let Some(len) =
      match_char_literal(slice).or_else(|| match_raw_string(slice)).or_else(|| match_string_literal(slice))
    {
      code.push_str(&slice[..len]);
      i += len;
      continue;
    }
    let ch = slice.chars().next().unwrap_or(' ');
    code.push(ch);
    i += ch.len_utf8();
  }
  let blanked = blank_rust_strings(&code);
  (code, blanked, comment, block_depth)
}

fn attribute_open_end(text: &str) -> Option<usize> {
  let rest = text.strip_prefix('#')?.trim_start();
  let rest = rest.strip_prefix('!').map(str::trim_start).unwrap_or(rest);
  if !rest.starts_with('[') {
    return None;
  }
  Some(text.len() - rest.len() + 1)
}

fn attribute_end(text: &str) -> Option<usize> {
  let open_after = attribute_open_end(text)?;
  let mut depth = 0usize;
  for (offset, ch) in text[open_after - 1..].char_indices() {
    match ch {
      | '(' | '[' | '{' => depth += 1,
      | ')' | ']' | '}' => {
        depth = depth.saturating_sub(1);
        if depth == 0 {
          return Some(open_after - 1 + offset + 1);
        }
      },
      | _ => (),
    }
  }
  None
}

fn opens_attribute(text: &str) -> bool {
  attribute_open_end(text).is_some() && attribute_end(text).is_none()
}

fn top_level_arguments(text: &str) -> Vec<&str> {
  let mut parts = Vec::new();
  let mut depth = 0i32;
  let mut start = 0;
  for (idx, ch) in text.char_indices() {
    match ch {
      | '(' | '[' | '{' => depth += 1,
      | ')' | ']' | '}' => depth -= 1,
      | ',' if depth == 0 => {
        parts.push(text[start..idx].trim());
        start = idx + 1;
      },
      | _ => (),
    }
  }
  parts.push(text[start..].trim());
  parts
}

fn is_ignore_attribute(inner: &str) -> bool {
  let trimmed = inner.trim();
  if let Some(after) = trimmed.strip_prefix("ignore") {
    let rest = after.trim_start();
    if rest.is_empty() || rest.starts_with('=') {
      return true;
    }
  }
  if let Some(after) = trimmed.strip_prefix("cfg_attr") {
    let after = after.trim_start();
    if let Some(body) = after.strip_prefix('(').and_then(|s| s.trim_end().strip_suffix(')')) {
      let args = top_level_arguments(body);
      return args.iter().skip(1).any(|part| is_ignore_attribute(part));
    }
  }
  false
}

fn is_ident_start(ch: char) -> bool {
  ch.is_alphabetic() || ch == '_'
}

fn is_word_char(ch: char) -> bool {
  ch.is_alphanumeric() || ch == '_'
}

fn scan_rust_ident(s: &str) -> Option<(&str, &str)> {
  let (prefix_len, body) = match s.strip_prefix("r#") {
    | Some(rest) => (2, rest),
    | None => (0, s),
  };
  let mut chars = body.char_indices();
  let (_, first) = chars.next()?;
  if !is_ident_start(first) {
    return None;
  }
  let body_len = chars.find(|&(_, ch)| !is_word_char(ch)).map_or(body.len(), |(idx, _)| idx);
  let total_len = prefix_len + body_len;
  Some((&s[..total_len], &s[total_len..]))
}

fn is_test_attr(inner: &str) -> bool {
  inner.strip_prefix("test").is_some_and(|rest| rest.chars().next().is_none_or(|c| !is_word_char(c)))
}

fn is_non_test_cfg(inner: &str) -> bool {
  let mut pos = 0;
  while let Some(rel) = inner[pos..].find("cfg") {
    let idx = pos + rel;
    let after_idx = idx + 3;
    let boundary = inner[after_idx..].chars().next().is_none_or(|c| !is_word_char(c));
    if boundary && contains_not_test(&inner[after_idx..]) {
      return true;
    }
    pos = after_idx;
  }
  false
}

fn contains_not_test(text: &str) -> bool {
  let mut pos = 0;
  while let Some(rel) = text[pos..].find("not") {
    let idx = pos + rel;
    let rest = text[idx + 3..].trim_start();
    if let Some(after_open) = rest.strip_prefix('(') {
      let inner = after_open.trim_start();
      if let Some(after_test) = inner.strip_prefix("test") {
        if after_test.trim_start().starts_with(')') {
          return true;
        }
      }
    }
    pos = idx + 3;
  }
  false
}

fn strip_leading_attrs(mut rest: &str) -> (Vec<String>, &str) {
  let mut parts = Vec::new();
  while rest.starts_with('#') {
    let Some(end) = attribute_end(rest) else { break };
    let Some(opening) = attribute_open_end(rest) else { break };
    parts.push(rest[opening..end - 1].trim().to_owned());
    rest = rest[end..].trim_start();
  }
  (parts, rest)
}

fn strip_optional_pub(rest: &str) -> &str {
  let Some(after) = rest.strip_prefix("pub") else { return rest };
  if let Some(paren) = after.strip_prefix('(') {
    if let Some(close) = paren.find(')') {
      let after_paren = &paren[close + 1..];
      if after_paren.chars().next().is_some_and(char::is_whitespace) {
        return after_paren.trim_start();
      }
    }
    return rest;
  }
  if after.chars().next().is_some_and(char::is_whitespace) {
    after.trim_start()
  } else {
    rest
  }
}

fn match_mod_decl(rest: &str) -> Option<&str> {
  let after_pub = strip_optional_pub(rest);
  let after_mod = after_pub.strip_prefix("mod")?;
  if !after_mod.chars().next().is_some_and(char::is_whitespace) {
    return None;
  }
  let (name, after_name) = scan_rust_ident(after_mod.trim_start())?;
  let after_name = after_name.trim_start();
  if after_name.starts_with(';') || after_name.starts_with('{') {
    Some(name)
  } else {
    None
  }
}

fn search_fn_decl(rest: &str) -> Option<&str> {
  let mut pos = 0;
  while let Some(rel) = rest[pos..].find("fn") {
    let idx = pos + rel;
    pos = idx + 2;
    let prev_ok = rest[..idx].chars().next_back().is_none_or(|c| !is_word_char(c));
    if !prev_ok {
      continue;
    }
    let after_fn = &rest[idx + 2..];
    if !after_fn.chars().next().is_some_and(char::is_whitespace) {
      continue;
    }
    let Some((name, after_name)) = scan_rust_ident(after_fn.trim_start()) else {
      continue;
    };
    if after_name.trim_start().starts_with('(') {
      return Some(name);
    }
  }
  None
}

fn extract_section_heading(comment: &str) -> Option<String> {
  let trimmed = comment.trim();
  let rest = trimmed.strip_prefix("---")?.trim_start();
  let rest = rest.strip_prefix('"')?;
  let rest = rest.strip_suffix("---")?.trim_end();
  let inner = rest.strip_suffix('"')?;
  if inner.is_empty() {
    return None;
  }
  Some(inner.to_owned())
}

/// Parse `#[test]` functions from a Rust source file (mirrors
/// `ledger_rust_source.parse_rust_tests`).
pub fn parse_rust_tests(path: &Path) -> Option<Vec<RustTest>> {
  let raw = fs::read_to_string(path).ok()?;
  let mut tests = Vec::new();
  let mut depth = 0i32;
  let mut mods: Vec<(String, i32, bool)> = Vec::new();
  let mut pending_comments: Vec<String> = Vec::new();
  let mut pending_test = false;
  let mut pending_skip = false;
  let mut pending_ignore = false;
  let mut section: Option<String> = None;
  let mut block_depth = 0usize;
  let mut open_attribute: Option<Vec<String>> = None;

  for line in raw.lines() {
    let (code, blanked, comment, next_block_depth) = strip_rust_line(line, block_depth);
    block_depth = next_block_depth;
    let stripped: String;
    if let Some(ref mut buf) = open_attribute {
      buf.push(code);
      let joined = blank_rust_strings(&buf.join(" ")).trim().to_owned();
      if opens_attribute(&joined) {
        continue;
      }
      stripped = joined;
      open_attribute = None;
    } else {
      let s = blanked.trim();
      if opens_attribute(s) {
        open_attribute = Some(vec![code]);
        continue;
      }
      stripped = s.to_owned();
    }

    if stripped.is_empty() {
      if let Some(text) = comment {
        if !line.trim().starts_with("//!") {
          if let Some(heading) = extract_section_heading(&text) {
            section = Some(heading);
          } else {
            pending_comments.push(text);
          }
        }
      } else {
        pending_comments.clear();
      }
      continue;
    }

    let mut rest = stripped.as_str();
    while let Some(after) = rest.strip_prefix('}') {
      depth -= 1;
      while mods.last().is_some_and(|entry| depth <= entry.1) {
        mods.pop();
      }
      rest = after.trim_start();
    }
    let (parts, rest) = strip_leading_attrs(rest);
    for inner in &parts {
      if is_test_attr(inner) {
        pending_test = true;
      } else if is_non_test_cfg(inner) {
        pending_skip = true;
      }
      if is_ignore_attribute(inner) {
        pending_ignore = true;
      }
    }
    if rest.is_empty() {
      continue;
    }
    let mod_name = match_mod_decl(rest);
    let fn_name = search_fn_decl(rest);
    let active = !pending_skip && mods.iter().all(|entry| entry.2);
    if let Some(name) = fn_name {
      if pending_test && active {
        let mut qualified_parts: Vec<&str> = mods.iter().map(|entry| entry.0.as_str()).collect();
        qualified_parts.push(name);
        tests.push(RustTest {
          name:            qualified_parts.join("::"),
          comments:        pending_comments.clone(),
          section_heading: section.clone(),
          ignored:         pending_ignore,
        });
      }
    }
    let was_skip = pending_skip;
    if fn_name.is_some() || mod_name.is_some() || parts.is_empty() {
      pending_comments.clear();
      pending_test = false;
      pending_skip = false;
      pending_ignore = false;
    }
    if let Some(name) = mod_name {
      mods.push((name.to_owned(), depth, active && !was_skip));
    }
    let opens = rest.bytes().filter(|&b| b == b'{').count() as i32;
    let closes = rest.bytes().filter(|&b| b == b'}').count() as i32;
    depth += opens - closes;
    while mods.last().is_some_and(|entry| depth <= entry.1) {
      mods.pop();
    }
  }
  Some(tests)
}

fn parse_quoted_exact(s: &str) -> Option<&str> {
  let inner = s.strip_prefix('"')?.strip_suffix('"')?;
  if inner.is_empty() || inner.contains('"') {
    return None;
  }
  Some(inner)
}

fn parse_under_line(s: &str) -> Option<&str> {
  let rest = s.strip_prefix("under")?;
  if !rest.chars().next().is_some_and(char::is_whitespace) {
    return None;
  }
  let inner = rest.trim_start().strip_prefix('"')?.strip_suffix('"')?;
  if inner.is_empty() {
    None
  } else {
    Some(inner)
  }
}

fn parse_one_line_case(s: &str) -> Option<(String, String)> {
  let (lhs, rhs) = s.split_once(':')?;
  let rhs_trimmed = rhs.trim();
  if rhs_trimmed.is_empty() {
    return None;
  }
  let has_modal = lhs.ends_with("must") || lhs.ends_with("should");
  if !has_modal {
    return None;
  }
  let modal_len = if lhs.ends_with("must") { 4 } else { 6 };
  let before = &lhs[..lhs.len() - modal_len];
  if before.is_empty() || !before.chars().next_back().is_some_and(char::is_whitespace) || before.trim().is_empty() {
    return None;
  }
  Some((lhs.trim().to_owned(), rhs_trimmed.to_owned()))
}

fn case_from_comments(
  comments: &[String],
  section_heading: Option<&str>,
  allow_bare_quoted: bool,
) -> Option<(Option<String>, String)> {
  let mut heading = None;
  let mut under = None;
  let mut quoted = None;
  for raw in comments {
    let content = raw.trim();
    if let Some(h) = extract_section_heading(content) {
      heading = Some(h);
    }
    if let Some(u) = parse_under_line(content) {
      under = Some(u.to_owned());
    }
    if let Some(q) = parse_quoted_exact(content) {
      quoted = Some(q.to_owned());
    }
  }
  if let (Some(u), Some(q)) = (under, quoted.clone()) {
    return Some((Some(u), q));
  }
  for raw in comments {
    if let Some((h, name)) = parse_one_line_case(raw.trim()) {
      return Some((Some(h), name));
    }
  }
  if let Some(q) = quoted {
    if let Some(h) = heading {
      return Some((Some(h), q));
    }
    if let Some(h) = section_heading {
      return Some((Some(h.to_owned()), q));
    }
    if allow_bare_quoted {
      return Some((None, q));
    }
  }
  None
}

fn parse_case_string(case: &str) -> (Option<String>, String) {
  if let Some((heading, name)) = case.split_once(": ") {
    (Some(heading.trim().to_owned()), name.trim().to_owned())
  } else {
    (None, case.trim().to_owned())
  }
}

fn carried_test<'a>(tests: &'a [RustTest], entry: &YamlValue) -> Option<&'a RustTest> {
  let name = entry.get("name").and_then(YamlValue::as_str).filter(|s| !s.trim().is_empty())?;
  let wanted = parse_case_string(name.trim());
  let mut matches: Vec<&RustTest> = tests
    .iter()
    .filter(|test| case_from_comments(&test.comments, test.section_heading.as_deref(), true) == Some(wanted.clone()))
    .collect();
  if matches.len() != 1 {
    matches = tests.iter().filter(|test| test.name.rsplit("::").next() == Some(wanted.1.as_str())).collect();
  }
  if matches.len() == 1 {
    Some(matches[0])
  } else {
    None
  }
}

fn mentions_identifier(name: &str, text: &str) -> bool {
  if name.is_empty() {
    return false;
  }
  let mut pos = 0;
  while let Some(rel) = text[pos..].find(name) {
    let idx = pos + rel;
    let end = idx + name.len();
    let prev_ok = text[..idx].chars().next_back().is_none_or(|c| !is_word_char(c));
    let next_ok = text[end..].chars().next().is_none_or(|c| !is_word_char(c));
    if prev_ok && next_ok {
      return true;
    }
    pos = idx + text[idx..].chars().next().map_or(1, char::len_utf8);
  }
  false
}

fn find_issue_numbers(text: &str) -> Vec<u64> {
  let bytes = text.as_bytes();
  let mut out = Vec::new();
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'#' {
      let start = i + 1;
      let mut end = start;
      while end < bytes.len() && bytes[end].is_ascii_digit() {
        end += 1;
      }
      if end > start {
        if let Ok(num) = text[start..end].parse::<u64>() {
          out.push(num);
        }
        i = end;
        continue;
      }
    }
    i += 1;
  }
  out
}

fn strip_issue_refs(text: &str) -> String {
  let bytes = text.as_bytes();
  let mut out = String::with_capacity(text.len());
  let mut i = 0;
  while i < bytes.len() {
    if bytes[i] == b'#' {
      let mut end = i + 1;
      while end < bytes.len() && bytes[end].is_ascii_digit() {
        end += 1;
      }
      if end > i + 1 {
        out.push(' ');
        i = end;
        continue;
      }
    }
    let ch = text[i..].chars().next().unwrap_or(' ');
    out.push(ch);
    i += ch.len_utf8();
  }
  out
}

fn has_word_letter(text: &str) -> bool {
  text.chars().any(|ch| {
    ch.is_ascii_alphabetic() || ('\u{3040}'..='\u{30ff}').contains(&ch) || ('\u{4e00}'..='\u{9fff}').contains(&ch)
  })
}

const NOT_COUNTED_KINDS: [&str; 3] = ["auxiliary", "deferred", "split"];

/// Result of auditing a node's counted Rust tests and `rust.tests_not_counted` exemptions.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RustTestAudit {
  pub ignored:            Vec<String>,
  pub not_counted_errors: Vec<String>,
}

struct NotCountedContext<'a> {
  main_names:   &'a [String],
  all_deducted: &'a BTreeSet<&'a str>,
  repo_root:    &'a Path,
  carried:      bool,
}

fn validate_not_counted_kind_reason(
  label: &str,
  kind: Option<&str>,
  reason: &str,
  paths: &[String],
  ctx: &NotCountedContext<'_>,
  cache: &mut ScanCache,
  entry_errors: &mut Vec<String>,
) {
  let issue_nums = find_issue_numbers(reason);
  let has_issue = !issue_nums.is_empty();
  match kind {
    | Some("auxiliary") => {
      if !(has_issue || !paths.is_empty()) {
        entry_errors.push(format!("{label}.reason must reference an issue or a decision record under docs/"));
      }
    },
    | Some("deferred") => {
      let open_issues = cache.open_issues(ctx.repo_root);
      let has_open = issue_nums.iter().any(|n| open_issues.contains(n));
      let has_draft = paths.iter().any(|p| p == "docs/decisions/ledger-schema-draft.md");
      if !has_open && !(ctx.carried && has_draft) {
        entry_errors.push(format!(
          "{label}.reason for kind deferred must reference an open difference issue or the ledger schema draft"
        ));
      }
    },
    | Some("split") => {
      let representatives: Vec<&str> = ctx
        .main_names
        .iter()
        .map(String::as_str)
        .filter(|other| {
          !ctx.all_deducted.contains(other)
            && (mentions_identifier(other, reason)
              || other.rsplit("::").next().is_some_and(|leaf| mentions_identifier(leaf, reason)))
        })
        .collect();
      if !(has_issue || !paths.is_empty()) || representatives.is_empty() {
        entry_errors.push(format!(
          "{label}.reason for kind split must name the original case and the representative function counted in the \
           main file"
        ));
      } else {
        let mut remainder = reason.to_owned();
        for rep in representatives {
          remainder = remainder.replace(rep, " ");
        }
        for token in find_docs_tokens(reason) {
          remainder = remainder.replace(token, " ");
        }
        remainder = strip_issue_refs(&remainder);
        if !has_word_letter(&remainder) {
          entry_errors.push(format!("{label}.reason for kind split must also state the original case"));
        }
      }
    },
    | _ => (),
  }
}

/// Validate `rust.tests_not_counted` entries, returning `(deducted, errors)` so invalid exemptions
/// never deduct a test and validation errors are surfaced.
fn deducted_not_counted(
  not_counted: Option<&YamlValue>,
  main_names: &[String],
  repo_root: &Path,
  carried: bool,
  cache: &mut ScanCache,
) -> (BTreeSet<String>, Vec<String>) {
  let entries = match not_counted {
    | None | Some(YamlValue::Null) => return (BTreeSet::new(), Vec::new()),
    | Some(YamlValue::Seq(items)) => items.as_slice(),
    | Some(_) => return (BTreeSet::new(), vec!["rust.tests_not_counted must be a list".to_owned()]),
  };
  let all_deducted: BTreeSet<&str> = entries.iter().filter_map(|e| e.get("test").and_then(YamlValue::as_str)).collect();
  let ctx = NotCountedContext { main_names, all_deducted: &all_deducted, repo_root, carried };
  let mut seen = BTreeSet::new();
  let mut deducted = BTreeSet::new();
  let mut errors = Vec::new();

  for (index, entry) in entries.iter().enumerate() {
    let label = format!("rust.tests_not_counted[{index}]");
    if !entry.is_map() {
      errors.push(format!("{label} must be a mapping"));
      continue;
    }
    let Some(name) = entry.get("test").and_then(YamlValue::as_str).filter(|s| !s.trim().is_empty()) else {
      errors.push(format!("{label}.test must be a non-empty string"));
      continue;
    };
    let mut entry_errors = Vec::new();
    if !seen.insert(name.to_owned()) {
      entry_errors.push(format!("{label}.test {name} is listed twice"));
      deducted.remove(name);
    }
    if main_names.iter().filter(|n| n.as_str() == name).count() != 1 {
      entry_errors.push(format!("{label}.test {name} does not match exactly one test function in the main file"));
      errors.extend(entry_errors);
      continue;
    }
    let kind = entry.get("kind").and_then(YamlValue::as_str);
    if !kind.is_some_and(|k| NOT_COUNTED_KINDS.contains(&k)) {
      let repr = entry.get("kind").map(YamlValue::repr_short).unwrap_or_else(|| "None".to_owned());
      entry_errors.push(format!("{label}.kind {repr} is not one of {NOT_COUNTED_KINDS:?}"));
    }
    let Some(reason) =
      entry.get("reason").and_then(YamlValue::as_str).filter(|s| !s.trim().is_empty() && s.trim() != "数合わせ")
    else {
      entry_errors.push(format!("{label}.reason must state the decision record and why it applies to this function"));
      errors.extend(entry_errors);
      continue;
    };
    let paths = check_docs_paths(reason, repo_root, &format!("{label}.reason "), &mut entry_errors);
    validate_not_counted_kind_reason(&label, kind, reason, &paths, &ctx, cache, &mut entry_errors);
    if entry_errors.is_empty() {
      deducted.insert(name.to_owned());
    } else {
      errors.extend(entry_errors);
    }
  }
  (deducted, errors)
}

/// Non-blank names of `cases.carried`, mirroring `ledger_ignored_cases.carried_names`.
pub fn carried_names(cases: &YamlValue) -> Vec<String> {
  cases
    .get("carried")
    .and_then(YamlValue::as_seq)
    .map(|items| {
      items
        .iter()
        .filter(|e| e.is_map())
        .filter_map(|e| e.get("name").and_then(YamlValue::as_str))
        .filter(|s| !s.trim().is_empty())
        .map(|s| s.trim().to_owned())
        .collect()
    })
    .unwrap_or_default()
}

/// Audit counted `#[ignore]` tests and `rust.tests_not_counted` validity for one node.
pub fn audit_rust_tests(node: &YamlValue, repo_root: &Path, cache: &mut ScanCache) -> RustTestAudit {
  let empty_map = YamlValue::Map(Vec::new());
  let rust = node.get("rust").filter(|v| v.is_map()).unwrap_or(&empty_map);
  let cases = node.get("cases").filter(|v| v.is_map()).unwrap_or(&empty_map);
  let mut found = Vec::new();

  let main_file = rust.get("test_file").and_then(YamlValue::as_str);
  let (resolved_main, main_tests) = cache.tests_for(repo_root, main_file);
  let main_names: Vec<String> = main_tests.iter().map(|t| t.name.clone()).collect();
  let has_carried = !carried_names(cases).is_empty();
  let (deducted, not_counted_errors) =
    deducted_not_counted(rust.get("tests_not_counted"), &main_names, repo_root, has_carried, cache);
  let main_label = main_file.unwrap_or("None");
  for test in &main_tests {
    if test.ignored && !deducted.contains(&test.name) {
      found.push(format!("{main_label}::{}", test.name));
    }
  }

  if let Some(outside) = rust.get("cases_outside_test_file").and_then(YamlValue::as_seq) {
    for entry in outside {
      let file = entry.get("file").and_then(YamlValue::as_str);
      let name = entry.get("test").and_then(YamlValue::as_str);
      let (_, tests) = cache.tests_for(repo_root, file);
      let file_label = file.unwrap_or("None");
      for test in tests {
        if Some(test.name.as_str()) == name && test.ignored {
          found.push(format!("{file_label}::{}", test.name));
        }
      }
    }
  }

  if let Some(carried) = cases.get("carried").and_then(YamlValue::as_seq) {
    for entry in carried {
      let file = entry.get("rust_test").and_then(YamlValue::as_str);
      let (resolved, tests) = cache.tests_for(repo_root, file);
      if resolved.is_none() || resolved == resolved_main {
        continue;
      }
      let file_label = file.unwrap_or("None");
      match carried_test(&tests, entry) {
        | Some(test) if test.ignored => found.push(format!("{file_label}::{}", test.name)),
        | None if tests.iter().any(|other| other.ignored) => {
          let name_repr = entry.get("name").map(YamlValue::repr_short).unwrap_or_else(|| "None".to_owned());
          found.push(format!("{file_label} ({name_repr} names no single test, and the file has #[ignore] tests)"));
        },
        | _ => (),
      }
    }
  }
  RustTestAudit { ignored: found, not_counted_errors }
}
