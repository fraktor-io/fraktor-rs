// SPDX-License-Identifier: Apache-2.0
//! Forbids review-process wording, `let _ =`, dead/unused `#[allow]` / `#[cfg_attr(..., allow)]`,
//! and kernel-to-adaptor references in workspace product crates (`src/`), resolving crate roots
//! from Cargo metadata (#279, #931, #2184).

use std::{
  collections::BTreeSet,
  fs,
  path::{Path, PathBuf},
  process::ExitCode,
};

use crate::workspace_crates;

#[cfg(test)]
#[path = "src_hygiene_test.rs"]
mod tests;

pub const REVIEW_COMMENT_RULE: &str = "review-comment";
pub const LET_UNDERSCORE_RULE: &str = "let-underscore";
pub const KERNEL_ADAPTOR_RULE: &str = "kernel-names-adaptor";
pub const ALLOW_DEAD_OR_UNUSED_RULE: &str = "allow-dead-or-unused";
pub const CFG_ATTR_ALLOW_RULE: &str = "cfg-attr-allow-dead-or-unused";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Violation {
  pub path:    String,
  pub line:    usize,
  pub rule:    &'static str,
  pub snippet: String,
}

fn rule_hint(rule: &str) -> &'static str {
  match rule {
    | REVIEW_COMMENT_RULE => {
      "Move review/process tracking wording to docs/design/ or the PR description; keep only technical rationale in crate src/."
    },
    | LET_UNDERSCORE_RULE => {
      "Replace `let _ =` with a plain statement, `.ok()`, `drop(..)`, or a named guard (`let _guard =`)."
    },
    | ALLOW_DEAD_OR_UNUSED_RULE => {
      "Remove stale #[allow(...)] or use #[expect(dead_code, reason = \"...\")] / #[expect(unused_imports, reason = \"...\")] so `cargo clippy -- -D warnings` fails once used."
    },
    | KERNEL_ADAPTOR_RULE => {
      "The kernel does not name the adaptor, not even in a doc link (#931): reach the environment through a port of fraktor-actor-port."
    },
    | CFG_ATTR_ALLOW_RULE => {
      "Do not use #[cfg_attr(..., allow(dead_code|unused_imports))]; use #[cfg_attr(..., expect(..., reason = \"...\"))] or remove dead code."
    },
    | _ => "",
  }
}

pub fn format_violation(v: &Violation) -> String {
  let hint = rule_hint(v.rule);
  if hint.is_empty() {
    format!("{}:{}: [{}] {}", v.path, v.line, v.rule, v.snippet)
  } else {
    format!("{}:{}: [{}] {}\n  hint: {hint}", v.path, v.line, v.rule, v.snippet)
  }
}

pub fn is_test_file(relative: &Path) -> bool {
  let name = relative.file_name().and_then(|s| s.to_str()).unwrap_or("");
  if name == "tests.rs" || name.ends_with("_test.rs") || name.ends_with("_tests.rs") {
    return true;
  }
  relative.parent().is_some_and(|parent| parent.components().any(|c| c.as_os_str() == "tests"))
}

pub fn is_kernel_file(display_path: &str) -> bool {
  let path = display_path.replace('\\', "/");
  path.contains("/src/kernel/") || path.ends_with("/src/kernel.rs")
}

fn is_word_byte(b: u8) -> bool {
  b.is_ascii_alphanumeric() || b == b'_'
}

fn has_review_comment(line: &str) -> bool {
  let lower = line.to_ascii_lowercase();
  if lower.contains("re-review") || lower.contains("design of #") || line.contains("再レビュー") {
    return true;
  }
  let bytes = lower.as_bytes();
  let mut i = 0;
  while let Some(pos) = lower[i..].find("item ") {
    let start = i + pos;
    let before_ok = start == 0 || !is_word_byte(bytes[start - 1]);
    let digits_start = start + 5;
    if before_ok && digits_start < bytes.len() && bytes[digits_start].is_ascii_digit() {
      let mut end = digits_start;
      while end < bytes.len() && bytes[end].is_ascii_digit() {
        end += 1;
      }
      if end == bytes.len() || !is_word_byte(bytes[end]) {
        return true;
      }
    }
    i = start + 1;
  }
  let mut rest = line;
  while let Some(pos) = rest.find("項目") {
    let after = &rest[pos + "項目".len()..];
    if after.trim_start().as_bytes().first().is_some_and(u8::is_ascii_digit) {
      return true;
    }
    rest = after;
  }
  false
}

fn has_let_underscore(line: &str) -> bool {
  let bytes = line.as_bytes();
  let mut i = 0;
  while let Some(pos) = line[i..].find("let") {
    let start = i + pos;
    let before_ok = start == 0 || !is_word_byte(bytes[start - 1]);
    let mut j = start + 3;
    if before_ok && j < bytes.len() && bytes[j].is_ascii_whitespace() {
      while j < bytes.len() && bytes[j].is_ascii_whitespace() {
        j += 1;
      }
      if j < bytes.len() && bytes[j] == b'_' {
        j += 1;
        while j < bytes.len() && bytes[j].is_ascii_whitespace() {
          j += 1;
        }
        if j < bytes.len() && matches!(bytes[j], b'=' | b':') {
          return true;
        }
      }
    }
    i = start + 1;
  }
  false
}

fn has_kernel_adaptor(line: &str) -> bool {
  let bytes = line.as_bytes();
  for prefix in ["crate::adaptor", "fraktor_actor::adaptor"] {
    let mut i = 0;
    while let Some(pos) = line[i..].find(prefix) {
      let start = i + pos;
      let end = start + prefix.len();
      if (start == 0 || !is_word_byte(bytes[start - 1])) && (end == bytes.len() || !is_word_byte(bytes[end])) {
        return true;
      }
      i = start + 1;
    }
  }
  let mut i = 0;
  while let Some(pos) = line[i..].find("adaptor::") {
    let start = i + pos;
    let trimmed = line[..start].trim_end();
    if trimmed.is_empty() || trimmed.ends_with('{') || trimmed.ends_with(',') {
      return true;
    }
    i = start + 1;
  }
  false
}

fn skip_quoted_string(bytes: &[u8], pos: usize) -> usize {
  let mut idx = pos + 1;
  while idx < bytes.len() {
    if bytes[idx] == b'\\' {
      idx += 2;
      continue;
    }
    if bytes[idx] == b'"' {
      return idx + 1;
    }
    idx += 1;
  }
  bytes.len()
}

fn skip_raw_string(bytes: &[u8], pos: usize) -> Option<usize> {
  if bytes[pos] != b'r' {
    return None;
  }
  let mut idx = pos + 1;
  let mut hashes = 0usize;
  while idx < bytes.len() && bytes[idx] == b'#' {
    hashes += 1;
    idx += 1;
  }
  if idx >= bytes.len() || bytes[idx] != b'"' {
    return None;
  }
  idx += 1;
  while idx < bytes.len() {
    if bytes[idx] == b'"' {
      let mut matched = 0usize;
      while matched < hashes && idx + 1 + matched < bytes.len() && bytes[idx + 1 + matched] == b'#' {
        matched += 1;
      }
      if matched == hashes {
        return Some(idx + 1 + hashes);
      }
    }
    idx += 1;
  }
  Some(bytes.len())
}

fn skip_char_literal(text: &str, pos: usize) -> Option<usize> {
  let bytes = text.as_bytes();
  if bytes[pos] != b'\'' {
    return None;
  }
  if pos + 1 < bytes.len() && bytes[pos + 1] == b'\\' {
    let search_start = (pos + 3).min(bytes.len());
    let end = bytes[search_start..].iter().position(|&b| b == b'\'').map_or(bytes.len(), |off| search_start + off + 1);
    return Some(end);
  }
  if let Some((_, ch)) = text[pos + 1..].char_indices().next() {
    let after = pos + 1 + ch.len_utf8();
    if after < bytes.len() && bytes[after] == b'\'' {
      return Some(after + 1);
    }
  }
  None
}

fn skip_comment(bytes: &[u8], pos: usize) -> Option<usize> {
  if pos + 1 >= bytes.len() || bytes[pos] != b'/' {
    return None;
  }
  if bytes[pos + 1] == b'/' {
    let mut idx = pos + 2;
    while idx < bytes.len() && bytes[idx] != b'\n' {
      idx += 1;
    }
    return Some(idx);
  }
  if bytes[pos + 1] == b'*' {
    let mut depth = 1usize;
    let mut idx = pos + 2;
    while idx < bytes.len() {
      if idx + 1 < bytes.len() && bytes[idx] == b'/' && bytes[idx + 1] == b'*' {
        depth += 1;
        idx += 2;
      } else if idx + 1 < bytes.len() && bytes[idx] == b'*' && bytes[idx + 1] == b'/' {
        depth -= 1;
        idx += 2;
        if depth == 0 {
          return Some(idx);
        }
      } else {
        idx += 1;
      }
    }
    return Some(bytes.len());
  }
  None
}

fn skip_literal(text: &str, pos: usize) -> Option<usize> {
  let bytes = text.as_bytes();
  match bytes[pos] {
    | b'"' => Some(skip_quoted_string(bytes, pos)),
    | b'r' => skip_raw_string(bytes, pos),
    | b'\'' => skip_char_literal(text, pos),
    | _ => None,
  }
}

fn scan_attribute_end(text: &str, bracket_pos: usize) -> Option<usize> {
  let bytes = text.as_bytes();
  let mut depth = 0usize;
  let mut idx = bracket_pos;
  while idx < bytes.len() {
    if let Some(next) = skip_literal(text, idx).or_else(|| skip_comment(bytes, idx)) {
      idx = next;
      continue;
    }
    match bytes[idx] {
      | b'[' => depth += 1,
      | b']' => {
        depth -= 1;
        if depth == 0 {
          return Some(idx + 1);
        }
      },
      | _ => {},
    }
    idx += 1;
  }
  None
}

fn strip_literals_and_comments(attr: &str) -> String {
  let bytes = attr.as_bytes();
  let mut out = String::with_capacity(attr.len());
  let mut idx = 0usize;
  while idx < bytes.len() {
    if let Some(end) = skip_literal(attr, idx) {
      if bytes[idx] == b'\'' {
        out.push_str(&attr[idx..end]);
      } else {
        out.push_str("\"\"");
      }
      idx = end;
      continue;
    }
    if let Some(end) = skip_comment(bytes, idx) {
      out.push(' ');
      idx = end;
      continue;
    }
    let Some(ch) = attr[idx..].chars().next() else {
      break;
    };
    out.push(ch);
    idx += ch.len_utf8();
  }
  out
}

fn iter_attributes(text: &str) -> Vec<(usize, &str)> {
  let bytes = text.as_bytes();
  let mut attrs = Vec::new();
  let mut idx = 0usize;
  while idx < bytes.len() {
    if let Some(next) = skip_literal(text, idx).or_else(|| skip_comment(bytes, idx)) {
      idx = next;
      continue;
    }
    if bytes[idx] == b'#' {
      let mut j = idx + 1;
      if j < bytes.len() && bytes[j] == b'!' {
        j += 1;
      }
      while j < bytes.len() && bytes[j].is_ascii_whitespace() {
        j += 1;
      }
      if j < bytes.len() && bytes[j] == b'[' {
        if let Some(end) = scan_attribute_end(text, j) {
          attrs.push((idx, &text[idx..end]));
          idx = end;
          continue;
        }
        idx = j + 1;
        continue;
      }
    }
    idx += 1;
  }
  attrs
}

fn contains_word(haystack: &str, needle: &str) -> bool {
  let bytes = haystack.as_bytes();
  let mut i = 0;
  while let Some(pos) = haystack[i..].find(needle) {
    let start = i + pos;
    let end = start + needle.len();
    if (start == 0 || !is_word_byte(bytes[start - 1])) && (end == bytes.len() || !is_word_byte(bytes[end])) {
      return true;
    }
    i = start + 1;
  }
  false
}

fn contains_dead_or_unused(args: &str) -> bool {
  contains_word(args, "dead_code") || contains_word(args, "unused_imports")
}

fn unwrap_attr_inner(stripped: &str) -> Option<&str> {
  let rest = stripped.strip_prefix('#')?;
  let rest = rest.strip_prefix('!').unwrap_or(rest).trim_start();
  let rest = rest.strip_prefix('[')?.strip_suffix(']')?;
  Some(rest.trim())
}

fn is_plain_allow_dead_or_unused(stripped: &str) -> bool {
  let Some(inner) = unwrap_attr_inner(stripped) else {
    return false;
  };
  let Some(after_allow) = inner.strip_prefix("allow") else {
    return false;
  };
  let Some(args) = after_allow.trim_start().strip_prefix('(').and_then(|s| s.strip_suffix(')')) else {
    return false;
  };
  !args.contains(')') && contains_dead_or_unused(args)
}

fn is_cfg_attr_allow_dead_or_unused(stripped: &str) -> bool {
  let Some(inner) = unwrap_attr_inner(stripped) else {
    return false;
  };
  let Some(after_cfg) = inner.strip_prefix("cfg_attr") else {
    return false;
  };
  let Some(body) = after_cfg.trim_start().strip_prefix('(').and_then(|s| s.strip_suffix(')')) else {
    return false;
  };
  if body.contains(']') {
    return false;
  }
  let mut i = 0;
  while let Some(comma) = body[i..].find(',') {
    let after_comma = body[i + comma + 1..].trim_start();
    if let Some(after_allow) = after_comma.strip_prefix("allow") {
      if let Some(after_open) = after_allow.trim_start().strip_prefix('(') {
        if let Some(close) = after_open.find(')') {
          if contains_dead_or_unused(&after_open[..close]) {
            return true;
          }
        }
      }
    }
    i += comma + 1;
  }
  false
}

fn collapse_snippet(raw: &str) -> String {
  raw.split_whitespace().collect::<Vec<_>>().join(" ")
}

fn line_number_at(text: &str, offset: usize) -> usize {
  text[..offset].bytes().filter(|&b| b == b'\n').count() + 1
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TargetFile {
  pub path:      PathBuf,
  pub test_file: bool,
}

/// Checks one source file's contents and returns violations sorted by `(line, rule)`.
pub fn check_source(display_path: &str, text: &str, test_file: bool) -> Vec<Violation> {
  let mut violations = Vec::new();
  let kernel_file = is_kernel_file(display_path);

  for (idx, line) in text.lines().enumerate() {
    let number = idx + 1;
    if kernel_file && has_kernel_adaptor(line) {
      violations.push(Violation {
        path:    display_path.to_owned(),
        line:    number,
        rule:    KERNEL_ADAPTOR_RULE,
        snippet: line.trim().to_owned(),
      });
    }
    if test_file {
      continue;
    }
    if has_review_comment(line) {
      violations.push(Violation {
        path:    display_path.to_owned(),
        line:    number,
        rule:    REVIEW_COMMENT_RULE,
        snippet: line.trim().to_owned(),
      });
    }
    if has_let_underscore(line) {
      violations.push(Violation {
        path:    display_path.to_owned(),
        line:    number,
        rule:    LET_UNDERSCORE_RULE,
        snippet: line.trim().to_owned(),
      });
    }
  }
  if !test_file {
    for (start, raw_attr) in iter_attributes(text) {
      let stripped = strip_literals_and_comments(raw_attr);
      let line_no = line_number_at(text, start);
      if is_plain_allow_dead_or_unused(&stripped) {
        violations.push(Violation {
          path:    display_path.to_owned(),
          line:    line_no,
          rule:    ALLOW_DEAD_OR_UNUSED_RULE,
          snippet: collapse_snippet(raw_attr),
        });
      } else if is_cfg_attr_allow_dead_or_unused(&stripped) {
        violations.push(Violation {
          path:    display_path.to_owned(),
          line:    line_no,
          rule:    CFG_ATTR_ALLOW_RULE,
          snippet: collapse_snippet(raw_attr),
        });
      }
    }
  }
  violations.sort_by(|a, b| a.line.cmp(&b.line).then_with(|| a.rule.cmp(b.rule)));
  violations
}

fn collect_rs_recursive(dir: &Path, out: &mut BTreeSet<PathBuf>) -> Result<(), String> {
  let entries = fs::read_dir(dir).map_err(|err| format!("failed to read {}: {err}", dir.display()))?;
  for entry in entries {
    let entry = entry.map_err(|err| format!("failed to read entry in {}: {err}", dir.display()))?;
    let ft = entry.file_type().map_err(|err| format!("failed to inspect {}: {err}", entry.path().display()))?;
    let path = entry.path();
    if ft.is_symlink() {
      let meta = fs::metadata(&path).map_err(|err| format!("failed to follow symlink {}: {err}", path.display()))?;
      if meta.is_file() && path.extension().is_some_and(|ext| ext == "rs") {
        out.insert(path);
      }
    } else if ft.is_dir() {
      collect_rs_recursive(&path, out)?;
    } else if ft.is_file() && path.extension().is_some_and(|ext| ext == "rs") {
      out.insert(path);
    }
  }
  Ok(())
}

/// Discovers target `.rs` files across already-loaded workspace product crates' `src/`, failing
/// if any product crate yields zero checked files.
fn discover_targets_with_crates(
  root: &Path,
  expected: &[workspace_crates::WorkspaceCrate],
) -> Result<Vec<TargetFile>, String> {
  let mut visited = BTreeSet::new();
  let mut targets = BTreeSet::new();

  for krate in expected {
    let src_dir = root.join(&krate.rel_dir).join("src");
    if !src_dir.is_dir() {
      continue;
    }
    let mut crate_files = BTreeSet::new();
    collect_rs_recursive(&src_dir, &mut crate_files)?;
    let mut checked_in_crate = 0usize;
    for file in crate_files {
      let src_rel = file.strip_prefix(&src_dir).unwrap_or(&file);
      let test_file = is_test_file(src_rel);
      let rel = file.strip_prefix(root).unwrap_or(&file);
      let posix = rel.to_string_lossy().replace('\\', "/");
      if !test_file || is_kernel_file(&posix) {
        targets.insert(TargetFile { path: file, test_file });
        checked_in_crate += 1;
      }
    }
    if checked_in_crate > 0 {
      visited.insert(krate.name.clone());
    }
  }

  let missed = workspace_crates::missing_crates(expected, &visited);
  if !missed.is_empty() {
    return Err(format!("missed workspace crate(s) (0 checked files): {}", missed.join(", ")));
  }
  Ok(targets.into_iter().collect())
}

/// Discovers target `.rs` files across every workspace product crate's `src/`, failing if any
/// product crate yields zero checked files.
#[cfg(test)]
pub fn discover_targets(root: &Path) -> Result<Vec<TargetFile>, String> {
  let expected = workspace_crates::load_product_crates(root)?;
  discover_targets_with_crates(root, &expected)
}

/// CLI entrypoint for `xtask src-hygiene [--root DIR]`.
pub fn execute(args: &[String]) -> ExitCode {
  let root_arg = match args {
    | [] => PathBuf::from("."),
    | [flag, dir] if flag == "--root" => PathBuf::from(dir),
    | _ => {
      eprintln!("error: usage: xtask src-hygiene [--root DIR]");
      return ExitCode::from(2);
    },
  };
  let root = fs::canonicalize(&root_arg).unwrap_or(root_arg);
  let crates = match workspace_crates::load_product_crates(&root) {
    | Ok(c) => c,
    | Err(err) => {
      eprintln!("error: {err}");
      return ExitCode::from(2);
    },
  };
  let (_layout_summary, layout_violations) =
    match workspace_crates::layout_guard::check_layout_guard_with_crates(&root, &crates) {
      | Ok(result) => result,
      | Err(err) => {
        eprintln!("error: {err}");
        return ExitCode::from(2);
      },
    };
  for v in &layout_violations {
    eprintln!("{v}");
  }

  let targets = match discover_targets_with_crates(&root, &crates) {
    | Ok(t) => t,
    | Err(err) => {
      eprintln!("error: {err}");
      return ExitCode::from(2);
    },
  };

  let mut violations = Vec::new();
  for target in &targets {
    let text = match fs::read_to_string(&target.path) {
      | Ok(t) => t,
      | Err(err) => {
        eprintln!("error: failed to read {}: {err}", target.path.display());
        return ExitCode::from(2);
      },
    };
    let rel = target.path.strip_prefix(&root).unwrap_or(&target.path).to_string_lossy().replace('\\', "/");
    violations.extend(check_source(&rel, &text, target.test_file));
  }

  for v in &violations {
    eprintln!("{}", format_violation(v));
  }
  println!(
    "src hygiene: checked {} file(s), {} violation(s); crate layout: {} violation(s)",
    targets.len(),
    violations.len(),
    layout_violations.len()
  );
  if violations.is_empty() && layout_violations.is_empty() {
    ExitCode::SUCCESS
  } else {
    ExitCode::from(1)
  }
}
