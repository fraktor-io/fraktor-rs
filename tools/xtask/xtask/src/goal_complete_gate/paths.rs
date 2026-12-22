// SPDX-License-Identifier: Apache-2.0
//! Repository-scoped path resolution, `docs/` reference checks, and open difference issues.

use std::{
  collections::BTreeSet,
  fs,
  path::{Path, PathBuf},
};

use super::yaml::{parse_ledger_yaml, YamlValue};

/// Resolve a repo-relative path safely within `repo_root`; returns `None` for absolute or escaping
/// paths.
pub fn resolve_repo_path(repo_root: &Path, raw_path: &str) -> Option<PathBuf> {
  if raw_path.trim().is_empty() {
    return None;
  }
  let candidate = Path::new(raw_path);
  if candidate.is_absolute() {
    return None;
  }
  let root = fs::canonicalize(repo_root).ok()?;
  let resolved = fs::canonicalize(root.join(candidate)).ok()?;
  if resolved != root && !resolved.starts_with(&root) {
    return None;
  }
  Some(resolved)
}

fn is_docs_path_byte(b: u8) -> bool {
  b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'/' | b'-')
}

/// Find every `docs/[A-Za-z0-9._/\-]+` substring in `text`.
pub fn find_docs_tokens(text: &str) -> Vec<&str> {
  const PREFIX: &str = "docs/";
  let mut out = Vec::new();
  let mut pos = 0;
  while let Some(rel) = text[pos..].find(PREFIX) {
    let start = pos + rel;
    let tail = &text[start + PREFIX.len()..];
    let len = tail.bytes().take_while(|&b| is_docs_path_byte(b)).count();
    if len > 0 {
      let end = start + PREFIX.len() + len;
      out.push(&text[start..end]);
      pos = end;
    } else {
      pos = start + PREFIX.len();
    }
  }
  out
}

/// Validate every `docs/` path mentioned in `reason` resolves to an existing regular file under
/// `<repo_root>/docs`.
pub fn check_docs_paths(reason: &str, repo_root: &Path, prefix: &str, errors: &mut Vec<String>) -> Vec<String> {
  let matches = find_docs_tokens(reason);
  let mut found = Vec::new();
  let docs_root = fs::canonicalize(repo_root.join("docs")).ok();
  for raw in &matches {
    let candidate = raw.trim_end_matches(['.', '/', '-']);
    if candidate == "docs" || candidate == "docs/" {
      continue;
    }
    let valid = match (&docs_root, resolve_repo_path(repo_root, candidate)) {
      | (Some(root), Some(resolved)) => resolved != *root && resolved.starts_with(root) && resolved.is_file(),
      | _ => false,
    };
    if valid {
      found.push(candidate.to_owned());
    } else {
      errors.push(format!("{prefix}references {raw}, which is not an existing file under docs/"));
    }
  }
  if reason.contains("docs/") && matches.is_empty() {
    errors.push(format!("{prefix}references docs/ without naming an existing file"));
  }
  found
}

/// Validate every `docs/` path referenced in `rust.tests_not_counted[*].reason` across `nodes` and
/// `retired`.
pub fn check_not_counted_doc_refs(doc: &YamlValue, repo_root: &Path) -> Vec<String> {
  let mut errors = Vec::new();
  for section in ["nodes", "retired"] {
    let Some(entries) = doc.get(section).and_then(YamlValue::as_seq) else {
      continue;
    };
    for node in entries {
      let Some(not_counted) =
        node.get("rust").and_then(|rust| rust.get("tests_not_counted")).and_then(YamlValue::as_seq)
      else {
        continue;
      };
      let node_id = node.get("id").map(|v| v.as_str().map(str::to_owned).unwrap_or_else(|| v.repr_short()));
      let node_label = node_id.as_deref().unwrap_or("None");
      for (index, entry) in not_counted.iter().enumerate() {
        if let Some(reason) = entry.get("reason").and_then(YamlValue::as_str).filter(|s| !s.trim().is_empty()) {
          let prefix = format!("{node_label}: rust.tests_not_counted[{index}].reason ");
          check_docs_paths(reason, repo_root, &prefix, &mut errors);
        }
      }
    }
  }
  errors
}

fn is_temporary_category(category: &str) -> bool {
  let trimmed = category.trim();
  if trimmed.starts_with("一時的") {
    return true;
  }
  let lower = trimmed.to_ascii_lowercase();
  if let Some(after) = lower.strip_prefix("temporary") {
    return after.is_empty()
      || after.starts_with(':')
      || after.starts_with('(')
      || after.starts_with('（')
      || after.chars().next().is_some_and(char::is_whitespace);
  }
  false
}

/// Issue numbers of open temporary differences under `docs/pekko-differences/*.yaml`.
pub fn open_difference_issues(repo_root: &Path) -> BTreeSet<u64> {
  let dir = repo_root.join("docs").join("pekko-differences");
  let Ok(entries) = fs::read_dir(&dir) else {
    return BTreeSet::new();
  };
  let mut issues = BTreeSet::new();
  for entry in entries.flatten() {
    let path = entry.path();
    if path.extension().and_then(|e| e.to_str()) != Some("yaml") {
      continue;
    }
    let Ok(raw) = fs::read_to_string(&path) else {
      continue;
    };
    let Ok(doc) = parse_ledger_yaml(&raw) else {
      continue;
    };
    let (Some(category), Some(status), Some(issue)) = (
      doc.get("category").and_then(YamlValue::as_str),
      doc.get("status").and_then(YamlValue::as_str),
      doc.get("issue").and_then(YamlValue::as_str),
    ) else {
      continue;
    };
    if !is_temporary_category(category) || !status.trim().starts_with("open") {
      continue;
    }
    if let Some(num) = issue.trim().strip_prefix('#').and_then(|digits| digits.parse::<u64>().ok()) {
      issues.insert(num);
    }
  }
  issues
}
