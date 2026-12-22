// SPDX-License-Identifier: Apache-2.0
//! Validation of `conditional_exclusion` blocks mirroring `ledger/tools/conditional_exclusion.py`.

use std::{fs, path::Path};

use super::{approval::is_approved_by_human, paths::resolve_repo_path, yaml::YamlValue};

const BLOCKED_STATUSES: [&str; 3] = ["green", "do_not_port", "not_built"];
const ALLOWED_ALTERNATIVE_KINDS: [&str; 5] =
  ["scaladsl_port", "rust_test", "quint_invariant", "rust_doc_test", "compile_test"];

fn check_inquiry_doc(doc_path: Option<&YamlValue>, repo_root: &Path, errors: &mut Vec<String>) {
  let Some(raw) = doc_path.and_then(YamlValue::as_str).filter(|s| !s.trim().is_empty()) else {
    errors.push("conditional_exclusion.inquiry_doc must be a non-empty string".to_owned());
    return;
  };
  let docs_root = fs::canonicalize(repo_root.join("docs")).ok();
  let valid = match (&docs_root, resolve_repo_path(repo_root, raw)) {
    | (Some(root), Some(resolved)) => resolved != *root && resolved.starts_with(root) && resolved.is_file(),
    | _ => false,
  };
  if !valid {
    errors.push(format!("conditional_exclusion.inquiry_doc {raw:?} must name an existing file under docs/"));
  }
}

fn check_alternative(alt: &YamlValue, index: usize, errors: &mut Vec<String>) -> bool {
  let label = format!("conditional_exclusion.alternatives[{index}]");
  if !alt.is_map() {
    errors.push(format!("{label} must be a mapping"));
    return false;
  }
  let kind_ok = alt.get("kind").and_then(YamlValue::as_str).is_some_and(|k| ALLOWED_ALTERNATIVE_KINDS.contains(&k));
  if !kind_ok {
    let actual = alt.get("kind").map(YamlValue::repr_short).unwrap_or_else(|| "None".to_owned());
    errors.push(format!("{label}.kind {actual} is not one of {ALLOWED_ALTERNATIVE_KINDS:?}"));
  }
  for field in ["target", "description"] {
    if !alt.get(field).is_some_and(YamlValue::is_text) {
      errors.push(format!("{label}.{field} must be a non-empty string"));
    }
  }
  let Some(fulfilled) = alt.get("fulfilled").and_then(YamlValue::as_bool) else {
    let actual = alt.get("fulfilled").map(YamlValue::repr_short).unwrap_or_else(|| "None".to_owned());
    errors.push(format!("{label}.fulfilled must be a boolean, got {actual}"));
    return false;
  };
  if fulfilled && !alt.get("evidence").is_some_and(YamlValue::is_text) {
    errors.push(format!("{label}.evidence is required when fulfilled is true"));
    return false;
  }
  fulfilled
}

/// Return validation violations for a node's `conditional_exclusion` block.
pub fn conditional_exclusion_problems(node: &YamlValue, repo_root: &Path) -> Vec<String> {
  if !node.is_map() {
    return Vec::new();
  }
  let Some(ce) = node.get("conditional_exclusion") else {
    return Vec::new();
  };
  if ce.is_null() {
    return Vec::new();
  }
  if !ce.is_map() {
    return vec![format!("conditional_exclusion must be a mapping, got {}", ce.repr_short())];
  }
  let mut errors = Vec::new();
  for field in ["bundle", "decision", "reason"] {
    if !ce.get(field).is_some_and(YamlValue::is_text) {
      errors.push(format!("conditional_exclusion.{field} must be a non-empty string"));
    }
  }
  if !is_approved_by_human(ce) {
    errors.push("conditional_exclusion requires non-empty approved_by and YYYY-MM-DD approved_at".to_owned());
  }
  check_inquiry_doc(ce.get("inquiry_doc"), repo_root, &mut errors);

  let unfulfilled = match ce.get("alternatives").and_then(YamlValue::as_seq) {
    | Some(alts) if !alts.is_empty() => {
      alts.iter().enumerate().filter(|(idx, alt)| !check_alternative(alt, *idx, &mut errors)).count()
    },
    | _ => {
      errors.push("conditional_exclusion.alternatives must be a non-empty array".to_owned());
      1
    },
  };

  let status = node.get("status").and_then(YamlValue::as_str);
  if status.is_some_and(|s| BLOCKED_STATUSES.contains(&s)) && (unfulfilled > 0 || !errors.is_empty()) {
    let status_repr = status.map(|s| format!("{s:?}")).unwrap_or_else(|| "None".to_owned());
    errors.push(format!(
      "conditional_exclusion has {unfulfilled} unfulfilled alternative(s); node cannot be {status_repr} until all \
       alternatives are fulfilled"
    ));
  }
  errors
}
