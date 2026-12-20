// SPDX-License-Identifier: Apache-2.0
use alloc::collections::BTreeSet;
use alloc::string::String;
use alloc::vec::Vec;

use crate::classify::classify_issue;
use crate::issue_snapshot::IssueSnapshot;
use crate::label_rule::LabelRule;

/// Returns sorted, deduplicated labels from `computed` that are not already present in `existing`
/// (case-insensitive comparison matching GitHub label semantics).
#[must_use]
pub fn missing_labels(computed: &[String], existing: &[String]) -> Vec<String> {
  let existing_lower: BTreeSet<String> = existing.iter().map(|s| s.to_ascii_lowercase()).collect();
  let mut missing = BTreeSet::new();
  for label in computed {
    if !existing_lower.contains(&label.to_ascii_lowercase()) {
      missing.insert(label.clone());
    }
  }
  missing.into_iter().collect()
}

/// Computes the labels to add for an issue snapshot.
///
/// Closed issues and pull requests always yield an empty vector. Existing labels are preserved.
#[must_use]
pub fn plan_issue_write(rules: &[LabelRule], snapshot: &IssueSnapshot) -> Vec<String> {
  if !snapshot.is_open || snapshot.is_pull_request {
    return Vec::new();
  }
  let computed = classify_issue(rules, &snapshot.input);
  missing_labels(&computed, &snapshot.existing_labels)
}

/// Re-evaluates missing labels against a freshly fetched issue snapshot immediately before
/// calling the GitHub write API, preventing stale writes on concurrent edits, closes, or labeling.
#[must_use]
pub fn reconcile_after_recheck(rules: &[LabelRule], fresh: &IssueSnapshot) -> Vec<String> {
  plan_issue_write(rules, fresh)
}
