// SPDX-License-Identifier: Apache-2.0
use alloc::collections::BTreeSet;
use alloc::string::String;
use alloc::vec::Vec;

use crate::classify::classify_issue;
use crate::issue_snapshot::IssueSnapshot;
use crate::label_rule::LabelRule;
use crate::write_decision::WriteDecision;

/// Converts an ASCII uppercase byte (`'A'..='Z'`) to lowercase (`'a'..='z'`), leaving all other bytes unchanged.
#[must_use]
pub fn ascii_lower_byte(byte: u8) -> u8 {
  if byte < b'A' {
    byte
  } else if byte <= b'Z' {
    byte + 32
  } else {
    byte
  }
}

/// Compares two byte slices for equality ignoring ASCII letter case, matching GitHub label semantics.
#[must_use]
pub fn eq_ignore_ascii_case_bytes(left: &[u8], right: &[u8]) -> bool {
  if left.len() == right.len() {
    let mut all_match = true;
    let mut i = 0;
    while i < left.len() {
      if ascii_lower_byte(left[i]) != ascii_lower_byte(right[i]) {
        all_match = false;
      }
      i += 1;
    }
    all_match
  } else {
    false
  }
}

/// Pure filtering decision for whether a computed label should be added given case-insensitive
/// membership in the issue's existing labels.
#[must_use]
pub fn should_add_missing_label(already_present_ci: bool) -> bool {
  !already_present_ci
}

/// Pure gate deciding whether `plan_issue_write` should emit missing labels.
///
/// Precedence:
/// 1. Closed issues always yield `WriteDecision::SkipClosed`.
/// 2. Open pull requests always yield `WriteDecision::SkipPullRequest`.
/// 3. Open non-PR issues with no missing labels yield `WriteDecision::NoMissingLabels`.
/// 4. Open non-PR issues with at least one missing label yield `WriteDecision::AddLabels`.
#[must_use]
pub fn decide_issue_write(is_open: bool, is_pull_request: bool, has_missing_labels: bool) -> WriteDecision {
  if !is_open {
    return WriteDecision::SkipClosed;
  }
  if is_pull_request {
    return WriteDecision::SkipPullRequest;
  }
  if has_missing_labels {
    WriteDecision::AddLabels
  } else {
    WriteDecision::NoMissingLabels
  }
}

/// Returns sorted, deduplicated labels from `computed` that are not already present in `existing`
/// (case-insensitive comparison matching GitHub label semantics).
#[must_use]
pub fn missing_labels(computed: &[String], existing: &[String]) -> Vec<String> {
  let mut missing = BTreeSet::new();
  for label in computed {
    let already_present = existing.iter().any(|cur| eq_ignore_ascii_case_bytes(label.as_bytes(), cur.as_bytes()));
    if should_add_missing_label(already_present) {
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
  if decide_issue_write(snapshot.is_open, snapshot.is_pull_request, true) != WriteDecision::AddLabels {
    return Vec::new();
  }
  let computed = classify_issue(rules, &snapshot.input, &snapshot.existing_labels);
  let missing = missing_labels(&computed, &snapshot.existing_labels);
  if decide_issue_write(snapshot.is_open, snapshot.is_pull_request, !missing.is_empty()) == WriteDecision::AddLabels {
    missing
  } else {
    Vec::new()
  }
}

/// Re-evaluates missing labels against a freshly fetched issue snapshot immediately before
/// calling the GitHub write API, preventing stale writes on concurrent edits, closes, or labeling.
#[must_use]
pub fn reconcile_after_recheck(rules: &[LabelRule], fresh: &IssueSnapshot) -> Vec<String> {
  plan_issue_write(rules, fresh)
}
