// SPDX-License-Identifier: Apache-2.0
//! Check identities shared by Draft Ready and the workflow inventory check.

extern crate alloc;

use self::alloc::vec::Vec;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SkipPolicy {
  Optional,
  DraftOnly,
  DraftOrDocs,
  DraftOrDocsOrPassingCode,
  CodeJob,
  DocsJob,
  /// Preserve the runtime requirement for a nonempty group of Veil runs.
  Veil,
  CiSuccessTag,
}

#[derive(Clone, Copy, Debug)]
pub struct RegisteredCheck<Text> {
  pub name:     Text,
  pub workflow: Option<Text>,
  pub policy:   SkipPolicy,
}

pub type DraftCheck<'a> = RegisteredCheck<&'a str>;

#[derive(Clone, Copy, Debug)]
pub struct RequiredGuard<Text> {
  pub condition:    Text,
  pub allows_needs: bool,
}

#[derive(Clone, Copy, Debug)]
pub struct RequiredCheck<Text> {
  pub name:     Text,
  pub workflow: Text,
  pub guard:    Option<RequiredGuard<Text>>,
}

#[derive(Clone, Copy, Debug)]
pub struct SkipCandidate<Text> {
  pub name:      Text,
  pub workflow:  Text,
  pub condition: Option<Text>,
  pub has_needs: bool,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InventoryIssue {
  Unregistered,
  RequiredMaySkip,
}

/// Return every unacceptable candidate with its original identifier, in inventory order.
pub fn inventory_issues<Id: Copy>(
  candidates: &[(Id, SkipCandidate<&str>)],
  required: &[RequiredCheck<&str>],
  checks: &[DraftCheck<'_>],
) -> Vec<(Id, InventoryIssue)> {
  scan_inventory(candidates, required, checks)
}

fn scan_inventory<Id: Copy, Text: Copy + PartialEq>(
  candidates: &[(Id, SkipCandidate<Text>)],
  required: &[RequiredCheck<Text>],
  checks: &[RegisteredCheck<Text>],
) -> Vec<(Id, InventoryIssue)> {
  let mut issues = Vec::new();
  let mut index = 0;
  while index < candidates.len() {
    let (id, candidate) = candidates[index];
    if let Some(issue) = candidate_issue(candidate, required, checks) {
      issues.push((id, issue));
    }
    index += 1;
  }
  issues
}

fn candidate_issue<Text: Copy + PartialEq>(
  candidate: SkipCandidate<Text>,
  required: &[RequiredCheck<Text>],
  checks: &[RegisteredCheck<Text>],
) -> Option<InventoryIssue> {
  match required_guard_matches(candidate, required) {
    | Some(true) => None,
    | Some(false) => Some(InventoryIssue::RequiredMaySkip),
    | None if is_registered(candidate.name, candidate.workflow, checks) => None,
    | None => Some(InventoryIssue::Unregistered),
  }
}

fn required_guard_matches<Text: Copy + PartialEq>(
  candidate: SkipCandidate<Text>,
  required: &[RequiredCheck<Text>],
) -> Option<bool> {
  let mut index = 0;
  while index < required.len() {
    let check = required[index];
    if candidate.name == check.name && candidate.workflow == check.workflow {
      return Some(guard_matches(candidate.condition, candidate.has_needs, check.guard));
    }
    index += 1;
  }
  None
}

fn guard_matches<Text: PartialEq>(
  condition: Option<Text>,
  has_needs: bool,
  reviewed: Option<RequiredGuard<Text>>,
) -> bool {
  let Some(guard) = reviewed else { return false };
  let Some(condition) = condition else { return false };
  condition == guard.condition && (guard.allows_needs || !has_needs)
}

fn is_registered<Text: Copy + PartialEq>(name: Text, workflow: Text, checks: &[RegisteredCheck<Text>]) -> bool {
  let mut index = 0;
  while index < checks.len() {
    let check = checks[index];
    if matches_pair(name, workflow, check) {
      return true;
    }
    index += 1;
  }
  false
}

fn matches_pair<Text: PartialEq>(name: Text, workflow: Text, check: RegisteredCheck<Text>) -> bool {
  name == check.name
    && match check.workflow {
      | None => true,
      | Some(origin) => origin == workflow,
    }
}
