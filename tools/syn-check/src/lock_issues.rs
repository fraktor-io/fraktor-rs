// SPDX-License-Identifier: Apache-2.0
//! Every row of `cohesion.lock` and `drop-isolation.lock` names the open burn-down issue that removes it (#1172).
//!
//! The state of the named issues is read once per run with `gh`, here at the CI
//! boundary, and handed to `cohesion_domain::track` as data. A state that cannot
//! be read after the retries stops the run.
use std::{
  collections::{BTreeMap, btree_map::Entry},
  iter,
  path::Path,
  process::Command,
  thread,
  time::Duration,
};

use cohesion_domain::{FIRST_BURN_DOWN, LAST_BURN_DOWN, Tracking, track};
use serde_json::Value;

use crate::{cohesion, drop_isolation, run_error::RunError};

/// Where the closed state of the named issues comes from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IssueStates {
  /// Ask GitHub through `gh issue view`.
  Github,
  /// Skip only the closed-issue check, for a run without network.
  Offline,
}

/// Returns one diagnostic per row of the checkout's locks that names no open burn-down issue.
pub fn check(checkout: &Path, states: IssueStates) -> Result<Vec<String>, RunError> {
  let cohesion_rows = cohesion::read_rows(&checkout.join(cohesion::LOCK))?.into_iter().map(|((dir, group), row)| {
    (cohesion::LOCK, format!("{} {group}", dir.display()), row.issue, FIRST_BURN_DOWN..=LAST_BURN_DOWN)
  });
  let drop_rows = drop_isolation::read_rows(checkout)?.into_iter().map(|((rule, path), row)| {
    (drop_isolation::LOCK, format!("{rule} {}", path.display()), Some(row.issue), 1..=u32::MAX)
  });
  let rows: Vec<_> = cohesion_rows.chain(drop_rows).collect();
  let mut closed = BTreeMap::new();
  if states == IssueStates::Github {
    for id in rows.iter().filter_map(|(_, _, issue, range)| issue.filter(|id| range.contains(id))) {
      if let Entry::Vacant(slot) = closed.entry(id) {
        slot.insert(is_closed(checkout, id)?);
      }
    }
  }
  let mut findings = Vec::new();
  for (lock, name, issue, range) in rows {
    let (first, last) = range.into_inner();
    let is_closed = issue.and_then(|id| closed.get(&id)).copied().unwrap_or(false);
    let problem = match track(issue, first, last, is_closed) {
      | Tracking::Open => continue,
      | Tracking::Missing => {
        format!("names no issue; append the burn-down issue #{first} to #{last} that removes it")
      },
      | Tracking::Outside => {
        format!("names #{}, outside the burn-down issues #{first} to #{last}", issue.unwrap_or_default())
      },
      | Tracking::Closed => format!(
        "names #{}, which is closed; remove the row or name the open burn-down issue that removes it",
        issue.unwrap_or_default()
      ),
    };
    findings.push(format!("{lock}: row `{name}` {problem}"));
  }
  Ok(findings)
}

/// A failed read is tried again after each pause, so one network or API hiccup does not fail an
/// unrelated change.
const RETRY_PAUSES: [Duration; 2] = [Duration::from_millis(500), Duration::from_secs(2)];

fn is_closed(checkout: &Path, id: u32) -> Result<bool, RunError> {
  let mut failure = String::new();
  for pause in iter::once(Duration::ZERO).chain(RETRY_PAUSES) {
    thread::sleep(pause);
    match ask(checkout, id) {
      | Ok(closed) => return Ok(closed),
      | Err(why) => failure = why,
    }
  }
  Err(RunError::IssueState { id, attempts: RETRY_PAUSES.len() + 1, why: failure })
}

fn ask(checkout: &Path, id: u32) -> Result<bool, String> {
  let output = Command::new("gh")
    .current_dir(checkout)
    .args(["issue", "view", &id.to_string(), "--json", "number,state"])
    .output()
    .map_err(|error| format!("gh did not start: {error}"))?;
  if !output.status.success() {
    return Err(format!("gh failed: {}", String::from_utf8_lossy(&output.stderr).trim()));
  }
  let answer: Value = serde_json::from_slice(&output.stdout).map_err(|error| format!("gh printed no JSON: {error}"))?;
  if answer["number"].as_u64() != Some(u64::from(id)) {
    return Err(format!("gh answered for another issue: {answer}"));
  }
  match answer["state"].as_str() {
    | Some("OPEN") => Ok(false),
    | Some("CLOSED") => Ok(true),
    | _ => Err(format!("gh answered no OPEN or CLOSED state: {answer}")),
  }
}
