// SPDX-License-Identifier: Apache-2.0

use std::collections::HashSet;

use draft_ready_domain::{
  queued_page::{decide_queued_page, finish_workflow_queued_runs, QueuedPageDecision},
  queued_run::{waits_for_pr_runners, QueuedRunEvent},
};
use serde_json::Value;

use crate::Failure;

pub const HEAVY_WORKFLOW_PATHS: &[&str] = &[
  ".github/workflows/main-pr-ci.yml",
  ".github/workflows/ci.yml",
  ".github/workflows/lean-verify.yml",
  ".github/workflows/quint-verify.yml",
];

const OVERFLOW: Failure = Failure::Stop("queued-runs", "queued run count overflow");

/// Counts the queued runs of the heavy workflows. `read` gets the path of a workflow and the number
/// of pages read before.
///
/// `None` says that the queue of a workflow is too long or too inconsistent to count. That is
/// backpressure, not a failure.
pub fn count_queued_heavy_runs(
  mut read: impl FnMut(&str, u32) -> Result<Value, Failure>,
) -> Result<Option<u32>, Failure> {
  let mut heavy = 0u32;
  for workflow in HEAVY_WORKFLOW_PATHS {
    let Some(count) = count_workflow_runs(|pages_before| read(workflow, pages_before))? else {
      eprintln!("draft-ready: holding regular promotions: cannot count the queued runs of {workflow}");
      return Ok(None);
    };
    heavy = heavy.checked_add(count).ok_or(OVERFLOW)?;
  }
  Ok(Some(heavy))
}

fn count_workflow_runs(mut read: impl FnMut(u32) -> Result<Value, Failure>) -> Result<Option<u32>, Failure> {
  let mut seen = HashSet::new();
  let mut waiting = 0u32;
  let mut pages_before = 0u32;
  loop {
    let body = read(pages_before)?;
    let (total, runs) = queued_page(&body)?;
    let decision = decide_queued_page(pages_before, total, runs.len() as u64, None);
    if matches!(decision, QueuedPageDecision::RetryAfter(_) | QueuedPageDecision::Backpressure) {
      return Ok(None);
    }
    waiting = waiting.checked_add(count_new_runs(runs, &mut seen)?).ok_or(OVERFLOW)?;
    if decision == QueuedPageDecision::Count {
      // GitHub computes total_count and workflow_runs in separate queries, and the queue moves
      // between two pages. Once pagination spans multiple pages, departed non-waiting runs cannot
      // offset total_count because waiting runs may have shifted onto earlier pages.
      return finish_workflow_queued_runs(pages_before, total, seen.len() as u64, waiting).ok_or(OVERFLOW).map(Some);
    }
    pages_before += 1;
  }
}

pub fn queued_page(body: &Value) -> Result<(u64, &[Value]), Failure> {
  let total = body["total_count"].as_u64().ok_or(Failure::Stop("queued-runs", "invalid total_count"))?;
  let runs = body["workflow_runs"].as_array().ok_or(Failure::Stop("queued-runs", "invalid workflow_runs"))?;
  Ok((total, runs))
}

/// A run that joins the queue moves the others to a later page, so an earlier page may have listed a
/// run of this one. Two equal ids on one page are a broken response.
fn count_new_runs(runs: &[Value], seen: &mut HashSet<u64>) -> Result<u32, Failure> {
  let mut on_page = HashSet::with_capacity(runs.len());
  let mut waiting = 0u32;
  for run in runs {
    let id = run["id"].as_u64().ok_or(Failure::Stop("queued-runs", "invalid queued run id"))?;
    if !on_page.insert(id) {
      return Err(Failure::Stop("queued-runs", "duplicate queued run id"));
    }
    let path =
      run["path"].as_str().filter(|p| !p.is_empty()).ok_or(Failure::Stop("queued-runs", "invalid queued run path"))?;
    let normalized = path.split('@').next().unwrap_or(path);
    let waits = waits_for_pr_runners(HEAVY_WORKFLOW_PATHS.contains(&normalized), queued_run_event(run));
    if seen.insert(id) && waits {
      waiting = waiting.checked_add(1).ok_or(OVERFLOW)?;
    }
  }
  Ok(waiting)
}

/// A missing or unknown event is `Other`, so a change in the API never removes the limit.
fn queued_run_event(run: &Value) -> QueuedRunEvent {
  if run["event"] == "merge_group" {
    QueuedRunEvent::MergeGroup
  } else {
    QueuedRunEvent::Other
  }
}
