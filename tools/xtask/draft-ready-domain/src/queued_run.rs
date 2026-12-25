// SPDX-License-Identifier: Apache-2.0

mod queued_run_event;

pub use queued_run_event::QueuedRunEvent;

/// Whether a queued run counts as work that waits for the PR runners.
///
/// A merge group waits for runners of its own (`fraktor-mq`), so it says nothing about the PR
/// runners. Its `Lean proofs` job does take a PR runner. That demand is left to the limit on free
/// PR runners, because telling the jobs apart would need one more API read per run.
pub const fn waits_for_pr_runners(heavy_workflow: bool, event: QueuedRunEvent) -> bool {
  match event {
    | QueuedRunEvent::MergeGroup => false,
    | QueuedRunEvent::Other => heavy_workflow,
  }
}
