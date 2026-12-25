// SPDX-License-Identifier: Apache-2.0
use draft_ready_domain::queued_run::{waits_for_pr_runners, QueuedRunEvent};

#[test]
fn only_heavy_runs_outside_the_merge_queue_wait_for_pr_runners() {
  assert!(waits_for_pr_runners(true, QueuedRunEvent::Other));
  assert!(!waits_for_pr_runners(false, QueuedRunEvent::Other));
  assert!(!waits_for_pr_runners(true, QueuedRunEvent::MergeGroup));
  assert!(!waits_for_pr_runners(false, QueuedRunEvent::MergeGroup));
}
