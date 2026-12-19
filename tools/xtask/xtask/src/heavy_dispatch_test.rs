// SPDX-License-Identifier: Apache-2.0
use serde_json::json;
use workflows_domain::{heavy_run_due, LastHeavyRun, LastOutcome};

use super::{epoch, last_run};

const HEAD: &str = "1111111111111111111111111111111111111111";

#[test]
fn epoch_reads_github_timestamps() {
  assert_eq!(epoch("1970-01-01T00:00:00Z").unwrap(), 0);
  assert_eq!(epoch("2026-12-18T18:17:00Z").unwrap(), 1_797_617_820);
  assert!(epoch("2026-12-18 18:17:00").is_err());
}

#[test]
fn last_run_is_the_newest_schedule_or_trusted_hourly_dispatch_on_main() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let runs = vec![
    // A person's dispatch and a branch run never count as the hourly run.
    json!({"head_branch": "main", "event": "workflow_dispatch", "display_title": "CI hourly x",
      "triggering_actor": {"login": "someone"}, "status": "completed", "conclusion": "success",
      "head_sha": HEAD, "run_started_at": "2026-12-18T19:59:00Z"}),
    json!({"head_branch": "topic", "event": "schedule", "status": "completed", "conclusion": "success",
      "head_sha": HEAD, "run_started_at": "2026-12-18T19:58:00Z"}),
    json!({"head_branch": "main", "event": "workflow_dispatch", "display_title": "CI hourly 1111",
      "triggering_actor": {"login": "github-actions[bot]"}, "status": "completed", "conclusion": "failure",
      "head_sha": HEAD, "run_started_at": "2026-12-18T19:00:00Z"}),
  ];
  assert_eq!(
    last_run(&runs, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Failed, interval_elapsed: true }),
  );
  assert_eq!(last_run(&runs[..2], HEAD, now).unwrap(), None);
  let running = vec![json!({"head_branch": "main", "event": "schedule", "status": "queued", "conclusion": null,
    "head_sha": "2222222222222222222222222222222222222222", "created_at": "2026-12-18T19:30:00Z"})];
  assert_eq!(
    last_run(&running, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: false, outcome: LastOutcome::Running, interval_elapsed: false }),
  );
}

#[test]
fn the_next_round_reads_the_run_a_round_dispatched_as_running_and_skips() {
  let now = epoch("2026-12-18T20:00:30Z").unwrap();
  let before = vec![json!({"head_branch": "main", "event": "workflow_dispatch", "display_title": "CI hourly 0000",
    "triggering_actor": {"login": "github-actions[bot]"}, "status": "completed", "conclusion": "success",
    "head_sha": "0000000000000000000000000000000000000000", "run_started_at": "2026-12-18T19:00:00Z"})];
  let seen = last_run(&before, HEAD, now).unwrap();
  assert!(heavy_run_due(seen), "the first round finds the run due: {seen:?}");
  // GitHub lists the dispatched run as queued, under the run name ci.yml gives it.
  let mut after = vec![json!({"head_branch": "main", "event": "workflow_dispatch",
    "display_title": format!("CI hourly {HEAD}"), "triggering_actor": {"login": "github-actions[bot]"},
    "status": "queued", "conclusion": null, "head_sha": HEAD, "created_at": "2026-12-18T20:00:10Z",
    "run_started_at": "2026-12-18T20:00:10Z"})];
  after.extend(before);
  let seen = last_run(&after, HEAD, now).unwrap();
  assert_eq!(seen, Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, interval_elapsed: false }));
  assert!(!heavy_run_due(seen), "the second round skips");
}
