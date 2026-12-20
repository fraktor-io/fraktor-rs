// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{HashMap, VecDeque},
  error::Error,
  time::Duration,
};

use serde_json::{json, Value};
use workflows_domain::{heavy_run_due, HourlyVerdicts, LastHeavyRun, LastOutcome};

use super::{decide_all, due_now, epoch, last_run, settle_workflows, HeavyEnv, HourlyWorkflow, SETTLE_READINGS};

const HEAD: &str = "1111111111111111111111111111111111111111";

struct FakeEnv {
  now:     u64,
  queues:  HashMap<&'static str, VecDeque<Result<Vec<Value>, String>>>,
  queried: Vec<HourlyWorkflow>,
  pauses:  Vec<Duration>,
}

impl FakeEnv {
  fn new(now: u64) -> Self {
    Self { now, queues: HashMap::new(), queried: Vec::new(), pauses: Vec::new() }
  }

  fn push_runs(&mut self, workflow: HourlyWorkflow, runs: Vec<Value>) {
    self.queues.entry(workflow.key()).or_default().push_back(Ok(runs));
  }

  fn push_err(&mut self, workflow: HourlyWorkflow, msg: &str) {
    self.queues.entry(workflow.key()).or_default().push_back(Err(msg.to_owned()));
  }
}

impl HeavyEnv for FakeEnv {
  fn runs(&mut self, workflow: HourlyWorkflow) -> Result<Vec<Value>, Box<dyn Error>> {
    self.queried.push(workflow);
    let queue = self.queues.entry(workflow.key()).or_default();
    match queue.pop_front() {
      | Some(Ok(runs)) => Ok(runs),
      | Some(Err(msg)) => Err(msg.into()),
      | None => Ok(Vec::new()),
    }
  }

  fn now(&self) -> Result<u64, Box<dyn Error>> {
    Ok(self.now)
  }

  fn pause(&mut self, duration: Duration) {
    self.pauses.push(duration);
  }
}

fn bot_dispatch(title: &str, head: &str, status: &str, conclusion: Option<&str>, started: &str) -> Value {
  json!({
    "head_branch": "main",
    "event": "workflow_dispatch",
    "display_title": title,
    "triggering_actor": {"login": "github-actions[bot]"},
    "status": status,
    "conclusion": conclusion,
    "head_sha": head,
    "created_at": started,
    "run_started_at": started,
  })
}

fn cron_run(head: &str, status: &str, conclusion: Option<&str>, started: &str) -> Value {
  json!({
    "head_branch": "main",
    "event": "schedule",
    "status": status,
    "conclusion": conclusion,
    "head_sha": head,
    "created_at": started,
    "run_started_at": started,
  })
}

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
    bot_dispatch("CI hourly 1111", HEAD, "completed", Some("failure"), "2026-12-18T19:00:00Z"),
  ];
  assert_eq!(
    last_run(HourlyWorkflow::Ci, &runs, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Failed, interval_elapsed: true }),
  );
  assert_eq!(last_run(HourlyWorkflow::Ci, &runs[..2], HEAD, now).unwrap(), None);
  let running = vec![cron_run("2222222222222222222222222222222222222222", "queued", None, "2026-12-18T19:30:00Z")];
  assert_eq!(
    last_run(HourlyWorkflow::Ci, &running, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: false, outcome: LastOutcome::Running, interval_elapsed: false }),
  );
}

#[test]
fn lean_and_quint_recognize_schedule_and_bot_dispatch_without_ci_title() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let lean_runs = vec![
    json!({"head_branch": "main", "event": "workflow_dispatch", "display_title": "Lean Verify",
      "triggering_actor": {"login": "someone"}, "status": "completed", "conclusion": "success",
      "head_sha": HEAD, "run_started_at": "2026-12-18T19:59:00Z"}),
    bot_dispatch("Lean Verify", HEAD, "queued", None, "2026-12-18T19:55:00Z"),
  ];
  assert_eq!(
    last_run(HourlyWorkflow::Lean, &lean_runs, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, interval_elapsed: false }),
  );
  // Both hourly and weekly schedule runs of quint-verify.yml have event=schedule on main.
  let quint_runs = vec![cron_run(HEAD, "in_progress", None, "2026-12-18T19:23:00Z")];
  assert_eq!(
    last_run(HourlyWorkflow::Quint, &quint_runs, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, interval_elapsed: false }),
  );
}

#[test]
fn the_next_round_reads_the_run_a_round_dispatched_as_running_and_skips() {
  let now = epoch("2026-12-18T20:00:30Z").unwrap();
  let before = vec![bot_dispatch(
    "CI hourly 0000",
    "0000000000000000000000000000000000000000",
    "completed",
    Some("success"),
    "2026-12-18T19:00:00Z",
  )];
  let seen = last_run(HourlyWorkflow::Ci, &before, HEAD, now).unwrap();
  assert!(heavy_run_due(seen), "the first round finds the run due: {seen:?}");
  let mut after = vec![bot_dispatch(&format!("CI hourly {HEAD}"), HEAD, "queued", None, "2026-12-18T20:00:10Z")];
  after.extend(before);
  let seen = last_run(HourlyWorkflow::Ci, &after, HEAD, now).unwrap();
  assert_eq!(seen, Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, interval_elapsed: false }));
  assert!(!heavy_run_due(seen), "the second round skips");
}

#[test]
fn due_now_decides_each_workflow_independently_through_seam() {
  let now = epoch("2026-12-18T20:00:30Z").unwrap();
  let mut env = FakeEnv::new(now);
  // Simulate ci.yml dispatch having failed (no recent ci run), while lean was delivered by cron
  // and quint was dispatched by the previous round.
  env.push_runs(HourlyWorkflow::Ci, Vec::new());
  env.push_runs(HourlyWorkflow::Lean, vec![cron_run(HEAD, "completed", Some("success"), "2026-12-18T19:17:00Z")]);
  env.push_runs(HourlyWorkflow::Quint, vec![bot_dispatch(
    "Quint Verify",
    HEAD,
    "queued",
    None,
    "2026-12-18T19:59:00Z",
  )]);

  let verdicts = due_now(&mut env, HEAD).unwrap();
  assert_eq!(verdicts, HourlyVerdicts { ci: true, lean: false, quint: false });
  assert_eq!(env.queried, vec![HourlyWorkflow::Ci, HourlyWorkflow::Lean, HourlyWorkflow::Quint]);
}

#[test]
fn settle_waits_for_every_started_workflow_without_real_waits() {
  let now = epoch("2026-12-18T20:01:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  // Reading 1: lean is already listed, quint is not yet listed.
  env.push_runs(HourlyWorkflow::Lean, vec![bot_dispatch("Lean Verify", HEAD, "queued", None, "2026-12-18T20:00:10Z")]);
  env.push_runs(HourlyWorkflow::Quint, Vec::new());
  // Reading 2: only quint is polled again and is now listed.
  env.push_runs(HourlyWorkflow::Quint, vec![bot_dispatch(
    "Quint Verify",
    HEAD,
    "queued",
    None,
    "2026-12-18T20:00:12Z",
  )]);

  // Simulate ci.yml dispatch having failed, so settle only waits on lean and quint.
  settle_workflows(&mut env, HEAD, &[HourlyWorkflow::Lean, HourlyWorkflow::Quint], SETTLE_READINGS).unwrap();
  assert_eq!(env.queried, vec![HourlyWorkflow::Lean, HourlyWorkflow::Quint, HourlyWorkflow::Quint]);
  assert_eq!(env.pauses, vec![Duration::from_secs(1)]);
}

#[test]
fn settle_fails_after_max_readings_naming_unlisted_workflows() {
  let now = epoch("2026-12-18T20:01:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  // lean appears on reading 1; ci never appears across 3 readings.
  env.push_runs(HourlyWorkflow::Ci, Vec::new());
  env.push_runs(HourlyWorkflow::Lean, vec![bot_dispatch("Lean Verify", HEAD, "queued", None, "2026-12-18T20:00:10Z")]);
  env.push_runs(HourlyWorkflow::Ci, Vec::new());
  env.push_runs(HourlyWorkflow::Ci, Vec::new());

  let err = settle_workflows(&mut env, HEAD, &[HourlyWorkflow::Ci, HourlyWorkflow::Lean], 3).unwrap_err().to_string();
  assert!(err.contains("ci"), "expected ci in error: {err}");
  assert!(!err.contains("lean"), "settled lean should not be listed as missing: {err}");
  assert_eq!(env.pauses, vec![Duration::from_secs(1), Duration::from_secs(2)]);
}

#[test]
fn settle_rejects_empty_started_list_and_propagates_listing_errors() {
  let now = epoch("2026-12-18T20:01:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  assert!(settle_workflows(&mut env, HEAD, &[], 3).is_err());

  env.push_err(HourlyWorkflow::Ci, "api 502");
  let err = settle_workflows(&mut env, HEAD, &[HourlyWorkflow::Ci], 3).unwrap_err().to_string();
  assert!(err.contains("api 502"), "{err}");
  assert!(env.pauses.is_empty());
}

#[test]
fn decide_all_parses_per_workflow_cases() {
  let args =
    vec!["ci=none:same:0".to_owned(), "lean=running:same:0".to_owned(), "quint=succeeded:changed:55".to_owned()];
  assert_eq!(decide_all(&args).unwrap(), HourlyVerdicts { ci: true, lean: false, quint: true });
}
