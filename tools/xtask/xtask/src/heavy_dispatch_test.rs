// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{HashMap, VecDeque},
  error::Error,
  fs,
  os::unix::fs::PermissionsExt,
  path::Path,
  process::Command,
  time::Duration,
};

use serde_json::{json, Value};
use tempfile::tempdir;
use workflows_domain::{
  cadence::parse_crons_to_week,
  contract::{PLATFORM_SCHEDULE, QUINT_VERIFY_FULL_SCHEDULE},
  heavy::{heavy_run_due, HourlyVerdicts, LastHeavyRun, LastOutcome},
  start_policy::{DeferReason, NextException, QueueRead, StartDecision},
};

use super::{
  decide_all, decide_heavy_dispatch_workflow, decide_schedule_gate, decide_snapshot, epoch, find_last_run_inner,
  next_exception_at, parse_self_run_id, settle_workflows, DecisionSnapshot, HeavyEnv, HourlyWorkflow, RunsPage,
  CI_DAILY_EXCEPTION_SECS, QUINT_WEEKLY_EXCEPTION_SECS, SETTLE_READINGS,
};

fn find_last_run(
  env: &mut impl HeavyEnv,
  workflow: HourlyWorkflow,
  head: &str,
  now: u64,
) -> Result<Option<LastHeavyRun>, Box<dyn Error>> {
  Ok(find_last_run_inner(env, workflow, head, now, None)?.1)
}

const HEAD: &str = "1111111111111111111111111111111111111111";

struct FakeEnv {
  now:           u64,
  queue:         QueueRead,
  pages:         HashMap<&'static str, VecDeque<Result<RunsPage, String>>>,
  jobs:          HashMap<u64, Result<Vec<Value>, String>>,
  schedule_ids:  HashMap<&'static str, u64>,
  queried_pages: Vec<(HourlyWorkflow, usize)>,
  queried_jobs:  Vec<u64>,
  pauses:        Vec<Duration>,
}

impl FakeEnv {
  fn new(now: u64) -> Self {
    Self {
      now,
      queue: QueueRead::Ok { queued_pr: 0, queued_mq: 0, in_progress_pr: 0 },
      pages: HashMap::new(),
      jobs: HashMap::new(),
      schedule_ids: HashMap::new(),
      queried_pages: Vec::new(),
      queried_jobs: Vec::new(),
      pauses: Vec::new(),
    }
  }

  fn push_runs(&mut self, workflow: HourlyWorkflow, runs: Vec<Value>) {
    self.push_page(workflow, runs, false);
  }

  fn push_page(&mut self, workflow: HourlyWorkflow, runs: Vec<Value>, has_next: bool) {
    self.pages.entry(workflow.key()).or_default().push_back(Ok(RunsPage { runs, has_next }));
  }

  fn push_err(&mut self, workflow: HourlyWorkflow, msg: &str) {
    self.pages.entry(workflow.key()).or_default().push_back(Err(msg.to_owned()));
  }

  fn set_jobs(&mut self, run_id: u64, jobs: Vec<Value>) {
    self.jobs.insert(run_id, Ok(jobs));
  }

  fn set_schedule_id(&mut self, workflow: HourlyWorkflow, id: u64) {
    self.schedule_ids.insert(workflow.key(), id);
  }
}

impl HeavyEnv for FakeEnv {
  fn runs_page(&mut self, workflow: HourlyWorkflow, page: usize) -> Result<RunsPage, Box<dyn Error>> {
    self.queried_pages.push((workflow, page));
    let queue = self.pages.entry(workflow.key()).or_default();
    match queue.pop_front() {
      | Some(Ok(page)) => Ok(page),
      | Some(Err(msg)) => Err(msg.into()),
      | None => Ok(RunsPage { runs: Vec::new(), has_next: false }),
    }
  }

  fn run_jobs(&mut self, run_id: u64) -> Result<Vec<Value>, Box<dyn Error>> {
    self.queried_jobs.push(run_id);
    match self.jobs.get(&run_id) {
      | Some(Ok(jobs)) => Ok(jobs.clone()),
      | Some(Err(msg)) => Err(msg.clone().into()),
      | None => Ok(Vec::new()),
    }
  }

  fn latest_schedule_id(&mut self, workflow: HourlyWorkflow) -> Result<u64, Box<dyn Error>> {
    Ok(self.schedule_ids.get(workflow.key()).copied().unwrap_or(0))
  }

  fn read_queue(&mut self) -> QueueRead {
    self.queue
  }

  fn now(&self) -> Result<u64, Box<dyn Error>> {
    Ok(self.now)
  }

  fn pause(&mut self, duration: Duration) {
    self.pauses.push(duration);
  }
}

fn bot_dispatch(id: u64, title: &str, head: &str, status: &str, conclusion: Option<&str>, started: &str) -> Value {
  json!({
    "id": id,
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

fn cron_run(id: u64, head: &str, status: &str, conclusion: Option<&str>, started: &str) -> Value {
  json!({
    "id": id,
    "head_branch": "main",
    "event": "schedule",
    "status": status,
    "conclusion": conclusion,
    "head_sha": head,
    "created_at": started,
    "run_started_at": started,
  })
}

fn pr_run(id: u64, head: &str, started: &str) -> Value {
  json!({
    "id": id,
    "head_branch": "main",
    "event": "merge_group",
    "status": "completed",
    "conclusion": "success",
    "head_sha": head,
    "created_at": started,
    "run_started_at": started,
  })
}

fn ci_hourly_jobs() -> Vec<Value> {
  vec![
    json!({"name": "check", "status": "completed", "conclusion": "success"}),
    json!({"name": "windows", "status": "completed", "conclusion": "skipped"}),
    json!({"name": "id-allocator", "status": "completed", "conclusion": "skipped"}),
    json!({"name": "kernel-no-std", "status": "completed", "conclusion": "success"}),
  ]
}

fn ci_daily_platform_jobs() -> Vec<Value> {
  vec![
    json!({"name": "check", "status": "completed", "conclusion": "success"}),
    json!({"name": "windows", "status": "completed", "conclusion": "success"}),
    json!({"name": "id-allocator", "status": "completed", "conclusion": "success"}),
    json!({"name": "execution-host-link-check", "status": "completed", "conclusion": "success"}),
  ]
}

fn quint_hourly_jobs() -> Vec<Value> {
  vec![
    json!({"name": "Quint Verify (hourly 1/14)", "status": "completed", "conclusion": "success"}),
    json!({"name": "Quint Verify (Full ${{ matrix.label }})", "status": "completed", "conclusion": "skipped"}),
  ]
}

fn quint_weekly_full_jobs() -> Vec<Value> {
  vec![
    json!({"name": "Quint Full specs", "status": "completed", "conclusion": "success"}),
    json!({"name": "Quint Verify (Full 1/32)", "status": "completed", "conclusion": "success"}),
    json!({"name": "Quint Verify (hourly 1/14)", "status": "completed", "conclusion": "skipped"}),
  ]
}

fn lean_proofs_jobs() -> Vec<Value> {
  vec![
    json!({"name": "Detect Lean Changes", "status": "completed", "conclusion": "success"}),
    json!({"name": "Lean proofs", "status": "completed", "conclusion": "success"}),
  ]
}

fn lean_deferred_jobs() -> Vec<Value> {
  vec![
    json!({"name": "Defer scheduled Lean Verify when PR CI is waiting", "status": "completed", "conclusion": "success"}),
    json!({"name": "Detect Lean Changes", "status": "completed", "conclusion": "success"}),
    json!({"name": "Lean proofs", "status": "completed", "conclusion": "skipped"}),
  ]
}

fn ci_deferred_jobs() -> Vec<Value> {
  vec![
    json!({"name": "schedule-gate", "status": "completed", "conclusion": "success"}),
    json!({"name": "check", "status": "completed", "conclusion": "skipped"}),
  ]
}

#[test]
fn epoch_reads_github_timestamps() {
  assert_eq!(epoch("1970-01-01T00:00:00Z").unwrap(), 0);
  assert_eq!(epoch("2026-12-18T18:17:00Z").unwrap(), 1_797_617_820);
  assert!(epoch("2026-12-18 18:17:00").is_err());
}

#[test]
fn last_run_is_the_newest_hourly_schedule_or_trusted_hourly_dispatch_on_main() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  // Every negative run carries active heavy jobs so each is excluded for its own filter reason
  // (human actor, non-main branch, non-hourly title, non-schedule/non-dispatch event).
  for id in [1, 2, 3, 5, 6] {
    env.set_jobs(id, ci_hourly_jobs());
  }
  let runs = vec![
    // A person's dispatch, a branch run, a non-hourly bot dispatch, and a merge_group run never
    // count as the hourly run even when heavy jobs ran.
    json!({"id": 1, "head_branch": "main", "event": "workflow_dispatch", "display_title": "CI hourly x",
      "triggering_actor": {"login": "someone"}, "status": "completed", "conclusion": "success",
      "head_sha": HEAD, "run_started_at": "2026-12-18T19:59:00Z"}),
    json!({"id": 2, "head_branch": "topic", "event": "schedule", "status": "completed", "conclusion": "success",
      "head_sha": HEAD, "run_started_at": "2026-12-18T19:58:00Z"}),
    bot_dispatch(5, "CI", HEAD, "completed", Some("success"), "2026-12-18T19:57:00Z"),
    pr_run(6, HEAD, "2026-12-18T19:56:00Z"),
    bot_dispatch(3, "CI hourly 1111", HEAD, "completed", Some("failure"), "2026-12-18T17:00:00Z"),
  ];
  env.push_runs(HourlyWorkflow::Ci, runs.clone());
  assert_eq!(
    find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Failed, interval_elapsed: true }),
  );
  env.push_runs(HourlyWorkflow::Ci, runs[..4].to_vec());
  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap(), None);

  env.set_jobs(4, ci_hourly_jobs());
  env.push_runs(HourlyWorkflow::Ci, vec![cron_run(
    4,
    "2222222222222222222222222222222222222222",
    "queued",
    None,
    "2026-12-18T19:30:00Z",
  )]);
  assert_eq!(
    find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: false, outcome: LastOutcome::Running, interval_elapsed: false }),
  );
}

#[test]
fn exception_runs_count_as_previous_starts_and_suppress_non_exception_runs_within_175m() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let mut env = FakeEnv::new(now);

  // Weekly Quint Full schedule succeeded 5 minutes ago -> counts as previous start, defers regular
  // Quint.
  env.set_jobs(101, quint_weekly_full_jobs());
  env.push_runs(HourlyWorkflow::Quint, vec![cron_run(101, HEAD, "completed", Some("success"), "2026-12-18T19:55:00Z")]);

  // Daily CI platform schedule (`17 3 * * *`) succeeded 5 minutes ago -> counts as previous start,
  // defers regular CI.
  env.set_jobs(102, ci_daily_platform_jobs());
  env.push_runs(HourlyWorkflow::Ci, vec![cron_run(102, HEAD, "completed", Some("success"), "2026-12-18T19:55:00Z")]);

  // Lean proofs succeeded 5 minutes ago -> counts as previous start, defers regular Lean.
  env.set_jobs(103, lean_proofs_jobs());
  env.push_runs(HourlyWorkflow::Lean, vec![cron_run(103, HEAD, "completed", Some("success"), "2026-12-18T19:55:00Z")]);

  let snapshot = decide_snapshot(&mut env, HEAD).unwrap();
  assert_eq!(snapshot.verdicts, HourlyVerdicts { ci: false, lean: false, quint: false });
}

#[test]
fn lean_and_quint_recognize_started_schedule_and_bot_dispatch() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  env.set_jobs(10, lean_proofs_jobs());
  env.push_runs(HourlyWorkflow::Lean, vec![
    json!({"id": 10, "head_branch": "main", "event": "workflow_dispatch", "display_title": "Lean Verify",
      "triggering_actor": {"login": "someone"}, "status": "completed", "conclusion": "success",
      "head_sha": HEAD, "run_started_at": "2026-12-18T19:59:00Z"}),
    bot_dispatch(11, "Lean Verify", HEAD, "queued", None, "2026-12-18T19:55:00Z"),
  ]);
  assert_eq!(
    find_last_run(&mut env, HourlyWorkflow::Lean, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, interval_elapsed: false }),
  );

  // Weekly Full run counts as a previous heavy start when it is the newest started run.
  env.set_jobs(12, quint_weekly_full_jobs());
  env.set_jobs(13, quint_hourly_jobs());
  env.push_runs(HourlyWorkflow::Quint, vec![
    cron_run(12, HEAD, "completed", Some("success"), "2026-12-18T19:50:00Z"),
    cron_run(13, HEAD, "in_progress", None, "2026-12-18T19:23:00Z"),
  ]);
  assert_eq!(
    find_last_run(&mut env, HourlyWorkflow::Quint, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Succeeded, interval_elapsed: false }),
  );
}

#[test]
fn pagination_finds_hourly_run_beyond_first_100_entries() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  let page1: Vec<Value> = (1..=100).map(|i| pr_run(1000 + i, HEAD, "2026-12-18T19:59:00Z")).collect();
  let page2 = vec![bot_dispatch(900, &format!("CI hourly {HEAD}"), HEAD, "in_progress", None, "2026-12-18T19:40:00Z")];
  env.push_page(HourlyWorkflow::Ci, page1, true);
  env.push_page(HourlyWorkflow::Ci, page2, false);

  let found = find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap();
  assert_eq!(found, Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, interval_elapsed: false }));
  assert!(!heavy_run_due(found));
  assert_eq!(env.queried_pages, vec![(HourlyWorkflow::Ci, 1), (HourlyWorkflow::Ci, 2)]);
}

#[test]
fn pagination_stops_on_first_page_when_hourly_run_is_found() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  env.push_page(
    HourlyWorkflow::Ci,
    vec![bot_dispatch(901, &format!("CI hourly {HEAD}"), HEAD, "queued", None, "2026-12-18T19:58:00Z")],
    true,
  );
  env.push_page(HourlyWorkflow::Ci, Vec::new(), false);

  let found = find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap();
  assert!(found.is_some());
  assert_eq!(env.queried_pages, vec![(HourlyWorkflow::Ci, 1)]);
}

#[test]
fn the_next_round_reads_the_run_a_round_dispatched_as_running_and_skips() {
  let now = epoch("2026-12-18T20:00:30Z").unwrap();
  let mut env = FakeEnv::new(now);
  env.set_jobs(20, ci_hourly_jobs());
  let before = vec![bot_dispatch(
    20,
    "CI hourly 0000",
    "0000000000000000000000000000000000000000",
    "completed",
    Some("success"),
    "2026-12-18T17:00:00Z",
  )];
  env.push_runs(HourlyWorkflow::Ci, before.clone());
  let seen = find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap();
  assert!(heavy_run_due(seen), "the first round finds the run due: {seen:?}");

  let mut after = vec![bot_dispatch(21, &format!("CI hourly {HEAD}"), HEAD, "queued", None, "2026-12-18T20:00:10Z")];
  after.extend(before);
  env.push_runs(HourlyWorkflow::Ci, after);
  let seen = find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap();
  assert_eq!(seen, Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, interval_elapsed: false }));
  assert!(!heavy_run_due(seen), "the second round skips");
}

#[test]
fn decide_snapshot_decides_each_workflow_independently_and_captures_schedule_ids() {
  let now = epoch("2026-12-18T20:00:30Z").unwrap();
  let mut env = FakeEnv::new(now);
  env.set_schedule_id(HourlyWorkflow::Ci, 501);
  env.set_schedule_id(HourlyWorkflow::Lean, 502);
  env.set_schedule_id(HourlyWorkflow::Quint, 503);
  env.push_runs(HourlyWorkflow::Ci, Vec::new());
  env.set_jobs(502, lean_proofs_jobs());
  env.push_runs(HourlyWorkflow::Lean, vec![cron_run(502, HEAD, "completed", Some("success"), "2026-12-18T19:17:00Z")]);
  env.set_jobs(504, quint_hourly_jobs());
  env.push_runs(HourlyWorkflow::Quint, vec![bot_dispatch(
    504,
    "Quint Verify",
    HEAD,
    "queued",
    None,
    "2026-12-18T19:59:00Z",
  )]);

  let snapshot = decide_snapshot(&mut env, HEAD).unwrap();
  assert_eq!(snapshot, DecisionSnapshot {
    verdicts:          HourlyVerdicts { ci: true, lean: false, quint: false },
    ci_schedule_id:    501,
    lean_schedule_id:  502,
    quint_schedule_id: 503,
  });
  assert_eq!(env.queried_pages, vec![(HourlyWorkflow::Ci, 1), (HourlyWorkflow::Lean, 1), (HourlyWorkflow::Quint, 1),]);
}

#[test]
fn settle_waits_for_every_attempted_workflow_without_real_waits() {
  let now = epoch("2026-12-18T20:01:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  // Reading 1: lean is already listed, quint is not yet listed.
  env.push_runs(HourlyWorkflow::Lean, vec![bot_dispatch(
    601,
    "Lean Verify",
    HEAD,
    "queued",
    None,
    "2026-12-18T20:00:10Z",
  )]);
  env.push_runs(HourlyWorkflow::Quint, Vec::new());
  // Reading 2: only quint is polled again and is now listed (freshly queued with empty jobs).
  env.push_runs(HourlyWorkflow::Quint, vec![bot_dispatch(
    602,
    "Quint Verify",
    HEAD,
    "queued",
    None,
    "2026-12-18T20:00:12Z",
  )]);

  settle_workflows(&mut env, HEAD, &[HourlyWorkflow::Lean, HourlyWorkflow::Quint], SETTLE_READINGS).unwrap();
  assert_eq!(env.queried_pages, vec![
    (HourlyWorkflow::Lean, 1),
    (HourlyWorkflow::Quint, 1),
    (HourlyWorkflow::Quint, 1),
  ]);
  assert_eq!(env.pauses, vec![Duration::from_secs(1)]);
}

#[test]
fn settle_fails_after_max_readings_naming_unlisted_workflows() {
  let now = epoch("2026-12-18T20:01:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  env.push_runs(HourlyWorkflow::Ci, Vec::new());
  env.push_runs(HourlyWorkflow::Lean, vec![bot_dispatch(
    701,
    "Lean Verify",
    HEAD,
    "queued",
    None,
    "2026-12-18T20:00:10Z",
  )]);
  env.push_runs(HourlyWorkflow::Ci, Vec::new());
  env.push_runs(HourlyWorkflow::Ci, Vec::new());

  let err = settle_workflows(&mut env, HEAD, &[HourlyWorkflow::Ci, HourlyWorkflow::Lean], 3).unwrap_err().to_string();
  assert!(err.contains("ci"), "expected ci in error: {err}");
  assert!(!err.contains("lean"), "settled lean should not be listed as missing: {err}");
  assert_eq!(env.pauses, vec![Duration::from_secs(1), Duration::from_secs(2)]);
}

#[test]
fn settle_rejects_empty_attempted_list_and_propagates_listing_errors() {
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
    vec!["ci=none:same:0".to_owned(), "lean=running:same:0".to_owned(), "quint=succeeded:changed:175".to_owned()];
  assert_eq!(decide_all(&args).unwrap(), HourlyVerdicts { ci: true, lean: false, quint: true });
}

fn dispatch_step_script(step_id: &str) -> String {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let raw = fs::read(repo.join(".github/workflows/heavy-dispatch.yml")).unwrap();
  let doc: Value = pr_signal_yaml::parse(&raw).unwrap();
  doc["jobs"]["dispatch"]["steps"].as_array().unwrap().iter().find(|step| step["id"] == step_id).unwrap()["run"]
    .as_str()
    .unwrap()
    .to_owned()
}

fn run_dispatch_script(
  step_id: &str,
  last_schedule_id: &str,
  runs_json: &str,
  jobs_json: &str,
  workflow_run_exit: i32,
) -> (bool, String, String) {
  let dir = tempdir().unwrap();
  let bin = dir.path().join("bin");
  fs::create_dir(&bin).unwrap();
  let calls = dir.path().join("calls.log");
  let output_file = dir.path().join("github_output");
  fs::write(&output_file, "").unwrap();
  let gh = bin.join("gh");
  fs::write(
    &gh,
    format!(
      "#!/usr/bin/env bash\nset -euo pipefail\necho \"$*\" >> '{}'\nif [[ \"$1\" == api && \"$2\" == */jobs* ]]; then\n  printf '%s\\n' '{}'\n  exit 0\nfi\nif [[ \"$1\" == api ]]; then\n  printf '%s\\n' '{}'\n  exit 0\nfi\nif [[ \"$1\" == workflow && \"$2\" == run ]]; then\n  if [[ {} -ne 0 ]]; then\n    exit {}\n  fi\n  echo 'https://github.com/org/repo/actions/runs/999'\n  exit 0\nfi\nexit 1\n",
      calls.display(),
      jobs_json.replace('\'', "'\\''"),
      runs_json.replace('\'', "'\\''"),
      workflow_run_exit,
      workflow_run_exit,
    ),
  )
  .unwrap();
  fs::set_permissions(&gh, fs::Permissions::from_mode(0o755)).unwrap();

  let path = format!("{}:{}", bin.display(), std::env::var("PATH").unwrap());
  let script = dispatch_step_script(step_id);
  let status = Command::new("bash")
    .args(["-eo", "pipefail", "-c", &script])
    .env("PATH", path)
    .env("GH_TOKEN", "test-token")
    .env("GH_REPO", "org/repo")
    .env("LAST_SCHEDULE_ID", last_schedule_id)
    .env("GITHUB_OUTPUT", &output_file)
    .output()
    .unwrap();
  let outputs = fs::read_to_string(&output_file).unwrap();
  let log = fs::read_to_string(&calls).unwrap_or_default();
  (status.status.success(), outputs, log)
}

#[test]
fn dispatch_script_records_attempt_before_gh_workflow_run_fails() {
  let empty_runs = r#"{"workflow_runs":[]}"#;
  let (ok, outputs, log) = run_dispatch_script("ci", "100", empty_runs, r#"{"jobs":[]}"#, 1);
  assert!(!ok, "failed gh workflow run must fail the step");
  assert!(outputs.contains("attempted=true\n"), "attempted must be recorded before dispatch: {outputs}");
  assert!(!outputs.contains("started=true"), "started must not be recorded when dispatch fails: {outputs}");
  assert!(log.contains("workflow run ci.yml --ref main -f hourly=true"), "{log}");
}

#[test]
fn dispatch_script_skips_when_late_started_schedule_appears_but_not_for_deferred_runs() {
  // Late started Lean schedule (id > 100, in_progress) skips dispatch without recording an attempt.
  let late_run = r#"{"workflow_runs":[{"id":105,"status":"in_progress"}]}"#;
  let completed_run = r#"{"workflow_runs":[{"id":105,"status":"completed"}]}"#;
  let (ok, outputs, log) = run_dispatch_script("lean", "100", late_run, r#"{"jobs":[]}"#, 0);
  assert!(ok);
  assert!(outputs.is_empty(), "skipped step must not record attempt: {outputs}");
  assert!(!log.contains("workflow run"), "must not dispatch when late Lean schedule appeared: {log}");

  // Completed deferred Lean schedule (Lean proofs skipped) must NOT suppress dispatch.
  let lean_def = serde_json::to_string(&json!({"jobs": lean_deferred_jobs()})).unwrap();
  let (ok, outputs, log) = run_dispatch_script("lean", "100", completed_run, &lean_def, 0);
  assert!(ok);
  assert!(outputs.contains("attempted=true\n"), "{outputs}");
  assert!(log.contains("workflow run lean-verify.yml --ref main"), "{log}");

  // Late weekly Quint Full schedule (id > 100, Full jobs) DOES suppress hourly Quint dispatch
  // (#2189).
  let quint_full = serde_json::to_string(&json!({"jobs": quint_weekly_full_jobs()})).unwrap();
  let (ok, outputs, log) = run_dispatch_script("quint", "100", completed_run, &quint_full, 0);
  assert!(ok);
  assert!(outputs.is_empty(), "{outputs}");
  assert!(!log.contains("workflow run"), "{log}");

  // Completed deferred Quint schedule (only gate active, hourly skipped) must NOT suppress
  // dispatch.
  let quint_def = serde_json::to_string(&json!({"jobs": [
    {"name": "Defer scheduled Quint Verify when PR CI is waiting", "conclusion": "success"},
    {"name": "Quint Verify (hourly 1/14)", "conclusion": "skipped"},
  ]}))
  .unwrap();
  let (ok, outputs, log) = run_dispatch_script("quint", "100", completed_run, &quint_def, 0);
  assert!(ok);
  assert!(outputs.contains("attempted=true\n"), "{outputs}");
  assert!(outputs.contains("started=true\n"), "{outputs}");
  assert!(log.contains("workflow run quint-verify.yml --ref main"), "{log}");

  // Late hourly Quint schedule (id > 100, hourly shards) DOES suppress dispatch.
  let quint_hourly = serde_json::to_string(&json!({"jobs": quint_hourly_jobs()})).unwrap();
  let (ok, outputs, log) = run_dispatch_script("quint", "100", late_run, &quint_hourly, 0);
  assert!(ok);
  assert!(outputs.is_empty(), "{outputs}");
  assert!(!log.contains("workflow run"), "{log}");

  // Late daily CI platform schedule (windows active) DOES suppress hourly CI dispatch (#2189).
  let ci_daily = serde_json::to_string(&json!({"jobs": ci_daily_platform_jobs()})).unwrap();
  let (ok, outputs, log) = run_dispatch_script("ci", "100", completed_run, &ci_daily, 0);
  assert!(ok);
  assert!(outputs.is_empty(), "{outputs}");
  assert!(!log.contains("workflow run"), "{log}");

  // Completed deferred CI schedule (only schedule-gate active, heavy jobs skipped) must NOT
  // suppress dispatch.
  let ci_def = serde_json::to_string(&json!({"jobs": ci_deferred_jobs()})).unwrap();
  let (ok, outputs, log) = run_dispatch_script("ci", "100", completed_run, &ci_def, 0);
  assert!(ok);
  assert!(outputs.contains("attempted=true\n"), "{outputs}");
  assert!(outputs.contains("started=true\n"), "{outputs}");
  assert!(log.contains("workflow run ci.yml --ref main -f hourly=true"), "{log}");

  // Late hourly CI schedule (heavy jobs active) DOES suppress dispatch.
  let ci_hourly = serde_json::to_string(&json!({"jobs": ci_hourly_jobs()})).unwrap();
  let (ok, outputs, log) = run_dispatch_script("ci", "100", late_run, &ci_hourly, 0);
  assert!(ok);
  assert!(outputs.is_empty(), "{outputs}");
  assert!(!log.contains("workflow run"), "{log}");
}

#[test]
fn non_completed_scheduled_runs_with_empty_jobs_defer_dispatch_until_classified() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  for status in ["queued", "in_progress", "waiting", "pending", "requested"] {
    let mut env = FakeEnv::new(now);
    env.push_runs(HourlyWorkflow::Ci, vec![cron_run(201, HEAD, status, None, "2026-12-18T19:59:00Z")]);
    env.push_runs(HourlyWorkflow::Lean, vec![cron_run(202, HEAD, status, None, "2026-12-18T19:59:00Z")]);
    env.push_runs(HourlyWorkflow::Quint, vec![cron_run(203, HEAD, status, None, "2026-12-18T19:59:00Z")]);

    let snapshot = decide_snapshot(&mut env, HEAD).unwrap();
    assert_eq!(
      snapshot.verdicts,
      HourlyVerdicts { ci: false, lean: false, quint: false },
      "non-completed scheduled run with empty jobs ({status}) must defer dispatch",
    );
  }

  // Completed scheduled or bot-dispatched runs with empty jobs remain non-hourly and do not
  // suppress dispatch.
  let mut env = FakeEnv::new(now);
  env.push_runs(HourlyWorkflow::Ci, vec![cron_run(204, HEAD, "completed", Some("failure"), "2026-12-18T19:59:00Z")]);
  env.push_runs(HourlyWorkflow::Quint, vec![
    cron_run(205, HEAD, "completed", Some("success"), "2026-12-18T19:59:00Z"),
    bot_dispatch(206, "Quint Verify", HEAD, "completed", Some("cancelled"), "2026-12-18T19:58:00Z"),
  ]);
  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap(), None);
  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Quint, HEAD, now).unwrap(), None);

  // Once jobs materialize as daily CI platform / weekly Quint Full, they count as active starts.
  env.set_jobs(201, ci_daily_platform_jobs());
  env.set_jobs(203, quint_weekly_full_jobs());
  env.push_runs(HourlyWorkflow::Ci, vec![cron_run(201, HEAD, "in_progress", None, "2026-12-18T19:59:00Z")]);
  env.push_runs(HourlyWorkflow::Quint, vec![cron_run(203, HEAD, "in_progress", None, "2026-12-18T19:59:00Z")]);
  assert_eq!(
    find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, interval_elapsed: false }),
  );
  assert_eq!(
    find_last_run(&mut env, HourlyWorkflow::Quint, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, interval_elapsed: false }),
  );
}

#[test]
fn dispatch_script_defers_for_non_completed_empty_job_schedules_but_not_completed_ones() {
  let empty_jobs = r#"{"jobs":[]}"#;
  for step_id in ["quint", "ci"] {
    for status in ["queued", "in_progress", "waiting", "pending", "requested"] {
      for run_id in [99, 105] {
        let runs = json!({"workflow_runs": [{"id": run_id, "status": status}]}).to_string();
        let (ok, outputs, log) = run_dispatch_script(step_id, "100", &runs, empty_jobs, 0);
        assert!(ok, "{step_id} ({status}, id={run_id}) failed");
        assert!(
          outputs.is_empty(),
          "{step_id} ({status}, id={run_id}) must defer without recording attempt: {outputs}",
        );
        assert!(!log.contains("workflow run"), "{step_id} ({status}, id={run_id}) must not dispatch: {log}");
      }
    }

    // A newer completed schedule with empty jobs remains non-hourly and still dispatches.
    let completed_empty = r#"{"workflow_runs":[{"id":105,"status":"completed"}]}"#;
    let (ok, outputs, log) = run_dispatch_script(step_id, "100", completed_empty, empty_jobs, 0);
    assert!(ok, "{step_id} completed empty run failed");
    assert!(outputs.contains("attempted=true\n"), "{step_id} must dispatch for completed empty run: {outputs}");
    assert!(outputs.contains("started=true\n"), "{step_id} must record started: {outputs}");
    assert!(log.contains("workflow run"), "{step_id} must invoke gh workflow run: {log}");

    // When a completed empty run precedes a queued empty run, the queued run still defers dispatch.
    let mixed = r#"{"workflow_runs":[{"id":106,"status":"completed"},{"id":105,"status":"queued"}]}"#;
    let (ok, outputs, log) = run_dispatch_script(step_id, "100", mixed, empty_jobs, 0);
    assert!(ok, "{step_id} mixed runs failed");
    assert!(outputs.is_empty(), "{step_id} mixed runs must defer: {outputs}");
    assert!(!log.contains("workflow run"), "{step_id} mixed runs must not dispatch: {log}");
  }
}

#[test]
fn decide_snapshot_defers_all_workflows_when_pr_ci_is_busy() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  env.queue = QueueRead::Ok { queued_pr: 1, queued_mq: 0, in_progress_pr: 0 };
  env.set_schedule_id(HourlyWorkflow::Ci, 10);
  env.set_schedule_id(HourlyWorkflow::Lean, 20);
  env.set_schedule_id(HourlyWorkflow::Quint, 30);
  let snapshot = decide_snapshot(&mut env, HEAD).unwrap();
  assert_eq!(snapshot, DecisionSnapshot {
    verdicts:          HourlyVerdicts { ci: false, lean: false, quint: false },
    ci_schedule_id:    10,
    lean_schedule_id:  20,
    quint_schedule_id: 30,
  });
  assert!(env.queried_pages.is_empty(), "must skip workflow listing when PR CI is busy");
}

#[test]
fn deferred_gate_only_runs_are_not_counted_as_previous_starts() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let quint_deferred = vec![
    json!({"name": "Defer scheduled Quint Verify when PR CI is waiting", "conclusion": "success"}),
    json!({"name": "Quint Verify (hourly 1/14)", "conclusion": "skipped"}),
  ];
  let mut env = FakeEnv::new(now);
  env.set_jobs(301, ci_deferred_jobs());
  env.set_jobs(302, lean_deferred_jobs());
  env.set_jobs(303, quint_deferred);
  env.push_runs(HourlyWorkflow::Ci, vec![cron_run(301, HEAD, "completed", Some("success"), "2026-12-18T19:50:00Z")]);
  env.push_runs(HourlyWorkflow::Lean, vec![cron_run(302, HEAD, "completed", Some("success"), "2026-12-18T19:50:00Z")]);
  env.push_runs(HourlyWorkflow::Quint, vec![cron_run(303, HEAD, "completed", Some("success"), "2026-12-18T19:50:00Z")]);

  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap(), None);
  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Lean, HEAD, now).unwrap(), None);
  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Quint, HEAD, now).unwrap(), None);
}

#[test]
fn schedule_gate_excludes_self_run_and_fails_closed_on_unreadable_queue_or_history() {
  assert_eq!(parse_self_run_id(None), None);
  assert_eq!(parse_self_run_id(Some("")), None);
  assert_eq!(parse_self_run_id(Some("not-a-number")), None);
  assert_eq!(parse_self_run_id(Some("0")), None);
  assert_eq!(parse_self_run_id(Some("999")), Some(999));

  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  // Self run is in_progress with empty jobs; excluding self_run_id=999 must allow Start.
  env.push_runs(HourlyWorkflow::Lean, vec![cron_run(999, HEAD, "in_progress", None, "2026-12-18T19:59:30Z")]);
  assert_eq!(
    decide_schedule_gate(&mut env, HourlyWorkflow::Lean, Some("57 */3 * * *"), Some(999)),
    StartDecision::Start
  );

  // Another in-progress run (999 != self_run_id=1000) defers as LastStartRunning.
  env.push_runs(HourlyWorkflow::Lean, vec![cron_run(999, HEAD, "in_progress", None, "2026-12-18T19:59:30Z")]);
  assert_eq!(
    decide_schedule_gate(&mut env, HourlyWorkflow::Lean, Some("57 */3 * * *"), Some(1000)),
    StartDecision::Defer(DeferReason::LastStartRunning),
  );

  // Missing or unparseable GITHUB_RUN_ID fails closed without querying history.
  let mut env_no_id = FakeEnv::new(now);
  assert_eq!(
    decide_schedule_gate(&mut env_no_id, HourlyWorkflow::Lean, Some("57 */3 * * *"), None),
    StartDecision::Defer(DeferReason::LastStartUnreadable),
  );
  assert!(env_no_id.queried_pages.is_empty(), "must fail closed before querying runs");

  // Unreadable queue fails closed to QueueUnreadable.
  let mut env_q = FakeEnv::new(now);
  env_q.queue = QueueRead::Unreadable;
  assert_eq!(
    decide_schedule_gate(&mut env_q, HourlyWorkflow::Lean, Some("57 */3 * * *"), Some(999)),
    StartDecision::Defer(DeferReason::QueueUnreadable),
  );

  // Unreadable run history fails closed to LastStartUnreadable.
  let mut env_h = FakeEnv::new(now);
  env_h.push_err(HourlyWorkflow::Lean, "api 502");
  assert_eq!(
    decide_schedule_gate(&mut env_h, HourlyWorkflow::Lean, Some("57 */3 * * *"), Some(999)),
    StartDecision::Defer(DeferReason::LastStartUnreadable),
  );
}

#[test]
fn uncompleted_runs_with_undecided_verdict_count_as_running_and_settle_immediately() {
  let now = epoch("2026-12-18T20:00:10Z").unwrap();

  // 1) Lean schedule: only Detect Lean Changes & Veil spec checks materialized (no Lean proofs
  //    yet).
  let lean_early_jobs = vec![
    json!({"name": "Detect Lean Changes", "status": "in_progress", "conclusion": null}),
    json!({"name": "Veil spec checks", "status": "queued", "conclusion": null}),
  ];
  let mut env_lean = FakeEnv::new(now);
  env_lean.set_jobs(601, lean_early_jobs.clone());
  env_lean.push_runs(HourlyWorkflow::Lean, vec![cron_run(601, HEAD, "in_progress", None, "2026-12-18T20:00:00Z")]);
  assert_eq!(
    decide_schedule_gate(&mut env_lean, HourlyWorkflow::Lean, Some("57 */3 * * *"), Some(699)),
    StartDecision::Defer(DeferReason::LastStartRunning),
  );
  env_lean.push_runs(HourlyWorkflow::Lean, vec![cron_run(601, HEAD, "in_progress", None, "2026-12-18T20:00:00Z")]);
  let q = env_lean.queue;
  let (due, dec) = decide_heavy_dispatch_workflow(&mut env_lean, HourlyWorkflow::Lean, HEAD, q, now);
  assert!(!due);
  assert_eq!(dec, StartDecision::Defer(DeferReason::LastStartRunning));

  // settle counts a freshly dispatched Lean run immediately before Lean proofs materializes.
  let mut env_settle = FakeEnv::new(now);
  env_settle.set_jobs(602, lean_early_jobs);
  env_settle.push_runs(HourlyWorkflow::Lean, vec![bot_dispatch(
    602,
    "Lean Verify",
    HEAD,
    "in_progress",
    None,
    "2026-12-18T20:00:00Z",
  )]);
  settle_workflows(&mut env_settle, HEAD, &[HourlyWorkflow::Lean], SETTLE_READINGS).unwrap();
  assert!(env_settle.pauses.is_empty(), "settle must recognize Lean dispatch on the first reading");

  // 2) CI schedule: schedule-gate is in_progress, windows/id-allocator already skipped.
  let mut env_ci = FakeEnv::new(now);
  env_ci.set_jobs(603, vec![
    json!({"name": "schedule-gate", "status": "in_progress", "conclusion": null}),
    json!({"name": "windows", "status": "completed", "conclusion": "skipped"}),
    json!({"name": "id-allocator", "status": "completed", "conclusion": "skipped"}),
  ]);
  env_ci.push_runs(HourlyWorkflow::Ci, vec![cron_run(603, HEAD, "in_progress", None, "2026-12-18T20:00:00Z")]);
  let q = env_ci.queue;
  let (due, dec) = decide_heavy_dispatch_workflow(&mut env_ci, HourlyWorkflow::Ci, HEAD, q, now);
  assert!(!due);
  assert_eq!(dec, StartDecision::Defer(DeferReason::LastStartRunning));

  // CI bot workflow_dispatch: schedule-gate and pr-ci-jobs are skipped before heavy jobs appear.
  env_ci.set_jobs(604, vec![
    json!({"name": "schedule-gate", "status": "completed", "conclusion": "skipped"}),
    json!({"name": "pr-ci-jobs", "status": "completed", "conclusion": "skipped"}),
  ]);
  env_ci.push_runs(HourlyWorkflow::Ci, vec![bot_dispatch(
    604,
    "CI hourly 1111",
    HEAD,
    "in_progress",
    None,
    "2026-12-18T20:00:00Z",
  )]);
  let q = env_ci.queue;
  let (due, dec) = decide_heavy_dispatch_workflow(&mut env_ci, HourlyWorkflow::Ci, HEAD, q, now);
  assert!(!due);
  assert_eq!(dec, StartDecision::Defer(DeferReason::LastStartRunning));

  // 3) Quint schedule: gate is in_progress, Quint Full specs already skipped, hourly not listed
  //    yet.
  let mut env_quint = FakeEnv::new(now);
  env_quint.set_jobs(605, vec![
    json!({"name": "Defer scheduled Quint Verify when PR CI is waiting", "status": "in_progress", "conclusion": null}),
    json!({"name": "Quint Full specs", "status": "completed", "conclusion": "skipped"}),
  ]);
  env_quint.push_runs(HourlyWorkflow::Quint, vec![cron_run(605, HEAD, "in_progress", None, "2026-12-18T20:00:00Z")]);
  let q = env_quint.queue;
  let (due, dec) = decide_heavy_dispatch_workflow(&mut env_quint, HourlyWorkflow::Quint, HEAD, q, now);
  assert!(!due);
  assert_eq!(dec, StartDecision::Defer(DeferReason::LastStartRunning));

  // 4) CI: any non-completed qualifying run counts as Running (covering the window after
  //    schedule-gate completes before heavy jobs materialize); once completed with only
  //    schedule-gate active, it is not counted. Lean and Quint exclude deferred runs as soon as
  //    their heavy job entries appear as skipped.
  let mut env_def = FakeEnv::new(now);
  env_def.set_jobs(606, ci_deferred_jobs());
  env_def.set_jobs(607, lean_deferred_jobs());
  env_def.set_jobs(608, vec![
    json!({"name": "Defer scheduled Quint Verify when PR CI is waiting", "status": "completed", "conclusion": "success"}),
    json!({"name": "Quint Full specs", "status": "completed", "conclusion": "skipped"}),
    json!({"name": "Quint Verify (hourly 1/14)", "status": "completed", "conclusion": "skipped"}),
  ]);
  env_def.push_runs(HourlyWorkflow::Ci, vec![cron_run(606, HEAD, "in_progress", None, "2026-12-18T19:59:00Z")]);
  env_def.push_runs(HourlyWorkflow::Lean, vec![cron_run(607, HEAD, "in_progress", None, "2026-12-18T19:59:00Z")]);
  env_def.push_runs(HourlyWorkflow::Quint, vec![cron_run(608, HEAD, "in_progress", None, "2026-12-18T19:59:00Z")]);
  assert_eq!(
    find_last_run(&mut env_def, HourlyWorkflow::Ci, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, interval_elapsed: false }),
  );
  assert_eq!(find_last_run(&mut env_def, HourlyWorkflow::Lean, HEAD, now).unwrap(), None);
  assert_eq!(find_last_run(&mut env_def, HourlyWorkflow::Quint, HEAD, now).unwrap(), None);

  // Once the deferred CI run completes, it is not counted as a previous start.
  env_def.push_runs(HourlyWorkflow::Ci, vec![cron_run(
    606,
    HEAD,
    "completed",
    Some("success"),
    "2026-12-18T19:59:00Z",
  )]);
  assert_eq!(find_last_run(&mut env_def, HourlyWorkflow::Ci, HEAD, now).unwrap(), None);
}

#[test]
fn ci_daily_exception_and_schedule_gate_next_exception_match_contract() {
  // Exception seconds must match contract.rs cron strings exactly.
  let ci_week = parse_crons_to_week(&[PLATFORM_SCHEDULE]).unwrap();
  for day in &ci_week.days {
    assert_eq!(day.count, 1);
    assert_eq!(u64::from(day.minutes[0]) * 60, CI_DAILY_EXCEPTION_SECS);
  }
  let quint_week = parse_crons_to_week(&[QUINT_VERIFY_FULL_SCHEDULE]).unwrap();
  assert_eq!(quint_week.days[6].count, 1);
  assert_eq!(6 * 86_400 + u64::from(quint_week.days[6].minutes[0]) * 60, QUINT_WEEKLY_EXCEPTION_SECS);

  // CI next_exception_at around 03:17 UTC.
  let t_0021 = epoch("2026-12-18T00:21:00Z").unwrap();
  let t_0023 = epoch("2026-12-18T00:23:00Z").unwrap();
  let t_0300 = epoch("2026-12-18T03:00:00Z").unwrap();
  let t_0317 = epoch("2026-12-18T03:17:00Z").unwrap();
  assert_eq!(next_exception_at(HourlyWorkflow::Ci, t_0021), NextException::Minutes(176));
  assert_eq!(next_exception_at(HourlyWorkflow::Ci, t_0023), NextException::Minutes(174));
  assert_eq!(next_exception_at(HourlyWorkflow::Ci, t_0300), NextException::Minutes(17));
  assert_eq!(next_exception_at(HourlyWorkflow::Ci, t_0317), NextException::Minutes(1_440));

  // schedule-gate starts CI daily exception (17 3 * * *) even when PR CI is queued.
  let mut env_ex = FakeEnv::new(t_0317);
  env_ex.queue = QueueRead::Ok { queued_pr: 4, queued_mq: 1, in_progress_pr: 3 };
  assert_eq!(
    decide_schedule_gate(&mut env_ex, HourlyWorkflow::Ci, Some(PLATFORM_SCHEDULE), Some(901)),
    StartDecision::Start,
  );

  // schedule-gate enforces next_exception_at for non-exception CI schedules (00:23Z = 174m before
  // 03:17Z).
  let mut env_close = FakeEnv::new(t_0023);
  assert_eq!(
    decide_schedule_gate(&mut env_close, HourlyWorkflow::Ci, Some("17 0,6,9,12,15,18,21 * * *"), Some(902)),
    StartDecision::Defer(DeferReason::TooCloseToNextException),
  );
  // 00:21Z (176m before 03:17Z) is allowed when queue and history are clear.
  let mut env_ok = FakeEnv::new(t_0021);
  assert_eq!(
    decide_schedule_gate(&mut env_ok, HourlyWorkflow::Ci, Some("17 0,6,9,12,15,18,21 * * *"), Some(903)),
    StartDecision::Start,
  );

  // schedule-gate also enforces next_exception_at for non-exception Quint schedules (Sat 18:32Z).
  let sat_1832 = epoch("2026-12-19T18:32:00Z").unwrap();
  let mut env_q = FakeEnv::new(sat_1832);
  assert_eq!(
    decide_schedule_gate(&mut env_q, HourlyWorkflow::Quint, Some("37 0,3,6,9,12,15,21 * * 6"), Some(904)),
    StartDecision::Defer(DeferReason::TooCloseToNextException),
  );
}

#[test]
fn saturday_night_quint_window_defers_before_and_after_weekly_full_with_exact_reasons() {
  // 2026-12-19 is a Saturday.
  // 1) Saturday 18:32 UTC (5 minutes before 18:37 weekly Full) -> TooCloseToNextException.
  let sat_1832 = epoch("2026-12-19T18:32:00Z").unwrap();
  assert_eq!(next_exception_at(HourlyWorkflow::Quint, sat_1832), NextException::Minutes(5));
  let mut env = FakeEnv::new(sat_1832);
  env.push_runs(HourlyWorkflow::Quint, Vec::new());
  let q = env.queue;
  let (due, dec) = decide_heavy_dispatch_workflow(&mut env, HourlyWorkflow::Quint, HEAD, q, sat_1832);
  assert!(!due);
  assert_eq!(dec, StartDecision::Defer(DeferReason::TooCloseToNextException));

  // 2) Saturday 18:40 UTC (3 minutes after 18:37 weekly Full started; still running) ->
  //    LastStartRunning.
  let sat_1840 = epoch("2026-12-19T18:40:00Z").unwrap();
  let mut env = FakeEnv::new(sat_1840);
  env.set_jobs(801, vec![
    json!({"name": "Quint Full specs", "status": "completed", "conclusion": "success"}),
    json!({"name": "Quint Verify (Full 1/32)", "status": "in_progress", "conclusion": null}),
  ]);
  env.push_runs(HourlyWorkflow::Quint, vec![cron_run(801, HEAD, "in_progress", None, "2026-12-19T18:37:00Z")]);
  let q = env.queue;
  let (due, dec) = decide_heavy_dispatch_workflow(&mut env, HourlyWorkflow::Quint, HEAD, q, sat_1840);
  assert!(!due);
  assert_eq!(dec, StartDecision::Defer(DeferReason::LastStartRunning));

  // 3) Saturday 21:11 UTC (154 minutes after 18:37 weekly Full) -> TooSoonSinceLastStart.
  let sat_2111 = epoch("2026-12-19T21:11:00Z").unwrap();
  let mut env = FakeEnv::new(sat_2111);
  env.set_jobs(802, quint_weekly_full_jobs());
  env.push_runs(HourlyWorkflow::Quint, vec![cron_run(802, HEAD, "completed", Some("success"), "2026-12-19T18:37:00Z")]);
  let q = env.queue;
  let (due, dec) = decide_heavy_dispatch_workflow(&mut env, HourlyWorkflow::Quint, HEAD, q, sat_2111);
  assert!(!due);
  assert_eq!(dec, StartDecision::Defer(DeferReason::TooSoonSinceLastStart));

  // 4) Weekly Full itself (37 18 * * 6) always starts even when PR CI is queued.
  let mut env_ex = FakeEnv::new(sat_1840);
  env_ex.queue = QueueRead::Ok { queued_pr: 5, queued_mq: 2, in_progress_pr: 4 };
  assert_eq!(
    decide_schedule_gate(&mut env_ex, HourlyWorkflow::Quint, Some("37 18 * * 6"), Some(803)),
    StartDecision::Start,
  );
}

#[test]
fn dispatch_script_agrees_with_rust_is_started_heavy_run_across_all_workflows() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let cases: Vec<(HourlyWorkflow, &str, &str, Vec<Value>)> = vec![
    // CI: non-completed runs always count as started (including gate-only while running); completed
    // deferred runs do not; completed hourly and daily platform runs do.
    (HourlyWorkflow::Ci, "ci-in-progress-empty", "in_progress", vec![]),
    (HourlyWorkflow::Ci, "ci-in-progress-gate-running", "in_progress", vec![
      json!({"name": "schedule-gate", "status": "in_progress", "conclusion": null}),
      json!({"name": "windows", "status": "completed", "conclusion": "skipped"}),
    ]),
    (HourlyWorkflow::Ci, "ci-in-progress-gate-done-deferred", "in_progress", ci_deferred_jobs()),
    (HourlyWorkflow::Ci, "ci-completed-deferred", "completed", ci_deferred_jobs()),
    (HourlyWorkflow::Ci, "ci-completed-hourly", "completed", ci_hourly_jobs()),
    (HourlyWorkflow::Ci, "ci-completed-daily-platform", "completed", ci_daily_platform_jobs()),
    (HourlyWorkflow::Ci, "ci-completed-empty", "completed", vec![]),
    // Lean: non-completed without Lean proofs counts as started; Lean proofs skipped does not (even
    // if run is still finishing); active Lean proofs counts.
    (HourlyWorkflow::Lean, "lean-in-progress-empty", "in_progress", vec![]),
    (HourlyWorkflow::Lean, "lean-in-progress-early-changes", "in_progress", vec![
      json!({"name": "Detect Lean Changes", "status": "in_progress", "conclusion": null}),
    ]),
    (HourlyWorkflow::Lean, "lean-in-progress-deferred", "in_progress", lean_deferred_jobs()),
    (HourlyWorkflow::Lean, "lean-completed-deferred", "completed", lean_deferred_jobs()),
    (HourlyWorkflow::Lean, "lean-completed-proofs", "completed", lean_proofs_jobs()),
    (HourlyWorkflow::Lean, "lean-completed-empty", "completed", vec![]),
    // Quint: non-completed without hourly entry counts as started (even if gate is running and Full
    // is skipped); hourly skipped does not; active hourly or Full counts.
    (HourlyWorkflow::Quint, "quint-in-progress-empty", "in_progress", vec![]),
    (HourlyWorkflow::Quint, "quint-in-progress-gate-running", "in_progress", vec![
      json!({"name": "Defer scheduled Quint Verify when PR CI is waiting", "status": "in_progress", "conclusion": null}),
      json!({"name": "Quint Full specs", "status": "completed", "conclusion": "skipped"}),
    ]),
    (HourlyWorkflow::Quint, "quint-in-progress-deferred", "in_progress", vec![
      json!({"name": "Defer scheduled Quint Verify when PR CI is waiting", "status": "completed", "conclusion": "success"}),
      json!({"name": "Quint Full specs", "status": "completed", "conclusion": "skipped"}),
      json!({"name": "Quint Verify (hourly 1/14)", "status": "completed", "conclusion": "skipped"}),
    ]),
    (HourlyWorkflow::Quint, "quint-completed-deferred", "completed", vec![
      json!({"name": "Defer scheduled Quint Verify when PR CI is waiting", "status": "completed", "conclusion": "success"}),
      json!({"name": "Quint Verify (hourly 1/14)", "status": "completed", "conclusion": "skipped"}),
    ]),
    (HourlyWorkflow::Quint, "quint-completed-hourly", "completed", quint_hourly_jobs()),
    (HourlyWorkflow::Quint, "quint-completed-weekly-full", "completed", quint_weekly_full_jobs()),
    (HourlyWorkflow::Quint, "quint-completed-empty", "completed", vec![]),
  ];

  for (workflow, label, status, jobs) in cases {
    let mut env = FakeEnv::new(now);
    env.set_jobs(105, jobs.clone());
    let conclusion = if status == "completed" { Some("success") } else { None };
    env.push_runs(workflow, vec![cron_run(105, HEAD, status, conclusion, "2026-12-18T19:55:00Z")]);
    let rust_started = find_last_run(&mut env, workflow, HEAD, now).unwrap().is_some();

    let runs_json = json!({"workflow_runs": [{"id": 105, "status": status}]}).to_string();
    let jobs_json = json!({"jobs": jobs}).to_string();
    let (ok, outputs, log) = run_dispatch_script(workflow.key(), "100", &runs_json, &jobs_json, 0);
    assert!(ok, "{label}: dispatch script failed");
    let bash_skipped = outputs.is_empty() && !log.contains("workflow run");
    assert_eq!(
      bash_skipped, rust_started,
      "{label}: heavy-dispatch.yml bash/jq (skipped={bash_skipped}) diverged from Rust is_started_heavy_run (started={rust_started})",
    );
  }
}
