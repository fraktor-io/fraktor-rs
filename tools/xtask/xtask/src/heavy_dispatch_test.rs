// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{HashMap, VecDeque},
  error::Error,
  fs,
  path::Path,
  process::Command,
  time::Duration,
};

use serde_json::{json, Value};
use tempfile::tempdir;
use workflows_domain::heavy::{heavy_run_due, HourlyVerdicts, LastHeavyRun, LastOutcome};

use super::{
  decide_snapshot, epoch, find_last_run, settle_workflows, DecisionSnapshot, HeavyEnv, HourlyWorkflow, RunsPage,
  SETTLE_READINGS,
};

const HEAD: &str = "1111111111111111111111111111111111111111";

struct FakeEnv {
  now:           u64,
  pr_ci_busy:    bool,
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
      pr_ci_busy: false,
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

  fn pr_ci_busy(&mut self) -> Result<bool, Box<dyn Error>> {
    Ok(self.pr_ci_busy)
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
    json!({"name": "check-lints", "status": "completed", "conclusion": "success"}),
    json!({"name": "windows", "status": "completed", "conclusion": "skipped"}),
    json!({"name": "id-allocator", "status": "completed", "conclusion": "skipped"}),
    json!({"name": "kernel-no-std", "status": "completed", "conclusion": "success"}),
  ]
}

/// The jobs of a daily run whose heavy jobs the gate deferred.
fn ci_daily_platform_jobs() -> Vec<Value> {
  vec![
    json!({"name": "check-lints", "status": "completed", "conclusion": "skipped"}),
    json!({"name": "windows", "status": "completed", "conclusion": "success"}),
    json!({"name": "id-allocator", "status": "completed", "conclusion": "success"}),
    json!({"name": "execution-host-link-check", "status": "completed", "conclusion": "success"}),
  ]
}

fn lean_jobs() -> Vec<Value> {
  vec![
    json!({"name": "Detect Lean Changes", "status": "completed", "conclusion": "success"}),
    json!({"name": "Lean proofs", "status": "completed", "conclusion": "success"}),
  ]
}

fn quint_hourly_jobs() -> Vec<Value> {
  vec![
    json!({"name": "Quint Verify (hourly 1/24)", "status": "completed", "conclusion": "success"}),
    json!({"name": "Quint Verify (Full ${{ matrix.label }})", "status": "completed", "conclusion": "skipped"}),
  ]
}

fn quint_weekly_full_jobs() -> Vec<Value> {
  vec![
    json!({"name": "Quint Full specs", "status": "completed", "conclusion": "success"}),
    json!({"name": "Quint Verify (Full 1/32)", "status": "completed", "conclusion": "success"}),
    json!({"name": "Quint Verify (hourly 1/24)", "status": "completed", "conclusion": "skipped"}),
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
  let runs = vec![
    // A person's dispatch and a branch run never count as the hourly run.
    json!({"id": 1, "head_branch": "main", "event": "workflow_dispatch", "display_title": "CI hourly x",
      "triggering_actor": {"login": "someone"}, "status": "completed", "conclusion": "success",
      "head_sha": HEAD, "run_started_at": "2026-12-18T19:59:00Z"}),
    json!({"id": 2, "head_branch": "topic", "event": "schedule", "status": "completed", "conclusion": "success",
      "head_sha": HEAD, "run_started_at": "2026-12-18T19:58:00Z"}),
    bot_dispatch(3, "CI hourly 1111", HEAD, "completed", Some("failure"), "2026-12-18T17:00:00Z"),
  ];
  env.push_runs(HourlyWorkflow::Ci, runs.clone());
  assert_eq!(
    find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Failed, minutes: 180 }),
  );
  env.push_runs(HourlyWorkflow::Ci, runs[..2].to_vec());
  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap(), None);

  env.set_jobs(4, ci_hourly_jobs());
  env.push_runs(
    HourlyWorkflow::Ci,
    vec![cron_run(4, "2222222222222222222222222222222222222222", "queued", None, "2026-12-18T19:30:00Z")],
  );
  assert_eq!(
    find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: false, outcome: LastOutcome::Running, minutes: 30 }),
  );
}

#[test]
fn non_hourly_schedules_do_not_suppress_hourly_runs() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let mut env = FakeEnv::new(now);

  // Weekly Quint Full schedule succeeded 5 minutes ago on the same HEAD; no hourly Quint run exists.
  env.set_jobs(101, quint_weekly_full_jobs());
  env.push_runs(HourlyWorkflow::Quint, vec![cron_run(101, HEAD, "completed", Some("success"), "2026-12-18T19:55:00Z")]);

  // Daily CI platform schedule (`17 3 * * *`) succeeded 5 minutes ago on the same HEAD; no hourly CI run exists.
  env.set_jobs(102, ci_daily_platform_jobs());
  env.push_runs(HourlyWorkflow::Ci, vec![cron_run(102, HEAD, "completed", Some("success"), "2026-12-18T19:55:00Z")]);

  // Lean has only an hourly schedule (`17 * * * *`), which succeeded 5 minutes ago and suppresses
  // Lean.
  env.set_jobs(103, lean_jobs());
  env.push_runs(HourlyWorkflow::Lean, vec![cron_run(103, HEAD, "completed", Some("success"), "2026-12-18T19:55:00Z")]);

  // Neither ci.yml nor Quint Verify has an hourly run, and one round starts only the first of them.
  let snapshot = decide_snapshot(&mut env, HEAD).unwrap();
  assert_eq!(snapshot.verdicts, HourlyVerdicts { ci: true, lean: false, quint: false });
  env.push_runs(HourlyWorkflow::Quint, vec![cron_run(101, HEAD, "completed", Some("success"), "2026-12-18T19:55:00Z")]);
  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Quint, HEAD, now).unwrap(), None);

  // A bot-dispatched Quint Full run also does not suppress hourly Quint shards.
  env.set_jobs(104, quint_weekly_full_jobs());
  env.push_runs(
    HourlyWorkflow::Quint,
    vec![bot_dispatch(104, "Quint Verify", HEAD, "completed", Some("success"), "2026-12-18T19:55:00Z")],
  );
  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Quint, HEAD, now).unwrap(), None);
}

#[test]
fn lean_and_quint_recognize_hourly_schedule_and_bot_dispatch() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  env.push_runs(HourlyWorkflow::Lean, vec![
    json!({"id": 10, "head_branch": "main", "event": "workflow_dispatch", "display_title": "Lean Verify",
      "triggering_actor": {"login": "someone"}, "status": "completed", "conclusion": "success",
      "head_sha": HEAD, "run_started_at": "2026-12-18T19:59:00Z"}),
    bot_dispatch(11, "Lean Verify", HEAD, "queued", None, "2026-12-18T19:55:00Z"),
  ]);
  assert_eq!(
    find_last_run(&mut env, HourlyWorkflow::Lean, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, minutes: 5 }),
  );

  // Hourly Quint schedule run with active hourly shards is recognized, skipping an earlier weekly Full run.
  env.set_jobs(12, quint_weekly_full_jobs());
  env.set_jobs(13, quint_hourly_jobs());
  env.push_runs(HourlyWorkflow::Quint, vec![
    cron_run(12, HEAD, "completed", Some("success"), "2026-12-18T19:50:00Z"),
    cron_run(13, HEAD, "in_progress", None, "2026-12-18T19:23:00Z"),
  ]);
  assert_eq!(
    find_last_run(&mut env, HourlyWorkflow::Quint, HEAD, now).unwrap(),
    Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, minutes: 37 }),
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
  assert_eq!(found, Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, minutes: 20 }));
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
  assert_eq!(seen, Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, minutes: 0 }));
  assert!(!heavy_run_due(seen), "the second round skips");
}

#[test]
fn decide_snapshot_waits_for_a_running_workflow_and_captures_schedule_ids() {
  let now = epoch("2026-12-18T20:00:30Z").unwrap();
  let mut env = FakeEnv::new(now);
  env.set_schedule_id(HourlyWorkflow::Ci, 501);
  env.set_schedule_id(HourlyWorkflow::Lean, 502);
  env.set_schedule_id(HourlyWorkflow::Quint, 503);
  env.set_jobs(502, lean_jobs());
  env.push_runs(HourlyWorkflow::Ci, Vec::new());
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
  // Quint Verify is running, so ci.yml waits for a later round although it never ran.
  assert_eq!(snapshot, DecisionSnapshot {
    verdicts:          HourlyVerdicts { ci: false, lean: false, quint: false },
    ci_schedule_id:    501,
    lean_schedule_id:  502,
    quint_schedule_id: 503,
  });
  assert_eq!(env.queried_pages, vec![
    (HourlyWorkflow::Ci, 1),
    (HourlyWorkflow::Lean, 1),
    (HourlyWorkflow::Quint, 1),
  ]);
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

fn dispatch_step_script(step_id: &str) -> String {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let raw = fs::read(repo.join(".github/workflows/heavy-dispatch.yml")).unwrap();
  let doc: Value = pr_signal_yaml::parse(&raw).unwrap();
  doc["jobs"]["dispatch"]["steps"]
    .as_array()
    .unwrap()
    .iter()
    .find(|step| step["id"] == step_id)
    .unwrap()["run"]
    .as_str()
    .unwrap()
    .to_owned()
}

/// The committed stand-in for `gh`, which answers from the files in `$MOCK`.
/// A test must not run a file it has just written: a child that another test forks at that moment
/// still holds it open for writing (`ETXTBSY`, #2337).
const STUBS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/heavy-dispatch-stubs");

fn run_dispatch_script(
  step_id: &str,
  last_schedule_id: &str,
  runs_json: &str,
  jobs_json: &str,
  workflow_run_exit: i32,
) -> (bool, String, String) {
  let dir = tempdir().unwrap();
  let calls = dir.path().join("calls.log");
  let output_file = dir.path().join("github_output");
  fs::write(&output_file, "").unwrap();
  fs::write(dir.path().join("jobs.json"), format!("{jobs_json}\n")).unwrap();
  fs::write(dir.path().join("runs.json"), format!("{runs_json}\n")).unwrap();
  fs::write(dir.path().join("workflow-run-exit"), workflow_run_exit.to_string()).unwrap();

  let path = format!("{STUBS}:{}", std::env::var("PATH").unwrap());
  let script = dispatch_step_script(step_id);
  let status = Command::new("bash")
    .args(["-eo", "pipefail", "-c", &script])
    .env("PATH", path)
    .env("MOCK", dir.path())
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
fn dispatch_script_skips_when_late_hourly_schedule_appears_but_not_for_weekly_or_daily() {
  // Late hourly Lean schedule (id > 100) skips dispatch without recording an attempt.
  let late_run = r#"{"workflow_runs":[{"id":105,"status":"in_progress"}]}"#;
  let (ok, outputs, log) = run_dispatch_script("lean", "100", late_run, r#"{"jobs":[]}"#, 0);
  assert!(ok);
  assert!(outputs.is_empty(), "skipped step must not record attempt: {outputs}");
  assert!(!log.contains("workflow run"), "must not dispatch when late hourly schedule appeared: {log}");

  // Late weekly Quint Full schedule (id > 100, Full jobs) must NOT suppress hourly Quint dispatch.
  let quint_full = serde_json::to_string(&json!({"jobs": quint_weekly_full_jobs()})).unwrap();
  let (ok, outputs, log) = run_dispatch_script("quint", "100", late_run, &quint_full, 0);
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

  // Late daily CI platform schedule (windows active) must NOT suppress hourly CI dispatch.
  let ci_daily = serde_json::to_string(&json!({"jobs": ci_daily_platform_jobs()})).unwrap();
  let (ok, outputs, log) = run_dispatch_script("ci", "100", late_run, &ci_daily, 0);
  assert!(ok);
  assert!(outputs.contains("attempted=true\n"), "{outputs}");
  assert!(outputs.contains("started=true\n"), "{outputs}");
  assert!(log.contains("workflow run ci.yml --ref main -f hourly=true"), "{log}");

  // Late hourly CI schedule (windows skipped) DOES suppress dispatch.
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
  env.push_runs(
    HourlyWorkflow::Quint,
    vec![
      cron_run(205, HEAD, "completed", Some("success"), "2026-12-18T19:59:00Z"),
      bot_dispatch(206, "Quint Verify", HEAD, "completed", Some("cancelled"), "2026-12-18T19:58:00Z"),
    ],
  );
  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap(), None);
  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Quint, HEAD, now).unwrap(), None);

  // Once jobs materialize as daily CI platform / weekly Quint Full, the next round classifies them
  // as non-hourly and dispatches.
  env.set_jobs(201, ci_daily_platform_jobs());
  env.set_jobs(203, quint_weekly_full_jobs());
  env.push_runs(HourlyWorkflow::Ci, vec![cron_run(201, HEAD, "in_progress", None, "2026-12-18T19:59:00Z")]);
  env.push_runs(HourlyWorkflow::Quint, vec![cron_run(203, HEAD, "in_progress", None, "2026-12-18T19:59:00Z")]);
  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap(), None);
  assert_eq!(find_last_run(&mut env, HourlyWorkflow::Quint, HEAD, now).unwrap(), None);
}

#[test]
fn dispatch_script_defers_for_non_completed_empty_job_schedules_but_not_completed_ones() {
  let empty_jobs = r#"{"jobs":[]}"#;
  for step_id in ["lean", "quint", "ci"] {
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
    assert_eq!(outputs.contains("started=true\n"), step_id != "lean", "only Quint Net needs the run: {outputs}");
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
fn busy_pull_request_ci_defers_every_workflow_until_one_is_overdue() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let old_head = "2222222222222222222222222222222222222222";
  for (started, overdue) in [("2026-12-18T08:01:00Z", false), ("2026-12-18T08:00:00Z", true)] {
    let mut env = FakeEnv::new(now);
    env.pr_ci_busy = true;
    for (workflow, id) in [(HourlyWorkflow::Ci, 10), (HourlyWorkflow::Lean, 20), (HourlyWorkflow::Quint, 30)] {
      env.set_schedule_id(workflow, id);
    }
    env.set_jobs(21, lean_jobs());
    env.set_jobs(31, quint_hourly_jobs());
    let run = |id, started| bot_dispatch(id, "CI hourly 2222", old_head, "completed", Some("success"), started);
    env.push_runs(HourlyWorkflow::Ci, vec![run(11, "2026-12-18T10:00:00Z")]);
    env.push_runs(HourlyWorkflow::Lean, vec![run(21, started)]);
    env.push_runs(HourlyWorkflow::Quint, vec![run(31, "2026-12-18T12:00:00Z")]);
    assert_eq!(decide_snapshot(&mut env, HEAD).unwrap(), DecisionSnapshot {
      verdicts:          HourlyVerdicts { ci: false, lean: overdue, quint: false },
      ci_schedule_id:    10,
      lean_schedule_id:  20,
      quint_schedule_id: 30,
    });
  }
}

/// The heavy and the other jobs of a cron run of `step_id` whose gate deferred the heavy ones.
fn deferred_jobs(step_id: &str) -> Vec<Value> {
  match step_id {
    | "ci" => ci_daily_platform_jobs(),
    | "lean" => vec![
      json!({"name": "Detect Lean Changes", "conclusion": "success"}),
      json!({"name": "Lean proofs", "conclusion": "skipped"}),
    ],
    | _ => vec![
      json!({"name": "Defer scheduled Quint Verify when PR CI is waiting", "conclusion": "success"}),
      json!({"name": "Quint Verify (hourly 1/24)", "conclusion": "skipped"}),
    ],
  }
}

#[test]
fn a_deferred_cron_run_neither_covers_the_slot_nor_blocks_a_dispatch() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  for workflow in HourlyWorkflow::ALL {
    let step_id = workflow.key();
    let mut env = FakeEnv::new(now);
    env.set_jobs(301, deferred_jobs(step_id));
    env.set_jobs(300, [ci_hourly_jobs(), lean_jobs(), quint_hourly_jobs()].concat());
    env.push_runs(workflow, vec![
      cron_run(301, HEAD, "completed", Some("success"), "2026-12-18T19:50:00Z"),
      cron_run(300, HEAD, "completed", Some("failure"), "2026-12-18T06:00:00Z"),
    ]);
    assert_eq!(
      find_last_run(&mut env, workflow, HEAD, now).unwrap(),
      Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Failed, minutes: 840 }),
      "{step_id}: the last run is the one whose heavy jobs ran",
    );

    let newer = r#"{"workflow_runs":[{"id":105,"status":"completed"}]}"#;
    let jobs = json!({"jobs": deferred_jobs(step_id)}).to_string();
    let (ok, outputs, log) = run_dispatch_script(step_id, "100", newer, &jobs, 0);
    assert!(ok, "{step_id}");
    assert!(outputs.contains("attempted=true\n"), "{step_id}: {outputs}");
    assert!(log.contains("workflow run"), "{step_id}: {log}");
  }
}

#[test]
fn a_daily_run_covers_the_slot_only_when_its_heavy_jobs_ran() {
  let now = epoch("2026-12-18T20:00:00Z").unwrap();
  let mut env = FakeEnv::new(now);
  let ran = json!({"name": "check-lints", "status": "completed", "conclusion": "success"});
  let running = json!({"name": "check-lints", "status": "in_progress", "conclusion": null});
  for (heavy, status, conclusion, outcome) in
    [(ran, "completed", Some("success"), LastOutcome::Succeeded), (running, "in_progress", None, LastOutcome::Running)]
  {
    let platform = json!({"name": "windows", "status": "completed", "conclusion": "success"});
    env.set_jobs(401, vec![platform.clone(), heavy.clone()]);
    env.push_runs(HourlyWorkflow::Ci, vec![cron_run(401, HEAD, status, conclusion, "2026-12-18T19:50:00Z")]);
    assert_eq!(
      find_last_run(&mut env, HourlyWorkflow::Ci, HEAD, now).unwrap(),
      Some(LastHeavyRun { same_head: true, outcome, minutes: 10 }),
    );
    let newer = json!({"workflow_runs": [{"id": 105, "status": status}]}).to_string();
    let jobs = json!({"jobs": [platform, heavy]}).to_string();
    let (ok, outputs, log) = run_dispatch_script("ci", "100", &newer, &jobs, 0);
    assert!(ok && outputs.is_empty() && !log.contains("workflow run"), "{outputs} {log}");
  }
}
