// SPDX-License-Identifier: Apache-2.0
#![cfg(unix)]
use std::{
  cell::RefCell,
  collections::BTreeSet,
  env, fs,
  io::{ErrorKind, Write},
  path::{Path, PathBuf},
  process::{id, Command, Output, Stdio},
  rc::Rc,
  sync::atomic::{AtomicUsize, Ordering},
  thread,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use workflow_verify::xtask_cli;

#[path = "merge_group_gate/delivery.rs"]
mod delivery;
#[path = "merge_group_gate/net.rs"]
mod net;

use delivery::{Delivery, DeliveryView, GH_ECHO, GH_FAILS};
use net::{FinishedRun, Net, NetView};

// (event, docs_only, draft, dispatch_quint, due, ci, check, fast_gates, docs_check, full_check,
// quint_ran, quint_specs, changes, should_run, full_needed, verify_pr, verify_full,
// lean_should_run, lean_verify, mg_preflight, mg_tests, shard1, shard2, all_accounted,
// pr_quint_mbt_mode)
type Row = (
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
  &'static str,
);

const SCENARIOS: [Row; 10] = [
  (
    "merge_group", "false", "false", "false", "true",
    "success", "skipped", "success", "skipped", "false",
    "false", "false", "success", "true", "true", "skipped", "skipped",
    "true", "success", "success", "success", "success", "success", "true", "on",
  ),
  (
    "merge_group", "true", "false", "false", "false",
    "success", "skipped", "skipped", "success", "false",
    "false", "false", "success", "false", "false", "skipped", "skipped",
    "false", "skipped", "skipped", "skipped", "skipped", "skipped", "false", "on",
  ),
  (
    "merge_group", "false", "false", "false", "true",
    "success", "skipped", "success", "skipped", "false",
    "false", "false", "success", "true", "false", "skipped", "skipped",
    "false", "skipped", "failure", "success", "success", "success", "true", "on",
  ),
  (
    "merge_group", "false", "false", "false", "true",
    "success", "skipped", "success", "skipped", "false",
    "false", "false", "success", "true", "true", "failure", "skipped",
    "false", "skipped", "success", "success", "success", "success", "true", "on",
  ),
  (
    "pull_request", "false", "false", "false", "true",
    "success", "success", "success", "skipped", "true",
    "true", "true", "success", "true", "true", "success", "success",
    "true", "success", "skipped", "skipped", "success", "success", "true", "on",
  ),
  (
    "pull_request", "false", "false", "false", "true",
    "success", "success", "success", "skipped", "true",
    "false", "false", "success", "true", "true", "skipped", "skipped",
    "true", "skipped", "skipped", "skipped", "success", "skipped", "false", "on",
  ),
  (
    "pull_request", "false", "true", "false", "true",
    "success", "skipped", "success", "skipped", "false",
    "false", "false", "success", "true", "true", "skipped", "skipped",
    "true", "skipped", "skipped", "skipped", "skipped", "skipped", "false", "on",
  ),
  (
    "push_main", "false", "false", "false", "true",
    "success", "success", "success", "skipped", "true",
    "true", "true", "success", "true", "true", "skipped", "skipped",
    "true", "success", "skipped", "skipped", "success", "success", "true", "on",
  ),
  (
    "schedule", "false", "false", "false", "true",
    "skipped", "skipped", "skipped", "skipped", "false",
    "false", "false", "skipped", "false", "false", "skipped", "skipped",
    "false", "skipped", "skipped", "skipped", "success", "success", "true", "on",
  ),
  (
    "workflow_dispatch", "false", "false", "true", "false",
    "success", "skipped", "skipped", "skipped", "false",
    "true", "true", "skipped", "false", "false", "skipped", "skipped",
    "false", "skipped", "skipped", "skipped", "skipped", "skipped", "false", "on",
  ),
];

fn cli() -> Command {
  xtask_cli()
}

fn run_cli(args: &[&str]) -> String {
  let out = cli().args(args).output().unwrap();
  assert!(out.status.success(), "cli failed for {:?}: {}", args, String::from_utf8_lossy(&out.stderr));
  String::from_utf8(out.stdout).unwrap().trim().to_string()
}

fn repo_root() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().parent().unwrap().to_path_buf()
}

const URL: &str = "https://github.com/o/r/actions/runs/17";

fn run_metadata(event: &str, main: bool, source: &str, conclusion: &str) -> Value {
  let mut run = json!({
    "id": 17, "run_attempt": 1, "status": "completed", "repository": {"full_name": "o/r"},
    "head_repository": {"full_name": "o/r"}, "head_sha": "a".repeat(40),
    "head_branch": if main { "main" } else { "topic" },
    "event": event, "conclusion": conclusion,
    "path": ".github/workflows/quint-verify.yml", "display_title": "Quint Verify",
    "actor": {"login": if source == "actor" { "human" } else { "github-actions[bot]" }},
    "triggering_actor": {"login": "github-actions[bot]"},
    "jobs": [{"name": "Quint Verify (hourly 5/18)", "conclusion": "failure"}]
  });
  match source {
    | "ci" => {
      run["path"] = json!(".github/workflows/ci.yml");
      run["display_title"] = json!(format!("CI hourly {}", "a".repeat(40)));
    },
    | "trigger" => run["triggering_actor"]["login"] = json!("human"),
    | "title" => run["display_title"] = json!("other"),
    | "full" => run["jobs"] = json!([{"name":"Quint Full specs"}]),
    | "deploy" => run["path"] = json!(".github/workflows/docs-deploy.yml"),
    | "other" => run["path"] = json!(".github/workflows/lean-verify.yml"),
    | "quint" | "actor" => {},
    | other => panic!("unexpected run source {other}"),
  }
  run
}

fn net_cli(url: &str, metadata: &Value) -> Output {
  net_cli_for("o/r", url, metadata)
}

fn net_cli_for(repo: &str, url: &str, metadata: &Value) -> Output {
  let mut child = cli()
    .args(["quint-net", "report", url])
    .env("GITHUB_REPOSITORY", repo)
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()
    .unwrap();
  // The CLI rejects an invalid URL before reading stdin, so the child may close it first.
  match child.stdin.take().unwrap().write_all(metadata.to_string().as_bytes()) {
    | Ok(()) => {},
    | Err(error) if error.kind() == ErrorKind::BrokenPipe => {},
    | Err(error) => panic!("failed to write report metadata: {error}"),
  }
  child.wait_with_output().unwrap()
}

fn reports(metadata: &Value) -> bool {
  let out = net_cli(URL, metadata);
  assert!(out.status.success(), "report failed for {metadata}: {}", String::from_utf8_lossy(&out.stderr));
  let output = String::from_utf8(out.stdout).unwrap();
  assert_eq!(output.lines().nth(1), Some(format!("sha={}", "a".repeat(40)).as_str()), "wrong head");
  match output.lines().next() {
    | Some("report=true") => true,
    | Some("report=false") => false,
    | other => panic!("unexpected report output {other:?}"),
  }
}

#[test]
fn only_the_bound_hourly_attempt_can_publish() {
  let identify = cli().args(["quint-net", "identify", URL]).env("GITHUB_REPOSITORY", "o/r").output().unwrap();
  assert_eq!(identify.stdout, b"id=17\n");
  let mut ci = run_metadata("workflow_dispatch", true, "quint", "failure");
  ci["path"] = json!(".github/workflows/ci.yml");
  ci["display_title"] = json!(format!("CI hourly {}", "a".repeat(40)));
  assert!(reports(&ci));
  for (field, value) in [
    ("display_title", json!("CI branch run main jobs=quint")),
    ("path", json!(".github/workflows/lean-verify.yml")),
    ("triggering_actor", json!({"login":"human"})),
  ] {
    let mut other = ci.clone();
    other[field] = value;
    assert!(!reports(&other), "accepted unrelated {field}");
  }
  for (field, value) in [
    ("id", json!(18)),
    ("run_attempt", json!(2)),
    ("status", json!("in_progress")),
    ("head_sha", json!("untrusted")),
    ("head_repository", json!({"full_name":"fork/r"})),
  ] {
    let mut other = ci.clone();
    other[field] = value;
    let out = net_cli(URL, &other);
    assert_eq!(out.status.code(), Some(1), "accepted invalid {field}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("completed first attempt"), "wrong error for {field}");
  }
  let out = net_cli("https://github.com/fork/r/actions/runs/17", &ci);
  assert_eq!(out.status.code(), Some(1), "accepted foreign URL");
  assert!(String::from_utf8_lossy(&out.stderr).contains("expected a run URL in the current repository"));
}

#[test]
fn hourly_shard_matcher_matches_workflow_matrix_and_rejects_mismatches() {
  let workflow: Value = pr_signal_yaml::parse(include_bytes!("../../../.github/workflows/quint-verify.yml")).unwrap();
  let hourly = &workflow["jobs"]["quint-verify-hourly"];
  let template = hourly["name"].as_str().unwrap();
  let shards: Vec<u64> =
    hourly["strategy"]["matrix"]["shard"].as_array().unwrap().iter().map(|v| v.as_u64().unwrap()).collect();
  assert_eq!(shards, (1..=18).collect::<Vec<_>>(), "quint-verify-hourly matrix must cover 1..=18");

  let base = run_metadata("workflow_dispatch", true, "quint", "failure");
  for shard in &shards {
    let name = template.replace("${{ matrix.shard }}", &shard.to_string());
    let mut run = base.clone();
    run["jobs"] = json!([{"name": name, "conclusion": "failure"}]);
    assert!(reports(&run), "hourly shard job {name:?} from quint-verify.yml must be trusted");
  }

  let mut mixed = base.clone();
  mixed["jobs"] = json!([
    {"name": "Quint Verify (hourly 1/18)", "conclusion": "skipped"},
    {"name": "Quint Verify (hourly 18/18)", "conclusion": "failure"},
  ]);
  assert!(reports(&mixed), "a run with at least one non-skipped hourly shard must be trusted");

  let mut skipped_only = base.clone();
  skipped_only["jobs"] = json!([{"name": "Quint Verify (hourly 1/18)", "conclusion": "skipped"}]);
  assert!(!reports(&skipped_only), "a skipped hourly shard must not satisfy the shard predicate");

  for rejected in [
    "Quint Verify (hourly 0/18)",
    "Quint Verify (hourly 19/18)",
    "Quint Verify (hourly 1/7)",
    "Quint Verify (hourly 5/7)",
    "Quint Verify (hourly 7/7)",
    "Quint Verify (hourly 1/14)",
    "Quint Verify (hourly 1/17)",
    "Quint Verify (hourly 1/19)",
    "Quint Verify (PR, shard 1/7)",
    "Quint Verify (Full 1/32)",
  ] {
    let mut run = base.clone();
    run["jobs"] = json!([{"name": rejected, "conclusion": "failure"}]);
    assert!(!reports(&run), "unexpected hourly shard job {rejected:?} must be rejected");
  }
}

#[test]
fn rejected_url_does_not_require_reading_metadata() {
  let mut metadata = run_metadata("workflow_dispatch", true, "quint", "failure");
  metadata["padding"] = json!("x".repeat(1 << 20));
  let out = net_cli("https://github.com/fork/r/actions/runs/17", &metadata);
  assert_eq!(out.status.code(), Some(1), "accepted foreign URL");
  assert!(String::from_utf8_lossy(&out.stderr).contains("expected a run URL in the current repository"));
}

/// The failed hourly shard ended at 08:28:07 UTC. The earlier skipped Quint Net
/// run at 08:16:44 could not have reported this attempt (#1349).
#[test]
fn hourly_attempt_one_survives_a_successful_rerun() {
  let url = "https://github.com/fraktor-io/fraktor-rs/actions/runs/50464159793";
  let sha = "cfa21ae141d4430f4d90261f269ddd59f3691fa5";
  let mut run = run_metadata("workflow_dispatch", true, "quint", "failure");
  run["id"] = json!(50464159793_u64);
  run["head_sha"] = json!(sha);
  run["repository"] = json!({"full_name":"fraktor-io/fraktor-rs"});
  run["head_repository"] = run["repository"].clone();
  let first = net_cli_for("fraktor-io/fraktor-rs", url, &run);
  assert_eq!(first.status.code(), Some(0));
  assert_eq!(first.stdout, format!("report=true\nsha={sha}\n").as_bytes());
  run["run_attempt"] = json!(2);
  run["conclusion"] = json!("success");
  let later = net_cli_for("fraktor-io/fraktor-rs", url, &run);
  assert_eq!(later.status.code(), Some(1), "a later attempt replaced the failed first attempt");
  assert!(String::from_utf8_lossy(&later.stderr).contains("completed first attempt"));
}

fn install_gh(dir: &Path, script: &str) {
  // Create the script in a child process so this test process never holds a
  // writable descriptor that another test thread's fork can inherit before we
  // execute the stub (ETXTBSY).
  let gh = dir.join("gh");
  let status = Command::new("/bin/sh")
    .args(["-c", "printf '%s' \"$1\" > \"$2\" && chmod 755 \"$2\""])
    .arg("sh")
    .arg(script)
    .arg(&gh)
    .status()
    .unwrap();
  assert!(status.success(), "failed to install gh stub at {}", gh.display());
}

#[test]
fn handoff_stub_is_self_contained() {
  let dir = tempfile::tempdir().unwrap();
  install_gh(dir.path(), GH_ECHO);
  let gh = dir.path().join("gh");
  assert!(
    fs::symlink_metadata(&gh).unwrap().file_type().is_file(),
    "the gh stub must be an executable script, not a link to a host utility"
  );
  let out = Command::new(&gh)
    .env_clear()
    .env("PATH", dir.path())
    .args(["workflow", "run", "quint-net.yml", "--ref", "main", "-f", &format!("run_url={URL}")])
    .output()
    .unwrap();
  assert!(out.status.success(), "gh stub failed: {}", String::from_utf8_lossy(&out.stderr));
  assert_eq!(out.stdout, format!("workflow run quint-net.yml --ref main -f run_url={URL}\n").as_bytes());
  install_gh(dir.path(), GH_FAILS);
  let failed = Command::new(&gh).env_clear().output().unwrap();
  assert_eq!(failed.status.code(), Some(1), "the failing gh stub must exit with status 1");
}

fn workflow(name: &str) -> Value {
  pr_signal_yaml::parse(&fs::read(repo_root().join(".github/workflows").join(name)).unwrap()).unwrap()
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
struct View {
  last_event: String,
  last_report: bool,
  last_ci_quint_runs: bool,
  last_qv_runs: bool,
  last_schedule_full: bool,
  last_tests_run: bool,
  last_shards_complete: bool,
  last_fraktor_gate: String,
  last_quint_gate: String,
  last_lean_gate: String,
  last_downstream_record: bool,
  last_downstream_net: bool,
  last_downstream_readiness: bool,
  delivery: DeliveryView,
  net: NetView,
}

/// Breaks the implementation from the replay step with this index on.
type Fault = (usize, &'static str);

struct Replay {
  index: usize,
  fault: Fault,
  delivery: Delivery,
  net: Net,
  observations: Rc<RefCell<Vec<View>>>,
}

fn pick<T: DeserializeOwned>(step: &Step, name: &str) -> T {
  T::deserialize(step.nondet_picks.get(name).unwrap_or_else(|| panic!("no {name} in the trace")).clone()).unwrap()
}

fn domain(args: &[&str]) -> bool {
  let args: Vec<&str> = ["merge-group-gate"].iter().chain(args).copied().collect();
  run_cli(&args).parse().unwrap()
}

fn gate(args: &[&str]) -> String {
  let args: Vec<&str> = ["merge-group-gate"].iter().chain(args).copied().collect();
  run_cli(&args)
}

impl Replay {
  fn first_view(&self) -> View {
    View {
      last_event: "merge_group".to_owned(),
      last_report: false,
      last_ci_quint_runs: false,
      last_qv_runs: false,
      last_schedule_full: false,
      last_tests_run: false,
      last_shards_complete: false,
      last_fraktor_gate: "pass".to_owned(),
      last_quint_gate: "pass".to_owned(),
      last_lean_gate: "pass".to_owned(),
      last_downstream_record: false,
      last_downstream_net: false,
      last_downstream_readiness: false,
      delivery: self.delivery.view.clone(),
      net: self.net.view.clone(),
    }
  }

  fn metadata(&self, step: &Step, event: &str, fault: &str) -> Value {
    let (source, result): (String, String) = (pick(step, "source"), pick(step, "result"));
    let mut metadata = run_metadata(event, pick(step, "main"), &source, &result);
    if fault == "lose_failure" {
      metadata["conclusion"] = json!("success");
    } else if fault == "ignore_branch" {
      metadata["head_branch"] = json!("main");
    } else if fault == "stale_shard_total" {
      metadata["jobs"] = json!([{"name": "Quint Verify (hourly 5/7)", "conclusion": "failure"}]);
    } else if fault == "out_of_range_shard" {
      metadata["jobs"] = json!([{"name": "Quint Verify (hourly 19/18)", "conclusion": "failure"}]);
    }
    metadata
  }

  fn observe(&mut self, step: &Step) -> View {
    let fault = if self.fault.0 == self.index { self.fault.1 } else { "" };
    let s = &SCENARIOS[pick::<usize>(step, "idx")];
    let or = |name: &str, broken: &'static str, real: &'static str| if fault == name { broken } else { real };
    let ev = or("force_pr_event", "pull_request", or("force_mg_event", "merge_group", s.0));
    let preflight = or("skip_mg_preflight", "skipped", or("ignore_mg_preflight", "success", s.19));
    let tests = or("skip_mg_tests", "skipped", s.20);
    let last_report = reports(&self.metadata(step, s.0, fault));
    self.delivery.advance(self.index);
    let failed: BTreeSet<String> = pick(step, "failed");
    self.net.deliver(&FinishedRun {
      event: s.0,
      main: pick(step, "main"),
      source: &pick::<String>(step, "source"),
      conclusion: &pick::<String>(step, "result"),
      failed: &failed.into_iter().collect::<Vec<_>>(),
      handed_over: last_report,
    });
    View {
      last_event: s.0.to_owned(),
      last_report,
      last_ci_quint_runs: domain(&["ci-quint", ev, s.1, s.2, s.3, s.24]),
      last_qv_runs: domain(&["quint-verify", ev, s.4, s.2]),
      last_schedule_full: domain(&["quint-schedule", ev]),
      last_tests_run: domain(&["tests-run", ev, or("tests_wait", "true", s.1)]),
      last_shards_complete: domain(&["shards-complete", s.21, or("skip_shard2", "skipped", s.22), s.23]),
      last_fraktor_gate: gate(&[
        "fraktor-gate",
        ev,
        s.1,
        s.2,
        s.5,
        s.6,
        or("fail_fast_gates", "failure", s.7),
        s.8,
        s.9,
        or("skip_pr_quint", "false", s.10),
        s.11,
        s.24,
        preflight,
        tests,
      ]),
      last_quint_gate: gate(&[
        "quint-gate",
        ev,
        s.2,
        s.12,
        s.13,
        s.14,
        or("skip_pr_verify", "skipped", s.15),
        s.16,
      ]),
      last_lean_gate: gate(&["lean-gate", ev, s.2, s.12, s.17, s.18]),
      last_downstream_record: domain(&["downstream", "quint_result_record", ev]),
      last_downstream_net: domain(&["downstream", "quint_net", or("drop_dispatch", "pull_request", ev)]),
      last_downstream_readiness: domain(&["downstream", "pr_readiness", ev]),
      delivery: self.delivery.view.clone(),
      net: self.net.view.clone(),
    }
  }
}

impl State<Replay> for View {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.observations.borrow().last().unwrap().clone())
  }
}

impl Driver for Replay {
  type State = View;

  fn step(&mut self, step: &Step) -> Result<()> {
    let view = if step.action_taken == "init" {
      self.first_view()
    } else {
      let view = self.observe(step);
      self.index += 1;
      view
    };
    self.observations.borrow_mut().push(view);
    Ok(())
  }
}

/// Replays the first `steps` states and returns the result with every observed state.
fn replay(steps: usize, fault: Fault) -> (Result<()>, Vec<View>) {
  let observations = Rc::default();
  let driver = Replay {
    index: 0,
    fault,
    delivery: Delivery::new(fault.1),
    net: Net::new(fault),
    observations: Rc::clone(&observations),
  };
  let result = run_test(driver, Config {
    test_name:  format!("merge group gate {fault:?}"),
    gen_config: RunConfig {
      spec:        "specs/merge_group_gate.qnt".into(),
      main:        None,
      init:        None,
      step:        Some("replay".into()),
      max_samples: Some(1),
      max_steps:   Some(steps),
      seed:        "0x2219".into(),
    },
  });
  let observations = observations.borrow().clone();
  (result, observations)
}

/// The wrong value a fault left in `field` of the state where the replay stopped.
fn divergence((index, mutant): Fault, field: &str) -> Value {
  let (result, observations) = replay(index + 1, (index, mutant));
  let error = result.map_or_else(|error| error.to_string(), |()| "no divergence".to_owned());
  assert_eq!(error, "State invariant failed", "{mutant} at step {index}");
  assert_eq!(observations.len(), index + 2, "{mutant} must diverge at step {index}, not earlier");
  serde_json::to_value(observations.last().unwrap()).unwrap().pointer(field).unwrap().clone()
}

/// Replays every fault, several at a time. Each replay owns its driver, directories and `gh` stub.
fn assert_divergences(cases: &[(Fault, &str, Value)]) {
  let next = AtomicUsize::new(0);
  let workers = thread::available_parallelism().map_or(4, |n| n.get().clamp(1, 8)).min(cases.len());
  thread::scope(|scope| {
    for _ in 0..workers {
      scope.spawn(|| {
        while let Some((fault, field, value)) = cases.get(next.fetch_add(1, Ordering::Relaxed)) {
          assert_eq!(divergence(*fault, field), *value, "{fault:?} must leave this value in {field}");
        }
      });
    }
  });
}

#[test]
fn merge_group_gate_replays() {
  let (result, observations) = replay(29, (0, ""));
  result.unwrap();
  assert_eq!(observations.len(), 30, "every state must reach the real commands");
  assert_eq!(run_cli(&["merge-group-gate", "audit-workflows", repo_root().to_str().unwrap()]), "ok");
}

/// A failed run of `main` that ends without a report, one post too many, or a second issue for a
/// cause whose issue is open must each stop the replay, and so must a report of a superseded run (#2219).
#[test]
fn rejects_lost_and_repeated_main_failure_reports() {
  assert_divergences(&[
    ((20, "smoke_not_listed"), "/net/last", json!([])),
    ((20, "quint_only"), "/net/last", json!(["run"])),
    ((20, "each_job_a_cause"), "/net/last", json!(["check", "check-tests"])),
    ((21, "lost_issues"), "/net/issues/check-tests", json!(2)),
    ((23, "superseded_as_failure"), "/net/last", json!(["run"])),
    ((25, "cancelled_ignored"), "/net/last", json!([])),
    ((26, "deploy_not_listed"), "/net/last", json!([])),
    ((9, "second_receipt"), "/net/last", json!(["quint (specs) posted 2 times"])),
  ]);
}

#[test]
fn rejects_merge_group_gate_mutants() {
  assert_divergences(&[
    ((1, "drop_notify"), "/delivery/phase", json!("notify-quint is not wired")),
    ((2, "relaunch"), "/delivery/launches", json!(2)),
    ((2, "replace"), "/delivery/url", json!("18")),
    ((4, "retry_actor"), "/delivery/phase", json!("watchFailed")),
    ((4, "open_dispatch"), "/delivery/actor", json!("human")),
    ((6, "latest"), "/delivery/receipts", json!(0)),
    ((0, "force_pr_event"), "/lastDownstreamRecord", json!(true)),
    ((0, "fail_fast_gates"), "/lastFraktorGate", json!("fail")),
    ((0, "skip_mg_preflight"), "/lastFraktorGate", json!("fail")),
    ((2, "ignore_mg_preflight"), "/lastFraktorGate", json!("pass")),
    ((2, "tests_wait"), "/lastTestsRun", json!(false)),
    ((0, "skip_mg_tests"), "/lastFraktorGate", json!("fail")),
    ((4, "skip_pr_quint"), "/lastFraktorGate", json!("fail")),
    ((4, "skip_pr_verify"), "/lastQuintGate", json!("fail")),
    ((4, "skip_shard2"), "/lastShardsComplete", json!(false)),
    ((5, "force_mg_event"), "/lastDownstreamRecord", json!(false)),
    ((7, "force_mg_event"), "/lastDownstreamNet", json!(false)),
    ((8, "force_mg_event"), "/lastDownstreamNet", json!(false)),
    ((9, "drop_dispatch"), "/lastDownstreamNet", json!(false)),
    ((9, "lose_failure"), "/lastReport", json!(false)),
    ((9, "stale_shard_total"), "/lastReport", json!(false)),
    ((9, "out_of_range_shard"), "/lastReport", json!(false)),
    ((13, "ignore_branch"), "/lastReport", json!(true)),
  ]);
  let dir = env::temp_dir().join(format!("mg-gate-audit-{}", id()));
  let wf = dir.join(".github/workflows");
  fs::create_dir_all(&wf).unwrap();
  for name in [
    "ci.yml",
    "main-pr-ci.yml",
    "quint-verify.yml",
    "lean-verify.yml",
    "quint-result-record.yml",
    "quint-net.yml",
    "pr-readiness.yml",
  ] {
    fs::copy(repo_root().join(".github/workflows").join(name), wf.join(name)).unwrap();
  }
  assert_eq!(run_cli(&["merge-group-gate", "audit-workflows", dir.to_str().unwrap()]), "ok");
  let main_pr = wf.join("main-pr-ci.yml");
  let orig = fs::read_to_string(&main_pr).unwrap();
  fs::write(&main_pr, orig.replace("if [[ \"$QUINT_RAN\" != true ]]; then", "if false; then")).unwrap();
  let audit = cli().args(["merge-group-gate", "audit-workflows", dir.to_str().unwrap()]).output().unwrap();
  assert_eq!(
    (audit.status.code(), String::from_utf8_lossy(&audit.stderr).lines().next()),
    (Some(1), Some("workflow contract mismatch (main-pr-ci.yml): missing `if [[ \"$QUINT_RAN\" != true ]]; then`")),
    "the audit must reject the mutant for the removed QUINT_RAN guard"
  );
  fs::remove_dir_all(&dir).unwrap();
}

/// Runs the real Quint Verify Gate script with no tool on `PATH`, both Quint Verify jobs skipped
/// and no Full spec needed, and returns its exit status and first stderr line.
fn quint_gate_run(event: &str, draft: &str, attempt: &str) -> (Option<i32>, Option<String>) {
  let quint = extract_gate_script("quint-verify.yml", "Require Quint Verify success");
  let empty = tempfile::tempdir().unwrap();
  let out = Command::new("/bin/bash")
    .args(["-e", "-c", &quint])
    .env("PATH", empty.path())
    .env("GITHUB_STEP_SUMMARY", "")
    .env("EVENT", event)
    .env("DRAFT", draft)
    .env("ATTEMPT", attempt)
    .env("CHANGES_RESULT", "success")
    .env("SHOULD_RUN", "true")
    .env("PR_SHARDS", "[1]")
    .env("FULL_COUNT", "0")
    .env("VERIFY_RESULT", "skipped")
    .env("FULL_RESULT", "skipped")
    .output()
    .unwrap();
  (out.status.code(), String::from_utf8_lossy(&out.stderr).lines().next().map(str::to_owned))
}

/// Only a pull_request has a Draft, so a stray `DRAFT=true` must neither send a merge group to the
/// Draft replay check nor let another event pass with Quint Verify skipped (#1889).
#[test]
fn quint_gate_script_takes_the_draft_branch_only_on_a_pull_request() {
  let workflow = fs::read_to_string(repo_root().join(".github/workflows/quint-verify.yml")).unwrap();
  let step = workflow.split_once("- name: Require Quint Verify success").unwrap().1.split_once("run: |").unwrap().0;
  assert!(
    step.contains("EVENT: ${{ github.event_name }}"),
    "the Quint Verify Gate step must pass the event to its script"
  );
  let gate = |event: &str, draft: &str| {
    run_cli(&["merge-group-gate", "quint-gate", event, draft, "success", "true", "false", "skipped", "skipped"])
  };
  assert_eq!(gate("merge_group", "true"), "pass");
  assert_eq!(
    quint_gate_run("merge_group", "true", "2"),
    (Some(0), None),
    "the real Quint gate ran the Draft replay check in a merge group"
  );
  for (event, domain) in [("schedule", "schedule"), ("workflow_dispatch", "workflow_dispatch"), ("push", "push_main")] {
    for draft in ["true", "false"] {
      assert_eq!(gate(domain, draft), "fail");
      assert_eq!(
        quint_gate_run(event, draft, "1"),
        (Some(1), Some(format!("Unexpected event for Quint Verify Gate: {event}"))),
        "{event}, DRAFT={draft}: the real Quint gate passed an event quint_verify_gate fails"
      );
    }
  }
  assert_eq!(gate("pull_request", "true"), "pass");
  assert_eq!(
    quint_gate_run("pull_request", "true", "1"),
    (Some(0), None),
    "a Draft pull request must still pass with Quint Verify skipped"
  );
}

fn extract_gate_script(workflow_file: &str, step_name: &str) -> String {
  let content = fs::read_to_string(repo_root().join(".github/workflows").join(workflow_file)).unwrap();
  let after_run = content.split_once(&format!("- name: {step_name}")).unwrap().1.split_once("run: |\n").unwrap().1;
  after_run
    .lines()
    .take_while(|l| l.is_empty() || l.starts_with("          "))
    .map(|l| l.strip_prefix("          ").unwrap_or(""))
    .collect::<Vec<_>>()
    .join("\n")
}

fn bash_gate_ok(script: &str, envs: &[(&str, &str)]) -> bool {
  let mut cmd = Command::new("bash");
  cmd.args(["-e", "-c", script]).env("GITHUB_STEP_SUMMARY", "");
  for (k, v) in envs {
    cmd.env(k, v);
  }
  cmd.output().unwrap().status.success()
}

/// The exit status and first stderr line of a real gate script run.
type GateRun = (Option<i32>, Option<String>);

/// Runs the real Lean Verify Gate script with no tool on `PATH` and the given env.
fn lean_gate_exec(envs: &[(&str, &str)]) -> GateRun {
  let lean = extract_gate_script("lean-verify.yml", "Require Lean Verify success");
  let empty = tempfile::tempdir().unwrap();
  let mut cmd = Command::new("/bin/bash");
  cmd.args(["-e", "-c", &lean]).env("PATH", empty.path()).env("GITHUB_STEP_SUMMARY", "");
  for (k, v) in envs {
    cmd.env(k, v);
  }
  let out = cmd.output().unwrap();
  (out.status.code(), String::from_utf8_lossy(&out.stderr).lines().next().map(str::to_owned))
}

/// Runs the real Lean Verify Gate script with change detection passed.
fn lean_gate_run(event: &str, draft: &str, attempt: &str, should_run: &str, verify: &str) -> GateRun {
  lean_gate_exec(&[
    ("EVENT", event),
    ("DRAFT", draft),
    ("ATTEMPT", attempt),
    ("CHANGES_RESULT", "success"),
    ("SHOULD_RUN", should_run),
    ("VERIFY_RESULT", verify),
  ])
}

/// A pull_request and a merge group pass on the same terms (#576): outside a Draft, the real Lean
/// Verify Gate requires change detection, a valid should_run, and the proofs when they should run.
#[test]
fn lean_gate_script_requires_the_proofs_on_a_pull_request_and_a_merge_group() {
  let pass = (Some(0), None);
  let fail = |line: &str| (Some(1), Some(line.to_owned()));
  for event in ["pull_request", "merge_group"] {
    let run = |changes: &str, should_run: &str, verify: &str| {
      lean_gate_exec(&[
        ("EVENT", event),
        ("DRAFT", "false"),
        ("ATTEMPT", "1"),
        ("CHANGES_RESULT", changes),
        ("SHOULD_RUN", should_run),
        ("VERIFY_RESULT", verify),
      ])
    };
    let cases: [(&str, &str, &str, GateRun); 9] = [
      ("success", "false", "skipped", pass.clone()),
      ("success", "true", "success", pass.clone()),
      ("success", "true", "failure", fail("Lean proofs required but returned failure")),
      ("success", "true", "cancelled", fail("Lean proofs required but returned cancelled")),
      ("success", "true", "skipped", fail("Lean proofs required but returned skipped")),
      ("success", "true", "", fail("Lean proofs required but returned <missing>")),
      ("success", "false", "failure", fail("Lean proofs returned failure")),
      ("failure", "false", "skipped", fail("Lean change detection returned failure")),
      ("success", "", "skipped", fail("Lean change detection returned unexpected should_run=<missing>")),
    ];
    for (changes, should_run, verify, expected) in cases {
      let label = format!("{event}: changes={changes} should_run={should_run:?} verify={verify:?}");
      assert_eq!(run(changes, should_run, verify), expected, "{label}");
      if !should_run.is_empty() && !verify.is_empty() {
        let domain = run_cli(&["merge-group-gate", "lean-gate", event, "false", changes, should_run, verify]);
        let script = if expected.0 == Some(0) { "pass" } else { "fail" };
        assert_eq!(domain, script, "{label}: lean_verify_gate disagrees with the real script");
      }
    }
  }
}

/// Only a pull_request has a Draft, so a stray `DRAFT=true` must not let the real Lean
/// Verify Gate pass a merge group whose proofs were skipped (#1880).
#[test]
fn lean_gate_script_takes_the_draft_branch_only_on_a_pull_request() {
  let workflow = fs::read_to_string(repo_root().join(".github/workflows/lean-verify.yml")).unwrap();
  let step = workflow.split_once("- name: Require Lean Verify success").unwrap().1.split_once("run: |").unwrap().0;
  assert!(
    step.contains("EVENT: ${{ github.event_name }}"),
    "the Lean Verify Gate step must pass the event to its script"
  );
  assert_eq!(run_cli(&["merge-group-gate", "lean-gate", "merge_group", "true", "success", "true", "skipped"]), "fail");
  for attempt in ["1", "2"] {
    assert_eq!(
      lean_gate_run("merge_group", "true", attempt, "true", "skipped"),
      (Some(1), Some("Lean proofs required but returned skipped".to_owned())),
      "attempt {attempt}: the real Lean gate took the Draft branch in a merge group"
    );
  }
  for (event, domain) in [("schedule", "schedule"), ("workflow_dispatch", "workflow_dispatch"), ("push", "push_main")] {
    for draft in ["true", "false"] {
      assert_eq!(run_cli(&["merge-group-gate", "lean-gate", domain, draft, "success", "false", "skipped"]), "fail");
      assert_eq!(
        lean_gate_run(event, draft, "1", "false", "skipped"),
        (Some(1), Some(format!("Unexpected event for Lean Verify Gate: {event}"))),
        "{event}, DRAFT={draft}: the real Lean gate passed an event lean_verify_gate fails"
      );
    }
  }
  assert_eq!(run_cli(&["merge-group-gate", "lean-gate", "pull_request", "true", "success", "true", "skipped"]), "pass");
  assert_eq!(
    lean_gate_run("pull_request", "true", "1", "true", "skipped"),
    (Some(0), None),
    "a Draft pull request must still pass with the Lean proofs skipped"
  );
}

#[test]
fn real_workflow_gate_scripts_match_domain() {
  let fraktor = extract_gate_script("main-pr-ci.yml", "Require CI success");
  let quint = extract_gate_script("quint-verify.yml", "Require Quint Verify success");
  let lean = extract_gate_script("lean-verify.yml", "Require Lean Verify success");

  // 1. merge_group happy path: fast-gates, preflight and merge-group-tests pass, Quint skipped.
  assert!(bash_gate_ok(&fraktor, &[
    ("EVENT", "merge_group"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("DOCS_ONLY", "false"),
    ("CI_RESULT", "success"),
    ("CHECK_RESULT", "skipped"),
    ("FAST_GATES_RESULT", "success"),
    ("MERGE_GROUP_PREFLIGHT_RESULT", "success"),
    ("MERGE_GROUP_TESTS_RESULT", "success"),
    ("DOCS_CHECK_RESULT", ""),
    ("FULL_CHECK", "false"),
    ("QUINT_SPECS", ""),
    ("QUINT_RAN", ""),
  ],));
  assert!(bash_gate_ok(&quint, &[
    ("EVENT", "merge_group"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("CHANGES_RESULT", "success"),
    ("SHOULD_RUN", "true"),
    ("PR_SHARDS", "[1,2,3,4,5,6,7]"),
    ("FULL_COUNT", "1"),
    ("VERIFY_RESULT", "skipped"),
    ("FULL_RESULT", "skipped"),
  ],));
  assert!(bash_gate_ok(&lean, &[
    ("EVENT", "merge_group"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("CHANGES_RESULT", "success"),
    ("SHOULD_RUN", "true"),
    ("VERIFY_RESULT", "success")
  ],));

  // 2. Negative control: pull_request ready with skipped Quint MUST fail closed.
  assert!(!bash_gate_ok(&fraktor, &[
    ("EVENT", "pull_request"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("DOCS_ONLY", "false"),
    ("CI_RESULT", "success"),
    ("CHECK_RESULT", "success"),
    ("FAST_GATES_RESULT", "success"),
    ("DOCS_CHECK_RESULT", ""),
    ("FULL_CHECK", "true"),
    ("QUINT_SPECS", ""),
    ("QUINT_RAN", ""),
  ],));
  assert!(!bash_gate_ok(&quint, &[
    ("EVENT", "pull_request"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("CHANGES_RESULT", "success"),
    ("SHOULD_RUN", "true"),
    ("PR_SHARDS", "[1,2,3,4,5,6,7]"),
    ("FULL_COUNT", "1"),
    ("VERIFY_RESULT", "skipped"),
    ("FULL_RESULT", "skipped"),
  ],));

  // 3. Negative control: merge_group with non-skipped Quint Verify MUST fail closed.
  assert!(!bash_gate_ok(&quint, &[
    ("EVENT", "merge_group"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("CHANGES_RESULT", "success"),
    ("SHOULD_RUN", "true"),
    ("PR_SHARDS", "[1,2,3,4,5,6,7]"),
    ("FULL_COUNT", "1"),
    ("VERIFY_RESULT", "failure"),
    ("FULL_RESULT", "skipped"),
  ],));

  // 4. Negative control (#2151): merge_group where merge-group-tests succeeded in parallel
  // with fast-gates, but fast-gates failed, MUST still fail Fraktor CI Gate closed.
  assert!(!bash_gate_ok(&fraktor, &[
    ("EVENT", "merge_group"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("DOCS_ONLY", "false"),
    ("CI_RESULT", "failure"),
    ("CHECK_RESULT", "skipped"),
    ("FAST_GATES_RESULT", "failure"),
    ("MERGE_GROUP_PREFLIGHT_RESULT", "success"),
    ("MERGE_GROUP_TESTS_RESULT", "success"),
    ("DOCS_CHECK_RESULT", ""),
    ("FULL_CHECK", "false"),
    ("QUINT_SPECS", ""),
    ("QUINT_RAN", ""),
  ],));
  assert!(!bash_gate_ok(&fraktor, &[
    ("EVENT", "merge_group"),
    ("DRAFT", "false"),
    ("ATTEMPT", "1"),
    ("DOCS_ONLY", "false"),
    ("CI_RESULT", "success"),
    ("CHECK_RESULT", "skipped"),
    ("FAST_GATES_RESULT", "failure"),
    ("MERGE_GROUP_PREFLIGHT_RESULT", "success"),
    ("MERGE_GROUP_TESTS_RESULT", "success"),
    ("DOCS_CHECK_RESULT", ""),
    ("FULL_CHECK", "false"),
    ("QUINT_SPECS", ""),
    ("QUINT_RAN", ""),
  ],));
}

/// The three jobs that run side by side in a merge group, as the gate script names them. The value of
/// the tests stands for both shards: `check-workflows` fixes the expression in `ci.yml` that gives
/// `success` only when both ended so.
const PARALLEL_JOBS: [&str; 3] = ["MERGE_GROUP_PREFLIGHT_RESULT", "FAST_GATES_RESULT", "MERGE_GROUP_TESTS_RESULT"];

/// Runs a Fraktor CI Gate script on a merge group whose parallel jobs ended as `results`, in the
/// order of `PARALLEL_JOBS`. The workflow result says `success`, so each job must count by itself.
fn merge_group_gate_run(script: &str, results: [&str; 3]) -> GateRun {
  let empty = tempfile::tempdir().unwrap();
  let out = Command::new("/bin/bash")
    .args(["-e", "-c", script])
    .env("PATH", empty.path())
    .env("GITHUB_STEP_SUMMARY", "")
    .envs([("EVENT", "merge_group"), ("DRAFT", "false"), ("ATTEMPT", "1"), ("DOCS_ONLY", "false")])
    .env("CI_RESULT", "success")
    .envs(PARALLEL_JOBS.into_iter().zip(results))
    .output()
    .unwrap();
  (out.status.code(), String::from_utf8_lossy(&out.stderr).lines().next().map(str::to_owned))
}

/// The tests no longer wait for the preflight, so any mix of results can reach the gate. The real
/// script and `fraktor_ci_gate` pass only when all three jobs succeeded, and a script that lost any
/// one of the three conditions passes a group that the real one stops.
#[test]
fn merge_group_gate_script_requires_every_parallel_job() {
  let script = extract_gate_script("main-pr-ci.yml", "Require CI success");
  let outcomes = ["success", "failure", "cancelled", "skipped", ""];
  // What `ci.yml` hands over when only one shard succeeded, and when one never reported.
  let one_shard =
    ["shard 1 failure, shard 2 success", "shard 1 success, shard 2 cancelled", "shard 1 , shard 2 success"];
  let shown = |result: &str| if result.is_empty() { "<missing>".to_owned() } else { result.to_owned() };
  for preflight in outcomes {
    for fast in outcomes {
      for tests in outcomes.into_iter().chain(one_shard) {
        let expected = if [preflight, fast, tests] == ["success"; 3] {
          (Some(0), None)
        } else {
          let line = format!(
            "Required merge_group CI returned workflow=success, fast-gates={}, merge-group-preflight={}, \
             merge-group-tests={}",
            shown(fast),
            shown(preflight),
            shown(tests)
          );
          (Some(1), Some(line))
        };
        assert_eq!(merge_group_gate_run(&script, [preflight, fast, tests]), expected);
      }
    }
  }
  for (at, job) in PARALLEL_JOBS.into_iter().enumerate() {
    let broken = script.replacen(&format!(" || \"${job}\" != success"), "", 1);
    assert_ne!(broken, script, "the merge group branch must read {job}");
    for bad in &outcomes[1..] {
      let mut results = ["success"; 3];
      results[at] = bad;
      assert_eq!(merge_group_gate_run(&broken, results), (Some(0), None), "{job}={bad:?} has no other guard");
      if !bad.is_empty() {
        let [preflight, fast, tests] = results;
        let domain = run_cli(&[
          "merge-group-gate",
          "fraktor-gate",
          "merge_group",
          "false",
          "false",
          "success",
          "skipped",
          fast,
          "skipped",
          "false",
          "false",
          "false",
          "on",
          preflight,
          tests,
        ]);
        assert_eq!(domain, "fail", "fraktor_ci_gate passed a merge group with {job}={bad}");
      }
    }
  }
}

/// A merge group has no Draft, so a stray `DRAFT=true` must not let the real
/// gate skip the core checks that `fraktor_ci_gate` requires (#1803).
#[test]
fn merge_group_gate_script_ignores_draft() {
  let fraktor = extract_gate_script("main-pr-ci.yml", "Require CI success");
  let empty = tempfile::tempdir().unwrap();
  assert_eq!(
    run_cli(&[
      "merge-group-gate",
      "fraktor-gate",
      "merge_group",
      "false",
      "true",
      "success",
      "skipped",
      "success",
      "skipped",
      "false",
      "false",
      "false",
      "on",
      "skipped",
      "skipped",
    ]),
    "fail",
    "fraktor_ci_gate must fail a merge group whose jobs were skipped, Draft or not"
  );
  for attempt in ["1", "2"] {
    let out = Command::new("/bin/bash")
      .args(["-e", "-c", &fraktor])
      .env("PATH", empty.path())
      .env("GITHUB_STEP_SUMMARY", "")
      .env("EVENT", "merge_group")
      .env("DRAFT", "true")
      .env("ATTEMPT", attempt)
      .env("DOCS_ONLY", "false")
      .env("CI_RESULT", "success")
      .env("CHECK_RESULT", "skipped")
      .env("FAST_GATES_RESULT", "success")
      .env("MERGE_GROUP_PREFLIGHT_RESULT", "skipped")
      .env("MERGE_GROUP_TESTS_RESULT", "skipped")
      .env("DOCS_CHECK_RESULT", "skipped")
      .env("FULL_CHECK", "false")
      .env("QUINT_SPECS", "")
      .env("QUINT_RAN", "")
      .output()
      .unwrap();
    assert_eq!(
      (out.status.code(), String::from_utf8_lossy(&out.stderr).lines().next()),
      (
        Some(1),
        Some(
          "Required merge_group CI returned workflow=success, fast-gates=success, merge-group-preflight=skipped, merge-group-tests=skipped"
        )
      ),
      "attempt {attempt}: the real gate took the Draft branch in a merge group; stdout={}",
      String::from_utf8_lossy(&out.stdout)
    );
  }
}

/// Runs the real `Fraktor CI Gate` bash script and returns (exit code, stdout, stderr).
fn run_fraktor_gate_script(script: &str, envs: &[(&str, &str)]) -> (Option<i32>, String, String) {
  let empty = tempfile::tempdir().unwrap();
  let mut cmd = Command::new("/bin/bash");
  cmd.args(["-e", "-c", script]).env("PATH", empty.path()).env("GITHUB_STEP_SUMMARY", "");
  for (k, v) in envs {
    cmd.env(k, v);
  }
  let out = cmd.output().unwrap();
  (
    out.status.code(),
    String::from_utf8_lossy(&out.stdout).into_owned(),
    String::from_utf8_lossy(&out.stderr).into_owned(),
  )
}

#[test]
fn pr_quint_mbt_toggle_script_and_domain_enforce_fail_closed_and_event_scoping() {
  let fraktor = extract_gate_script("main-pr-ci.yml", "Require CI success");
  fn base_pr<'a>(mode: Option<&'a str>, quint_ran: &'a str, quint_specs: &'a str) -> Vec<(&'static str, &'a str)> {
    let mut envs = vec![
      ("EVENT", "pull_request"),
      ("DRAFT", "false"),
      ("ATTEMPT", "1"),
      ("DOCS_ONLY", "false"),
      ("CI_RESULT", "success"),
      ("CHECK_RESULT", "success"),
      ("FAST_GATES_RESULT", "success"),
      ("DOCS_CHECK_RESULT", ""),
      ("FULL_CHECK", "true"),
      ("QUINT_SPECS", quint_specs),
      ("QUINT_RAN", quint_ran),
    ];
    if let Some(m) = mode {
      envs.push(("PR_CI_QUINT_MBT_MODE", m));
    }
    envs
  }

  // Positive control: exact 'off' on pull_request relaxes ONLY QUINT_RAN and emits ::warning::.
  let (code, stdout, stderr) = run_fraktor_gate_script(&fraktor, &base_pr(Some("off"), "", "false"));
  assert_eq!(code, Some(0), "off on pull_request with QUINT_RAN='' must pass; stderr={stderr}");
  assert!(
    stdout.contains("::warning::PR_CI_QUINT_MBT_MODE=off:"),
    "off on pull_request must emit a visible ::warning::; stdout={stdout}"
  );
  assert_eq!(
    run_cli(&[
      "merge-group-gate",
      "fraktor-gate",
      "pull_request",
      "false",
      "false",
      "success",
      "success",
      "success",
      "skipped",
      "true",
      "false",
      "true",
      "off",
      "skipped",
      "skipped",
    ]),
    "pass"
  );
  assert_eq!(run_cli(&["merge-group-gate", "ci-quint", "pull_request", "false", "false", "false", "off"]), "false");

  // Negative controls: 'off' on pull_request MUST still enforce CI_RESULT, CHECK_RESULT,
  // FAST_GATES_RESULT, FULL_CHECK, and QUINT_SPECS.
  for (key, bad, domain_ci, domain_chk, domain_fg, domain_fc, domain_qs) in [
    ("CI_RESULT", "failure", "failure", "success", "success", "true", "true"),
    ("CHECK_RESULT", "failure", "success", "failure", "success", "true", "true"),
    ("CHECK_RESULT", "skipped", "success", "skipped", "success", "true", "true"),
    ("FAST_GATES_RESULT", "failure", "success", "success", "failure", "true", "true"),
    ("FAST_GATES_RESULT", "skipped", "success", "success", "skipped", "true", "true"),
    ("FULL_CHECK", "false", "success", "success", "success", "false", "true"),
    ("QUINT_SPECS", "", "success", "success", "success", "true", "false"),
    ("QUINT_SPECS", "true", "success", "success", "success", "true", "false"),
  ] {
    let mut envs = base_pr(Some("off"), "", "false");
    envs.retain(|(k, _)| *k != key);
    envs.push((key, bad));
    let (code, _, _) = run_fraktor_gate_script(&fraktor, &envs);
    assert_eq!(code, Some(1), "off on pull_request must still reject {key}={bad:?}");
    assert_eq!(
      run_cli(&[
        "merge-group-gate",
        "fraktor-gate",
        "pull_request",
        "false",
        "false",
        domain_ci,
        domain_chk,
        domain_fg,
        "skipped",
        domain_fc,
        "false",
        domain_qs,
        "off",
        "skipped",
        "skipped",
      ]),
      "fail",
      "domain must reject {key}={bad:?} under off"
    );
  }

  // Fail-closed: unset, empty, 'on', and invalid/typo values MUST require QUINT_RAN=true.
  for mode in [None, Some(""), Some("on"), Some("OFF"), Some("Off"), Some("false"), Some("0"), Some(" off")] {
    let raw = mode.unwrap_or("");
    assert_eq!(
      run_cli(&["merge-group-gate", "ci-quint", "pull_request", "false", "false", "false", raw]),
      "true",
      "mode={mode:?} must run ci-quint"
    );
    assert_eq!(
      run_cli(&[
        "merge-group-gate",
        "fraktor-gate",
        "pull_request",
        "false",
        "false",
        "success",
        "success",
        "success",
        "skipped",
        "true",
        "false",
        "true",
        raw,
        "skipped",
        "skipped",
      ]),
      "fail",
      "mode={mode:?} must fail closed when quint_ran=false"
    );
    let (code, _, stderr) = run_fraktor_gate_script(&fraktor, &base_pr(mode, "", "false"));
    assert_eq!(code, Some(1), "mode={mode:?} must reject QUINT_RAN=''");
    assert!(stderr.contains("The quint job must run through its last step"), "mode={mode:?}: {stderr}");
    let (ok_code, ok_stdout, ok_stderr) = run_fraktor_gate_script(&fraktor, &base_pr(mode, "true", "false"));
    assert_eq!(ok_code, Some(0), "mode={mode:?} with QUINT_RAN=true must pass; stderr={ok_stderr}");
    assert!(!ok_stdout.contains("::warning::"), "mode={mode:?} must not emit suspension warning");
  }

  // Strict event scoping: 'off' never affects schedule, workflow_dispatch, push_main, or merge_group.
  assert_eq!(run_cli(&["merge-group-gate", "ci-quint", "schedule", "false", "false", "false", "off"]), "true");
  assert_eq!(run_cli(&["merge-group-gate", "ci-quint", "workflow_dispatch", "false", "false", "true", "off"]), "true");
  assert_eq!(run_cli(&["merge-group-gate", "ci-quint", "push_main", "false", "false", "false", "off"]), "false");
  assert_eq!(run_cli(&["merge-group-gate", "ci-quint", "merge_group", "false", "false", "false", "off"]), "false");
  for (event, domain_ev) in [("schedule", "schedule"), ("workflow_dispatch", "workflow_dispatch"), ("push", "push_main")]
  {
    let (code, _, stderr) = run_fraktor_gate_script(&fraktor, &[
      ("EVENT", event),
      ("DRAFT", "false"),
      ("ATTEMPT", "1"),
      ("DOCS_ONLY", "false"),
      ("CI_RESULT", "success"),
      ("CHECK_RESULT", "success"),
      ("FAST_GATES_RESULT", "success"),
      ("FULL_CHECK", "true"),
      ("QUINT_SPECS", "false"),
      ("QUINT_RAN", ""),
      ("PR_CI_QUINT_MBT_MODE", "off"),
    ]);
    assert_eq!(code, Some(1), "{event} must fail Fraktor CI Gate even when PR_CI_QUINT_MBT_MODE=off");
    assert!(stderr.contains("Unexpected event for Fraktor CI Gate"), "{event}: {stderr}");
    assert_eq!(
      run_cli(&[
        "merge-group-gate",
        "fraktor-gate",
        domain_ev,
        "false",
        "false",
        "success",
        "success",
        "success",
        "skipped",
        "true",
        "false",
        "true",
        "off",
        "skipped",
        "skipped",
      ]),
      "fail"
    );
  }
}
