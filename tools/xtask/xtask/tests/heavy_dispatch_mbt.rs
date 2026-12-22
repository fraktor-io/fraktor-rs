// SPDX-License-Identifier: Apache-2.0
//! Live `quint-connect` MBT replay of `tools/xtask/specs/heavy_dispatch.qnt` (#1349, #1558, #2189).
//!
//! Replays the `heavy_run_due` boundary walk (`walk`), the unified `heavy_start_decision` walk
//! (`startWalk`), and the live Quint round scenarios (`serialRoundTest`,
//! `ciFailureDoesNotRedispatchLeanOrQuintTest`, `cronRunSkipsDispatchTest`) directly through
//! `workflows-domain` and the `xtask heavy-due` / `xtask check-workflows` CLI without frozen JSON
//! fixtures.
use std::{
  cell::RefCell,
  env, fs,
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process::{id, Command, Output},
  rc::Rc,
  sync::{
    atomic::{AtomicUsize, Ordering},
    OnceLock,
  },
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::Value;
use workflows_domain::{
  heavy::{heavy_run_due, interval_elapsed, HourlyRuns, LastHeavyRun, LastOutcome},
  start_policy::{
    heavy_start_decision, DeferException, DeferReason, GateStatus, LastStart, NextException, QueueRead, StartDecision,
  },
};

// The CI workflow replay package and xtask both run this test.
fn xtask(root: &Path, args: &[String]) -> Output {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  let binary = CLI.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  });
  Command::new(binary).args(args).current_dir(root).output().unwrap()
}

fn specs_root() -> &'static Path {
  Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("specs/heavy_dispatch.qnt").is_file())
    .expect("tools/xtask/specs/heavy_dispatch.qnt must exist above CARGO_MANIFEST_DIR")
}

fn live_quint_test_states(test_name: &str) -> Vec<Value> {
  static SEQ: AtomicUsize = AtomicUsize::new(0);
  let root = specs_root();
  let path = env::temp_dir().join(format!(
    "heavy-dispatch-{test_name}-{}-{}.itf.json",
    id(),
    SEQ.fetch_add(1, Ordering::Relaxed)
  ));
  let status = Command::new("quint")
    .current_dir(root)
    .args(["test", "specs/heavy_dispatch.qnt", &format!("--match=^{test_name}$"), "--max-samples=1"])
    .arg(format!("--out-itf={}", path.display()))
    .status()
    .unwrap();
  assert!(status.success(), "quint test {test_name} failed");
  let mut trace: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
  let _ = fs::remove_file(&path);
  trace["states"].take().as_array().unwrap().clone()
}

struct LiveRoundTraces {
  round:      Vec<Value>,
  ci_failure: Vec<Value>,
  cron:       Vec<Value>,
}

fn live_round_traces() -> &'static LiveRoundTraces {
  static TRACES: OnceLock<LiveRoundTraces> = OnceLock::new();
  TRACES.get_or_init(|| LiveRoundTraces {
    round:      live_quint_test_states("serialRoundTest"),
    ci_failure: live_quint_test_states("ciFailureDoesNotRedispatchLeanOrQuintTest"),
    cron:       live_quint_test_states("cronRunSkipsDispatchTest"),
  })
}

#[derive(Debug, PartialEq)]
struct Divergence {
  trace:    &'static str,
  step:     usize,
  action:   String,
  field:    &'static str,
  expected: String,
  actual:   String,
}

/// A wrong reading of the trace's facts that a negative control feeds the CLI.
#[derive(Clone, Copy, Debug)]
enum Mutant {
  /// Reads a failed last run as a success, so a rerun of a failed head is lost.
  FailureAsSuccess,
  /// Ignores the interval, so a run starts before it is due.
  IntervalIgnored,
  /// Reads the run a round started as no run, so the round never settles and the next one starts a
  /// second run.
  ListedRunAsNone,
  /// Feeds ci's state to lean and quint (single shared verdict), so lean starts again after ci
  /// fails.
  SharedVerdict,
}

fn word(due: bool) -> &'static str {
  if due {
    "due"
  } else {
    "skip"
  }
}

fn start_decision_str(d: StartDecision) -> &'static str {
  match d {
    | StartDecision::Start => "start",
    | StartDecision::Defer(DeferReason::GateFailed) => "defer:gate_failed",
    | StartDecision::Defer(DeferReason::QueueUnreadable) => "defer:queue_unreadable",
    | StartDecision::Defer(DeferReason::PrQueued) => "defer:pr_queued",
    | StartDecision::Defer(DeferReason::MqQueued) => "defer:mq_queued",
    | StartDecision::Defer(DeferReason::PrInProgressBusy) => "defer:pr_in_progress_busy",
    | StartDecision::Defer(DeferReason::LastStartRunning) => "defer:last_start_running",
    | StartDecision::Defer(DeferReason::LastStartUnreadable) => "defer:last_start_unreadable",
    | StartDecision::Defer(DeferReason::TooSoonSinceLastStart) => "defer:too_soon_since_last_start",
    | StartDecision::Defer(DeferReason::TooCloseToNextException) => "defer:too_close_to_next_exception",
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct WalkCaseView {
  last:    String,
  head:    String,
  minutes: u64,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct WalkStateView {
  index:   usize,
  current: WalkCaseView,
  verdict: bool,
  act:     String,
}

const WALK_CASES: [(&str, &str, u64); 13] = [
  ("none", "same", 0),
  ("running", "same", 174),
  ("running", "same", 175),
  ("running", "changed", 174),
  ("running", "changed", 175),
  ("succeeded", "same", 174),
  ("succeeded", "same", 175),
  ("succeeded", "changed", 174),
  ("succeeded", "changed", 175),
  ("failed", "same", 174),
  ("failed", "same", 175),
  ("failed", "changed", 174),
  ("failed", "changed", 175),
];

struct WalkDriver {
  next_index:   usize,
  mutant:       Option<Mutant>,
  observations: Rc<RefCell<Vec<WalkStateView>>>,
}

impl WalkDriver {
  fn eval_index(&self, idx: usize) -> WalkStateView {
    let (last_raw, head, minutes_raw) = WALK_CASES[idx];
    let outcome = match last_raw {
      | "none" => None,
      | "running" => Some(LastOutcome::Running),
      | "succeeded" => Some(LastOutcome::Succeeded),
      | "failed" => Some(LastOutcome::Failed),
      | other => panic!("unknown last {other}"),
    };
    let domain_due = match outcome {
      | None => heavy_run_due(None),
      | Some(outcome) => heavy_run_due(Some(LastHeavyRun {
        same_head: head == "same",
        outcome,
        interval_elapsed: interval_elapsed(minutes_raw),
      })),
    };
    let mut last_cli = last_raw;
    let mut minutes_cli = minutes_raw;
    match self.mutant {
      | Some(Mutant::FailureAsSuccess) if last_cli == "failed" => last_cli = "succeeded",
      | Some(Mutant::IntervalIgnored) => minutes_cli = 175,
      | _ => (),
    }
    let args = [
      "heavy-due".to_owned(),
      "decide".to_owned(),
      format!("last={last_cli}"),
      format!("head={head}"),
      format!("minutes={minutes_cli}"),
    ];
    let output = xtask(Path::new("."), &args);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let cli_due = String::from_utf8(output.stdout).unwrap().trim() == "due";
    if self.mutant.is_none() {
      assert_eq!(cli_due, domain_due, "CLI and domain verdict diverged at walk index {idx}");
    }
    WalkStateView {
      index:   idx,
      current: WalkCaseView { last: last_raw.to_owned(), head: head.to_owned(), minutes: minutes_raw },
      verdict: cli_due,
      act:     "visit".to_owned(),
    }
  }
}

impl Driver for WalkDriver {
  type State = WalkStateView;

  fn step(&mut self, _step: &Step) -> Result {
    let idx = self.next_index;
    self.next_index = (self.next_index + 1) % WALK_CASES.len();
    self.observations.borrow_mut().push(self.eval_index(idx));
    Ok(())
  }
}

impl State<WalkDriver> for WalkStateView {
  fn from_driver(driver: &WalkDriver) -> Result<Self> {
    Ok(driver.observations.borrow().last().cloned().expect("step must run before state inspection"))
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct StartCaseView {
  ex:      String,
  gate:    String,
  queue:   String,
  last:    String,
  next_ex: String,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct StartStateView {
  start_index:   usize,
  start_case:    StartCaseView,
  start_verdict: String,
}

const START_CASES: [(&str, &str, &str, &str, &str); 15] = [
  ("ci_daily", "failed", "unreadable", "running", "min:0"),
  ("quint_full", "failed", "1:1:3", "unreadable", "min:5"),
  ("none", "failed", "0:0:0", "never", "none"),
  ("none", "ok", "unreadable", "never", "none"),
  ("none", "ok", "1:0:0", "never", "none"),
  ("none", "ok", "0:1:0", "never", "none"),
  ("none", "ok", "0:0:3", "never", "none"),
  ("none", "ok", "0:0:2", "running", "none"),
  ("none", "ok", "0:0:2", "unreadable", "none"),
  ("none", "ok", "0:0:2", "min:174", "none"),
  ("none", "ok", "0:0:2", "min:175", "min:174"),
  ("none", "ok", "0:0:0", "never", "min:174"),
  ("none", "ok", "0:0:2", "min:175", "min:175"),
  ("none", "ok", "0:0:0", "never", "none"),
  ("none", "ok", "0:0:0", "never", "min:175"),
];

struct StartWalkDriver {
  next_index: usize,
  last_view:  Option<StartStateView>,
}

fn eval_start_domain(ex: &str, gate: &str, queue: &str, last: &str, next_ex: &str) -> &'static str {
  let ex_d = match ex {
    | "none" => DeferException::None,
    | "ci_daily" => DeferException::CiDailyPlatform,
    | "quint_full" => DeferException::QuintWeeklyFull,
    | other => panic!("unknown ex {other}"),
  };
  let gate_d = if gate == "ok" { GateStatus::Succeeded } else { GateStatus::FailedOrMissing };
  let queue_d = if queue == "unreadable" {
    QueueRead::Unreadable
  } else {
    let mut parts = queue.split(':');
    QueueRead::Ok {
      queued_pr:      parts.next().unwrap().parse().unwrap(),
      queued_mq:      parts.next().unwrap().parse().unwrap(),
      in_progress_pr: parts.next().unwrap().parse().unwrap(),
    }
  };
  let last_d = match last {
    | "never" => LastStart::Never,
    | "running" => LastStart::Running,
    | "unreadable" => LastStart::Unreadable,
    | other => LastStart::Minutes(other.strip_prefix("min:").unwrap().parse().unwrap()),
  };
  let next_ex_d = match next_ex {
    | "none" => NextException::None,
    | other => NextException::Minutes(other.strip_prefix("min:").unwrap().parse().unwrap()),
  };
  start_decision_str(heavy_start_decision(ex_d, gate_d, queue_d, last_d, next_ex_d))
}

impl Driver for StartWalkDriver {
  type State = StartStateView;

  fn step(&mut self, _step: &Step) -> Result {
    let idx = self.next_index;
    self.next_index = (self.next_index + 1) % START_CASES.len();
    let (ex, gate, queue, last, next_ex) = START_CASES[idx];
    let domain = eval_start_domain(ex, gate, queue, last, next_ex);
    let args = [
      "heavy-due".to_owned(),
      "start-decision".to_owned(),
      format!("ex={ex}"),
      format!("gate={gate}"),
      format!("queue={queue}"),
      format!("last={last}"),
      format!("next_ex={next_ex}"),
    ];
    let output = xtask(Path::new("."), &args);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let cli = String::from_utf8(output.stdout).unwrap().trim().to_owned();
    assert_eq!(cli, domain, "CLI and domain start-decision diverged at index {idx}");
    self.last_view = Some(StartStateView {
      start_index:   idx,
      start_case:    StartCaseView {
        ex:      ex.to_owned(),
        gate:    gate.to_owned(),
        queue:   queue.to_owned(),
        last:    last.to_owned(),
        next_ex: next_ex.to_owned(),
      },
      start_verdict: cli,
    });
    Ok(())
  }
}

impl State<StartWalkDriver> for StartStateView {
  fn from_driver(driver: &StartWalkDriver) -> Result<Self> {
    Ok(driver.last_view.clone().expect("step must run before state inspection"))
  }
}

fn run_walk_quint_connect(mutant: Option<Mutant>) -> (Result, Rc<RefCell<Vec<WalkStateView>>>) {
  let driver = WalkDriver { next_index: 0, mutant, observations: Rc::default() };
  let observations = Rc::clone(&driver.observations);
  let result = run_test(driver, Config {
    test_name:  format!("heavy dispatch walk {mutant:?}"),
    gen_config: RunConfig {
      spec:        specs_root().join("specs/heavy_dispatch.qnt").to_string_lossy().into_owned(),
      main:        Some("heavy_dispatch".into()),
      init:        None,
      step:        Some("walk".into()),
      max_samples: Some(1),
      max_steps:   Some(12),
      seed:        "0x2189".into(),
    },
  });
  (result, observations)
}

fn run_start_walk_quint_connect() -> Result {
  let driver = StartWalkDriver { next_index: 0, last_view: None };
  run_test(driver, Config {
    test_name:  "heavy dispatch start_decision walk".into(),
    gen_config: RunConfig {
      spec:        specs_root().join("specs/heavy_dispatch.qnt").to_string_lossy().into_owned(),
      main:        Some("heavy_dispatch".into()),
      init:        None,
      step:        Some("startWalk".into()),
      max_samples: Some(1),
      max_steps:   Some(14),
      seed:        "0x2189".into(),
    },
  })
}

fn verify_round_quint_connect() {
  let (res, _) = run_walk_quint_connect(None);
  res.unwrap();
}
fn listed_as_last(count: &Value) -> (&'static str, Option<LastHeavyRun>) {
  let n: i64 = count["#bigint"].as_str().unwrap().parse().unwrap();
  if n > 0 {
    ("running", Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, interval_elapsed: false }))
  } else {
    ("none", None)
  }
}

fn replay_round(name: &'static str, states: &[Value], mutant: Option<Mutant>) -> std::result::Result<(), Divergence> {
  verify_round_quint_connect();
  for (step, state) in states.iter().enumerate() {
    let action = state["act"].as_str().unwrap();
    if !matches!(action, "decide" | "settle") {
      continue;
    }
    let listed = &state["listed"];
    let (ci_tag, ci_last) = listed_as_last(&listed["ci"]);
    let (lean_tag, lean_last) = listed_as_last(&listed["lean"]);
    let (quint_tag, quint_last) = listed_as_last(&listed["quint"]);
    let wf_verdicts = &state["workflowVerdicts"];
    let expected = format!(
      "ci={} lean={} quint={}",
      word(wf_verdicts["ci"].as_bool().unwrap()),
      word(wf_verdicts["lean"].as_bool().unwrap()),
      word(wf_verdicts["quint"].as_bool().unwrap()),
    );
    let diverged = |field, actual: String| Divergence {
      trace: name,
      step,
      action: action.to_owned(),
      field,
      expected: expected.clone(),
      actual,
    };
    let domain_v = HourlyRuns { ci: ci_last, lean: lean_last, quint: quint_last }.due();
    let domain = format!("ci={} lean={} quint={}", word(domain_v.ci), word(domain_v.lean), word(domain_v.quint));
    if domain != expected {
      return Err(diverged("domain", domain));
    }
    let (mut ci_arg, mut lean_arg, mut quint_arg) = (ci_tag, lean_tag, quint_tag);
    match mutant {
      | Some(Mutant::ListedRunAsNone) if name == "round" => {
        if ci_arg == "running" {
          ci_arg = "none";
        }
        if lean_arg == "running" {
          lean_arg = "none";
        }
        if quint_arg == "running" {
          quint_arg = "none";
        }
      },
      | Some(Mutant::SharedVerdict) if name == "ci_failure" => {
        lean_arg = ci_arg;
        quint_arg = ci_arg;
      },
      | _ => (),
    }
    let args = [
      "heavy-due".to_owned(),
      "decide-all".to_owned(),
      format!("ci={ci_arg}:same:0"),
      format!("lean={lean_arg}:same:0"),
      format!("quint={quint_arg}:same:0"),
    ];
    let output = xtask(Path::new("."), &args);
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    let actual = String::from_utf8(output.stdout).unwrap().trim().to_owned();
    if actual != expected {
      return Err(diverged("verdict", actual));
    }
  }
  Ok(())
}

fn divergence(trace: &'static str, step: usize, action: &str, expected: &str, actual: &str) -> Divergence {
  Divergence {
    trace,
    step,
    action: action.to_owned(),
    field: "verdict",
    expected: expected.to_owned(),
    actual: actual.to_owned(),
  }
}

#[test]
fn replays_heavy_dispatch_trace() {
  let (res, obs) = run_walk_quint_connect(None);
  res.unwrap();
  assert_eq!(obs.borrow().len(), WALK_CASES.len());
  run_start_walk_quint_connect().unwrap();
  let traces = live_round_traces();
  assert_eq!(replay_round("round", &traces.round, None), Ok(()));
  assert_eq!(replay_round("ci_failure", &traces.ci_failure, None), Ok(()));
  assert_eq!(replay_round("cron", &traces.cron, None), Ok(()));
}

#[test]
fn rejects_a_failed_head_that_is_not_rerun() {
  let (res, obs) = run_walk_quint_connect(Some(Mutant::FailureAsSuccess));
  let err = res.unwrap_err().to_string();
  assert!(err.contains("State invariant failed"), "unexpected error: {err}");
  let last = obs.borrow().last().cloned().expect("expected failing step observation");
  assert_eq!(last.index, 10);
  assert_eq!(last.act, "visit");
  assert_eq!(last.current, WalkCaseView { last: "failed".into(), head: "same".into(), minutes: 175 });
  assert!(!last.verdict, "mutated verdict must diverge from Quint expected true");
}

#[test]
fn rejects_a_run_started_before_the_interval() {
  let (res, obs) = run_walk_quint_connect(Some(Mutant::IntervalIgnored));
  let err = res.unwrap_err().to_string();
  assert!(err.contains("State invariant failed"), "unexpected error: {err}");
  let last = obs.borrow().last().cloned().expect("expected failing step observation");
  assert_eq!(last.index, 7);
  assert_eq!(last.act, "visit");
  assert_eq!(last.current, WalkCaseView { last: "succeeded".into(), head: "changed".into(), minutes: 174 });
  assert!(last.verdict, "mutated verdict must diverge from Quint expected false");
}

#[test]
fn rejects_a_listed_run_read_as_no_run() {
  let traces = live_round_traces();
  assert_eq!(
    replay_round("round", &traces.round, Some(Mutant::ListedRunAsNone)),
    Err(divergence("round", 6, "settle", "ci=skip lean=skip quint=skip", "ci=due lean=due quint=due")),
  );
}

#[test]
fn rejects_a_shared_verdict_after_ci_dispatch_fails() {
  let traces = live_round_traces();
  assert_eq!(
    replay_round("ci_failure", &traces.ci_failure, Some(Mutant::SharedVerdict)),
    Err(divergence("ci_failure", 5, "settle", "ci=due lean=skip quint=skip", "ci=due lean=due quint=due")),
  );
  assert_eq!(
    reject(
      "        if: ${{ !cancelled() && needs.decide.outputs.lean == 'true' }}\n",
      "        if: ${{ !cancelled() && needs.decide.outputs.ci == 'true' }}\n",
    ),
    (Some(1), "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)".to_owned()),
  );
}

/// Runs `check-workflows` on a copy of the repository's workflows in which `from` in
/// heavy-dispatch.yml became `to`, and returns its exit code and first line.
fn reject(from: &str, to: &str) -> (Option<i32>, String) {
  let manifest = Path::new(env!("CARGO_MANIFEST_DIR"));
  let repo = manifest.ancestors().find(|dir| dir.join(".github/workflows").is_dir()).unwrap();
  let root = tempfile::tempdir().unwrap();
  let workflows = root.path().join(".github/workflows");
  fs::create_dir_all(&workflows).unwrap();
  for entry in fs::read_dir(repo.join(".github/workflows")).unwrap() {
    let path = entry.unwrap().path();
    if path.is_file() {
      fs::copy(&path, workflows.join(path.file_name().unwrap())).unwrap();
    }
  }
  fs::create_dir_all(root.path().join(".github/actions/cargo-make")).unwrap();
  for file in ["Makefile.toml", ".github/actions/cargo-make/action.yml"] {
    fs::copy(repo.join(file), root.path().join(file)).unwrap();
  }
  symlink(repo.join("scripts"), root.path().join("scripts")).unwrap();
  // check-workflows runs scripts/syn_check.sh on this tree, which scans every crate of the
  // repository (#1873).
  fs::copy(repo.join("Cargo.toml"), root.path().join("Cargo.toml")).unwrap();
  for path in ["crates", "examples", "tools", "Cargo.lock"] {
    symlink(repo.join(path), root.path().join(path)).unwrap();
  }
  let baseline = xtask(root.path(), &["check-workflows".to_owned()]);
  assert!(baseline.status.success(), "{}", String::from_utf8_lossy(&baseline.stderr));
  let path = workflows.join("heavy-dispatch.yml");
  let text = fs::read_to_string(&path).unwrap();
  assert!(text.contains(from), "{from}");
  fs::write(&path, text.replacen(from, to, 1)).unwrap();
  let output = xtask(root.path(), &["check-workflows".to_owned()]);
  (output.status.code(), String::from_utf8_lossy(&output.stderr).lines().next().unwrap_or("").to_owned())
}

/// The state of the live two-round trace after its first `action`.
fn round_state(action: &str) -> Value {
  verify_round_quint_connect();
  let traces = live_round_traces();
  let state = traces.round.iter().find(|state| state["act"] == action);
  state.unwrap_or_else(|| panic!("no round state after {action}")).clone()
}

// `perRunGroupStartsTwoRunsTest` in heavy_dispatch.qnt is the model of the rejected workflow.
#[test]
fn rejects_a_concurrency_group_per_run() {
  assert_eq!(round_state("dispatch")["holder"], "a", "the round holds the group while it dispatches in the model");
  assert_eq!(
    reject("  group: heavy-dispatch\n", "  group: ${{ format('heavy-dispatch-{0}', github.run_id) }}\n"),
    (
      Some(1),
      "heavy-dispatch.yml: the rounds must share the heavy-dispatch concurrency group with queue: max, or two rounds \
       started seconds apart both start an hourly run (#1349)"
        .to_owned()
    ),
  );
}

// `roundEndsBeforeTheRunIsListedTest` in heavy_dispatch.qnt is the model of the rejected workflow.
#[test]
fn rejects_a_round_that_ends_before_the_run_is_listed() {
  let settled = round_state("settle");
  assert_eq!(
    (
      &settled["listed"]["ci"]["#bigint"],
      &settled["listed"]["lean"]["#bigint"],
      &settled["listed"]["quint"]["#bigint"]
    ),
    (&Value::from("1"), &Value::from("1"), &Value::from("1")),
    "the round ends with all dispatched runs listed in the model"
  );
  assert_eq!(
    reject("-p xtask -- heavy-due settle\n", "-p xtask -- heavy-due\n"),
    (Some(1), "heavy-dispatch.yml: the hourly heavy dispatch differs from the reviewed contract (#1349)".to_owned()),
  );
}
