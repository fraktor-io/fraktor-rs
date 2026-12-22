// SPDX-License-Identifier: Apache-2.0
//! Real-path `quint-connect` replay of `tools/xtask/specs/short_checks.qnt` (#2187).
//!
//! Each Quint ITF state is replayed through `workflows_domain::short_checks::short_checks_complete`
//! and through the real `xtask check-workflows --verify-short-checks` CLI process. Negative
//! controls mutate the decision logic and assert the exact diverging step, action, field, and
//! expected/actual values.
use std::{
  cell::RefCell,
  path::{Path, PathBuf},
  process::Command,
  rc::Rc,
  sync::OnceLock,
};

use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use serde_json::{json, Value};
use workflows_domain::{
  coverage_build_needed, short_checks_complete, ShortCheckOutcomes, ShortCheckSelection, ShortChecksVerdict,
  StepOutcome,
};

fn spec_path() -> String {
  let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
  let direct = manifest_dir.join("specs/short_checks.qnt");
  if direct.is_file() {
    direct.to_string_lossy().into_owned()
  } else {
    manifest_dir.join("../specs/short_checks.qnt").to_string_lossy().into_owned()
  }
}

fn xtask() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    if let Some(path) = option_env!("CARGO_BIN_EXE_xtask") {
      return PathBuf::from(path);
    }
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
      .expect("built xtask CLI")
  })
}

#[derive(Clone, Copy)]
struct CaseInput {
  sel: ShortCheckSelection,
  out: ShortCheckOutcomes,
}

const ALL_SELECTED: ShortCheckSelection = ShortCheckSelection {
  kernel_no_std:       true,
  execution_host_link: true,
  embedded_link:       true,
  fsm_timer_scan:      true,
  condition_one:       true,
};

const NONE_SELECTED: ShortCheckSelection = ShortCheckSelection {
  kernel_no_std:       false,
  execution_host_link: false,
  embedded_link:       false,
  fsm_timer_scan:      false,
  condition_one:       false,
};

const ALL_SUCCESS: ShortCheckOutcomes = ShortCheckOutcomes {
  kernel_no_std_tests:   StepOutcome::Success,
  kernel_test_host:      StepOutcome::Success,
  kernel_blocking_tests: StepOutcome::Success,
  kernel_mbt_replays:    StepOutcome::Success,
  execution_host_link:   StepOutcome::Success,
  embedded_link:         StepOutcome::Success,
  coverage_build:        StepOutcome::Success,
  fsm_timer_scan:        StepOutcome::Success,
  condition_one:         StepOutcome::Success,
};

const ALL_SKIPPED: ShortCheckOutcomes = ShortCheckOutcomes {
  kernel_no_std_tests:   StepOutcome::Skipped,
  kernel_test_host:      StepOutcome::Skipped,
  kernel_blocking_tests: StepOutcome::Skipped,
  kernel_mbt_replays:    StepOutcome::Skipped,
  execution_host_link:   StepOutcome::Skipped,
  embedded_link:         StepOutcome::Skipped,
  coverage_build:        StepOutcome::Skipped,
  fsm_timer_scan:        StepOutcome::Skipped,
  condition_one:         StepOutcome::Skipped,
};

const CASES: [CaseInput; 15] = [
  CaseInput { sel: ALL_SELECTED, out: ALL_SUCCESS },
  CaseInput {
    sel: ShortCheckSelection { embedded_link: true, ..NONE_SELECTED },
    out: ShortCheckOutcomes { embedded_link: StepOutcome::Success, ..ALL_SKIPPED },
  },
  CaseInput {
    sel: ALL_SELECTED,
    out: ShortCheckOutcomes { kernel_blocking_tests: StepOutcome::Skipped, ..ALL_SUCCESS },
  },
  CaseInput {
    sel: ALL_SELECTED,
    out: ShortCheckOutcomes { execution_host_link: StepOutcome::Failure, ..ALL_SUCCESS },
  },
  CaseInput {
    sel: ALL_SELECTED,
    out: ShortCheckOutcomes { embedded_link: StepOutcome::Skipped, ..ALL_SUCCESS },
  },
  CaseInput {
    sel: ShortCheckSelection { fsm_timer_scan: true, condition_one: true, ..NONE_SELECTED },
    out: ShortCheckOutcomes { coverage_build: StepOutcome::Failure, ..ALL_SKIPPED },
  },
  CaseInput {
    sel: ALL_SELECTED,
    out: ShortCheckOutcomes { fsm_timer_scan: StepOutcome::Cancelled, ..ALL_SUCCESS },
  },
  CaseInput {
    sel: ALL_SELECTED,
    out: ShortCheckOutcomes { condition_one: StepOutcome::Missing, ..ALL_SUCCESS },
  },
  CaseInput {
    sel: ShortCheckSelection { execution_host_link: true, ..NONE_SELECTED },
    out: ShortCheckOutcomes {
      execution_host_link: StepOutcome::Success,
      embedded_link: StepOutcome::Failure,
      ..ALL_SKIPPED
    },
  },
  CaseInput {
    sel: ShortCheckSelection { embedded_link: true, ..NONE_SELECTED },
    out: ShortCheckOutcomes {
      embedded_link: StepOutcome::Success,
      coverage_build: StepOutcome::Cancelled,
      ..ALL_SKIPPED
    },
  },
  CaseInput {
    sel: ALL_SELECTED,
    out: ShortCheckOutcomes { kernel_no_std_tests: StepOutcome::Failure, ..ALL_SUCCESS },
  },
  CaseInput {
    sel: ALL_SELECTED,
    out: ShortCheckOutcomes { kernel_test_host: StepOutcome::Skipped, ..ALL_SUCCESS },
  },
  CaseInput {
    sel: ALL_SELECTED,
    out: ShortCheckOutcomes { kernel_mbt_replays: StepOutcome::Cancelled, ..ALL_SUCCESS },
  },
  CaseInput {
    sel: ShortCheckSelection { fsm_timer_scan: true, ..NONE_SELECTED },
    out: ShortCheckOutcomes {
      coverage_build: StepOutcome::Skipped,
      fsm_timer_scan: StepOutcome::Success,
      ..ALL_SKIPPED
    },
  },
  CaseInput {
    sel: ShortCheckSelection { fsm_timer_scan: true, ..NONE_SELECTED },
    out: ShortCheckOutcomes {
      coverage_build: StepOutcome::Success,
      fsm_timer_scan: StepOutcome::Success,
      ..ALL_SKIPPED
    },
  },
];

fn outcome_label(o: StepOutcome) -> &'static str {
  match o {
    | StepOutcome::Success => "success",
    | StepOutcome::Failure => "failure",
    | StepOutcome::Cancelled => "cancelled",
    | StepOutcome::Skipped => "skipped",
    | StepOutcome::Missing => "missing",
  }
}

fn verdict_label(v: ShortChecksVerdict) -> &'static str {
  match v {
    | ShortChecksVerdict::Pass => "pass",
    | ShortChecksVerdict::KernelNoStdIncomplete => "kernel-no-std-incomplete",
    | ShortChecksVerdict::ExecutionHostLinkIncomplete => "execution-host-link-incomplete",
    | ShortChecksVerdict::EmbeddedLinkIncomplete => "embedded-link-incomplete",
    | ShortChecksVerdict::CoverageBuildIncomplete => "coverage-build-incomplete",
    | ShortChecksVerdict::FsmTimerScanIncomplete => "fsm-timer-scan-incomplete",
    | ShortChecksVerdict::ConditionOneIncomplete => "condition-one-incomplete",
    | ShortChecksVerdict::UnexpectedStepFailure => "unexpected-step-failure",
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SelectionView {
  kernel_no_std:       bool,
  execution_host_link: bool,
  embedded_link:       bool,
  fsm_timer_scan:      bool,
  condition_one:       bool,
}

impl From<ShortCheckSelection> for SelectionView {
  fn from(s: ShortCheckSelection) -> Self {
    Self {
      kernel_no_std:       s.kernel_no_std,
      execution_host_link: s.execution_host_link,
      embedded_link:       s.embedded_link,
      fsm_timer_scan:      s.fsm_timer_scan,
      condition_one:       s.condition_one,
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OutcomesView {
  kernel_no_std_tests:   String,
  kernel_test_host:      String,
  kernel_blocking_tests: String,
  kernel_mbt_replays:    String,
  execution_host_link:   String,
  embedded_link:         String,
  coverage_build:        String,
  fsm_timer_scan:        String,
  condition_one:         String,
}

impl From<ShortCheckOutcomes> for OutcomesView {
  fn from(o: ShortCheckOutcomes) -> Self {
    Self {
      kernel_no_std_tests:   outcome_label(o.kernel_no_std_tests).into(),
      kernel_test_host:      outcome_label(o.kernel_test_host).into(),
      kernel_blocking_tests: outcome_label(o.kernel_blocking_tests).into(),
      kernel_mbt_replays:    outcome_label(o.kernel_mbt_replays).into(),
      execution_host_link:   outcome_label(o.execution_host_link).into(),
      embedded_link:         outcome_label(o.embedded_link).into(),
      coverage_build:        outcome_label(o.coverage_build).into(),
      fsm_timer_scan:        outcome_label(o.fsm_timer_scan).into(),
      condition_one:         outcome_label(o.condition_one).into(),
    }
  }
}

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StateView {
  index:             usize,
  current_selection: SelectionView,
  current_outcomes:  OutcomesView,
  current_verdict:   String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mutant {
  AcceptSkippedSelected,
  IgnoreUnselectedFailure,
  IgnoreCoverageBuildFailure,
}

fn evaluate_with_mutant(sel: ShortCheckSelection, out: ShortCheckOutcomes, mutant: Option<Mutant>) -> ShortChecksVerdict {
  match mutant {
    | None => short_checks_complete(sel, out),
    | Some(Mutant::AcceptSkippedSelected) => {
      let mut patched = out;
      if patched.embedded_link == StepOutcome::Skipped {
        patched.embedded_link = StepOutcome::Success;
      }
      short_checks_complete(sel, patched)
    },
    | Some(Mutant::IgnoreUnselectedFailure) => {
      let mut patched = out;
      if !sel.embedded_link && matches!(patched.embedded_link, StepOutcome::Failure | StepOutcome::Cancelled) {
        patched.embedded_link = StepOutcome::Skipped;
      }
      short_checks_complete(sel, patched)
    },
    | Some(Mutant::IgnoreCoverageBuildFailure) => {
      let mut patched = out;
      if coverage_build_needed(sel) && patched.coverage_build != StepOutcome::Success {
        patched.coverage_build = StepOutcome::Success;
      }
      short_checks_complete(sel, patched)
    },
  }
}

fn run_cli_verify(sel: ShortCheckSelection, out: ShortCheckOutcomes) -> bool {
  let mut steps = serde_json::Map::new();
  for (id, outcome) in [
    ("kernel_no_std_tests", out.kernel_no_std_tests),
    ("kernel_test_host", out.kernel_test_host),
    ("kernel_blocking_tests", out.kernel_blocking_tests),
    ("kernel_mbt_replays", out.kernel_mbt_replays),
    ("execution_host_link", out.execution_host_link),
    ("embedded_link", out.embedded_link),
    ("coverage_build", out.coverage_build),
    ("fsm_timer_scan", out.fsm_timer_scan),
    ("condition_one", out.condition_one),
  ] {
    if outcome != StepOutcome::Missing {
      steps.insert(id.to_owned(), json!({ "outcome": outcome_label(outcome) }));
    }
  }
  let flag = |b: bool| if b { "true" } else { "false" };
  let output = Command::new(xtask())
    .args(["check-workflows", "--verify-short-checks"])
    .env("CHECK_STEPS", Value::Object(steps).to_string())
    .env("SEL_KERNEL_NO_STD", flag(sel.kernel_no_std))
    .env("SEL_EXECUTION_HOST_LINK", flag(sel.execution_host_link))
    .env("SEL_EMBEDDED_LINK", flag(sel.embedded_link))
    .env("SEL_FSM_TIMER_SCAN", flag(sel.fsm_timer_scan))
    .env("SEL_CONDITION_ONE", flag(sel.condition_one))
    .output()
    .expect("spawn xtask check-workflows --verify-short-checks");
  output.status.success()
}

struct Observation {
  action: String,
  state:  StateView,
}

struct Replay {
  index:        usize,
  mutant:       Option<Mutant>,
  observations: Rc<RefCell<Vec<Observation>>>,
}

impl State<Replay> for StateView {
  fn from_driver(driver: &Replay) -> Result<Self> {
    Ok(driver.observations.borrow().last().expect("at least one observation").state.clone())
  }
}

impl Driver for Replay {
  type State = StateView;

  fn step(&mut self, step: &Step) -> Result<()> {
    let index = match step.action_taken.as_str() {
      | "init" => 0,
      | "step" => (self.index + 1) % CASES.len(),
      | other => panic!("unexpected short_checks action `{other}`"),
    };
    self.index = index;
    let input = CASES[index];
    let domain = short_checks_complete(input.sel, input.out);
    if self.mutant.is_none() {
      let cli_ok = run_cli_verify(input.sel, input.out);
      assert_eq!(
        cli_ok,
        domain == ShortChecksVerdict::Pass,
        "step {index}: CLI exit must match domain verdict {domain:?}"
      );
    }
    let actual = evaluate_with_mutant(input.sel, input.out, self.mutant);
    let state = StateView {
      index,
      current_selection: input.sel.into(),
      current_outcomes: input.out.into(),
      current_verdict: verdict_label(actual).into(),
    };
    self.observations.borrow_mut().push(Observation { action: step.action_taken.clone(), state });
    Ok(())
  }
}

fn replay(mutant: Option<Mutant>) -> (Result<()>, Rc<RefCell<Vec<Observation>>>) {
  let driver = Replay { index: 0, mutant, observations: Rc::default() };
  let observations = Rc::clone(&driver.observations);
  let result = run_test(driver, Config {
    test_name:  format!("short_checks {mutant:?}"),
    gen_config: RunConfig {
      spec:        spec_path(),
      main:        None,
      init:        None,
      step:        None,
      max_samples: Some(1),
      max_steps:   Some(CASES.len() - 1),
      seed:        "0x2187".into(),
    },
  });
  (result, observations)
}

fn assert_mutant_diverges(mutant: Mutant, expected_step: usize, expected_action: &str, expected_actual: &str) {
  let (result, observations) = replay(Some(mutant));
  let err = result.expect_err(&format!("{mutant:?} must diverge at step {expected_step} ({expected_action})"));
  assert!(
    err.to_string().contains("State invariant failed"),
    "{mutant:?} must fail with State invariant failed at step {expected_step} ({expected_action}): {err:#}"
  );
  let observations = observations.borrow();
  assert_eq!(
    observations.len(),
    expected_step + 1,
    "{mutant:?} first divergence must occur at step {expected_step} ({expected_action})"
  );
  let last = observations.last().unwrap();
  assert_eq!(last.action, expected_action, "{mutant:?} diverging action");
  assert_eq!(last.state.index, expected_step, "{mutant:?} diverging step index");
  assert_eq!(last.state.current_verdict, expected_actual, "{mutant:?} diverging currentVerdict");
}

#[test]
fn replays_short_checks_trace() {
  let (result, observations) = replay(None);
  result.expect("short_checks replay should match domain and CLI");
  assert_eq!(observations.borrow().len(), CASES.len());
}

#[test]
fn skipped_selected_check_treated_as_pass_diverges() {
  assert_mutant_diverges(Mutant::AcceptSkippedSelected, 4, "step", "pass");
}

#[test]
fn unselected_failure_ignored_diverges() {
  assert_mutant_diverges(Mutant::IgnoreUnselectedFailure, 8, "step", "pass");
}

#[test]
fn coverage_build_failure_ignored_diverges() {
  assert_mutant_diverges(Mutant::IgnoreCoverageBuildFailure, 5, "step", "fsm-timer-scan-incomplete");
}

#[test]
fn cli_treats_missing_or_empty_selection_as_selected_and_keeps_fsm_and_condition_one_distinct() {
  let skipped_steps = json!({
    "kernel_no_std_tests": { "outcome": "skipped" },
    "kernel_test_host": { "outcome": "skipped" },
    "kernel_blocking_tests": { "outcome": "skipped" },
    "kernel_mbt_replays": { "outcome": "skipped" },
    "execution_host_link": { "outcome": "skipped" },
    "embedded_link": { "outcome": "skipped" },
    "coverage_build": { "outcome": "skipped" },
    "fsm_timer_scan": { "outcome": "skipped" },
    "condition_one": { "outcome": "skipped" },
  })
  .to_string();

  for (label, value) in [("unset", None), ("empty", Some(""))] {
    let mut cmd = Command::new(xtask());
    cmd
      .args(["check-workflows", "--verify-short-checks"])
      .env("CHECK_STEPS", &skipped_steps)
      .env("SEL_KERNEL_NO_STD", "false")
      .env("SEL_EXECUTION_HOST_LINK", "false")
      .env("SEL_FSM_TIMER_SCAN", "false")
      .env("SEL_CONDITION_ONE", "false");
    match value {
      | None => {
        cmd.env_remove("SEL_EMBEDDED_LINK");
      },
      | Some(v) => {
        cmd.env("SEL_EMBEDDED_LINK", v);
      },
    }
    let output = cmd.output().expect("spawn xtask check-workflows --verify-short-checks");
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success(), "{label} SEL_EMBEDDED_LINK must fail closed");
    assert!(stderr.contains("embedded-link-check"), "{label}: unexpected stderr: {stderr}");
  }

  let condition_one_only_steps = json!({
    "kernel_no_std_tests": { "outcome": "skipped" },
    "kernel_test_host": { "outcome": "skipped" },
    "kernel_blocking_tests": { "outcome": "skipped" },
    "kernel_mbt_replays": { "outcome": "skipped" },
    "execution_host_link": { "outcome": "skipped" },
    "embedded_link": { "outcome": "skipped" },
    "coverage_build": { "outcome": "success" },
    "fsm_timer_scan": { "outcome": "skipped" },
    "condition_one": { "outcome": "success" },
  })
  .to_string();
  let output = Command::new(xtask())
    .args(["check-workflows", "--verify-short-checks"])
    .env("CHECK_STEPS", &condition_one_only_steps)
    .env("SEL_KERNEL_NO_STD", "false")
    .env("SEL_EXECUTION_HOST_LINK", "false")
    .env("SEL_EMBEDDED_LINK", "false")
    .env("SEL_FSM_TIMER_SCAN", "false")
    .env("SEL_CONDITION_ONE", "true")
    .output()
    .expect("spawn xtask check-workflows --verify-short-checks");
  assert!(output.status.success(), "condition-one-only must pass: {}", String::from_utf8_lossy(&output.stderr));
}
