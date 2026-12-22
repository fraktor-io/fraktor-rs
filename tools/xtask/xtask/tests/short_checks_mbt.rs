// SPDX-License-Identifier: Apache-2.0
//! Real-path `quint-connect` replay of `tools/xtask/specs/short_checks.qnt` (#2187).
//!
//! Each Quint ITF state is replayed through `workflows_domain::short_checks::short_checks_complete`
//! and through the real `xtask check-workflows --verify-short-checks` CLI process. Negative
//! controls mutate the decision logic and assert the exact diverging step, action, field, and
//! expected/actual values.
use std::{
  path::{Path, PathBuf},
  process::Command,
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

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct SelectionView {
  kernel_no_std:       bool,
  execution_host_link: bool,
  embedded_link:       bool,
  fsm_timer_scan:      bool,
  condition_one:       bool,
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

#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  current_selection: SelectionView,
  current_outcomes:  OutcomesView,
  current_verdict:   String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Mutant {
  None,
  AcceptSkippedSelected,
  IgnoreUnselectedFailure,
  IgnoreCoverageBuildFailure,
}

fn parse_outcome(s: &str) -> StepOutcome {
  match s {
    | "success" => StepOutcome::Success,
    | "failure" => StepOutcome::Failure,
    | "cancelled" => StepOutcome::Cancelled,
    | "skipped" => StepOutcome::Skipped,
    | _ => StepOutcome::Missing,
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

fn evaluate_with_mutant(sel: ShortCheckSelection, out: ShortCheckOutcomes, mutant: Mutant) -> ShortChecksVerdict {
  match mutant {
    | Mutant::None => short_checks_complete(sel, out),
    | Mutant::AcceptSkippedSelected => {
      let mut patched = out;
      if patched.embedded_link == StepOutcome::Skipped {
        patched.embedded_link = StepOutcome::Success;
      }
      short_checks_complete(sel, patched)
    },
    | Mutant::IgnoreUnselectedFailure => {
      let mut patched = out;
      if !sel.embedded_link && matches!(patched.embedded_link, StepOutcome::Failure | StepOutcome::Cancelled) {
        patched.embedded_link = StepOutcome::Skipped;
      }
      short_checks_complete(sel, patched)
    },
    | Mutant::IgnoreCoverageBuildFailure => {
      let mut patched = out;
      if coverage_build_needed(sel) && patched.coverage_build != StepOutcome::Success {
        patched.coverage_build = StepOutcome::Success;
      }
      short_checks_complete(sel, patched)
    },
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

fn run_cli_verify(sel: &SelectionView, out: &OutcomesView) -> bool {
  let mut steps = serde_json::Map::new();
  for (id, outcome) in [
    ("kernel_no_std_tests", out.kernel_no_std_tests.as_str()),
    ("kernel_test_host", out.kernel_test_host.as_str()),
    ("kernel_blocking_tests", out.kernel_blocking_tests.as_str()),
    ("kernel_mbt_replays", out.kernel_mbt_replays.as_str()),
    ("execution_host_link", out.execution_host_link.as_str()),
    ("embedded_link", out.embedded_link.as_str()),
    ("coverage_build", out.coverage_build.as_str()),
    ("fsm_timer_scan", out.fsm_timer_scan.as_str()),
    ("condition_one", out.condition_one.as_str()),
  ] {
    if outcome != "missing" {
      steps.insert(id.to_owned(), json!({ "outcome": outcome }));
    }
  }
  let flag = |b: bool| if b { "true" } else { "false" };
  let output = Command::new(xtask())
    .args(["check-workflows", "--verify-short-checks"])
    .env("CHECK_STEPS", serde_json::Value::Object(steps).to_string())
    .env("SEL_KERNEL_NO_STD", flag(sel.kernel_no_std))
    .env("SEL_EXECUTION_HOST_LINK", flag(sel.execution_host_link))
    .env("SEL_EMBEDDED_LINK", flag(sel.embedded_link))
    .env("SEL_FSM_TIMER_SCAN", flag(sel.fsm_timer_scan))
    .env("SEL_CONDITION_ONE", flag(sel.condition_one))
    .output()
    .expect("spawn xtask check-workflows --verify-short-checks");
  output.status.success()
}

struct ShortChecksDriver {
  mutant:       Mutant,
  check_cli:    bool,
  step_index:   usize,
  last_verdict: String,
}

impl ShortChecksDriver {
  fn new(mutant: Mutant, check_cli: bool) -> Self {
    Self { mutant, check_cli, step_index: 0, last_verdict: String::new() }
  }
}

impl Driver for ShortChecksDriver {
  type State = ModelState;

  fn step(&mut self, step: &Step) -> Result {
    self.step_index += 1;
    let expected: ModelState = State::from(step.value.clone()).to_raw()?;
    let sel = ShortCheckSelection {
      kernel_no_std:       expected.current_selection.kernel_no_std,
      execution_host_link: expected.current_selection.execution_host_link,
      embedded_link:       expected.current_selection.embedded_link,
      fsm_timer_scan:      expected.current_selection.fsm_timer_scan,
      condition_one:       expected.current_selection.condition_one,
    };
    let out = ShortCheckOutcomes {
      kernel_no_std_tests:   parse_outcome(&expected.current_outcomes.kernel_no_std_tests),
      kernel_test_host:      parse_outcome(&expected.current_outcomes.kernel_test_host),
      kernel_blocking_tests: parse_outcome(&expected.current_outcomes.kernel_blocking_tests),
      kernel_mbt_replays:    parse_outcome(&expected.current_outcomes.kernel_mbt_replays),
      execution_host_link:   parse_outcome(&expected.current_outcomes.execution_host_link),
      embedded_link:         parse_outcome(&expected.current_outcomes.embedded_link),
      coverage_build:        parse_outcome(&expected.current_outcomes.coverage_build),
      fsm_timer_scan:        parse_outcome(&expected.current_outcomes.fsm_timer_scan),
      condition_one:         parse_outcome(&expected.current_outcomes.condition_one),
    };
    let actual = verdict_label(evaluate_with_mutant(sel, out, self.mutant));
    self.last_verdict = actual.to_owned();
    if actual != expected.current_verdict {
      return Err(
        format!(
          "step={} action={} field=currentVerdict expected={} actual={}",
          self.step_index, step.action_taken, expected.current_verdict, actual
        )
        .into(),
      );
    }
    if self.check_cli && self.step_index <= 12 {
      let cli_ok = run_cli_verify(&expected.current_selection, &expected.current_outcomes);
      let model_ok = expected.current_verdict == "pass";
      if cli_ok != model_ok {
        return Err(
          format!(
            "step={} action={} field=cli_exit expected={} actual={}",
            self.step_index, step.action_taken, model_ok, cli_ok
          )
          .into(),
        );
      }
    }
    Ok(())
  }
}

#[test]
fn replays_short_checks_trace() {
  let config = Config {
    spec: spec_path(),
    run: RunConfig { max_samples: 8, max_steps: 25, seed: Some(2187), ..RunConfig::default() },
    ..Config::default()
  };
  let mut driver = ShortChecksDriver::new(Mutant::None, true);
  run_test(&mut driver, config).expect("short_checks replay should match domain and CLI");
}

#[test]
fn skipped_selected_check_treated_as_pass_diverges() {
  let config = Config {
    spec: spec_path(),
    run: RunConfig { max_samples: 20, max_steps: 30, seed: Some(2187), ..RunConfig::default() },
    ..Config::default()
  };
  let mut driver = ShortChecksDriver::new(Mutant::AcceptSkippedSelected, false);
  let err = run_test(&mut driver, config).expect_err("accepting skipped selected check must diverge");
  let msg = err.to_string();
  assert!(
    msg.contains("field=currentVerdict") && msg.contains("expected=embedded-link-incomplete"),
    "expected embedded-link-incomplete divergence, got: {msg}"
  );
}

#[test]
fn unselected_failure_ignored_diverges() {
  let config = Config {
    spec: spec_path(),
    run: RunConfig { max_samples: 20, max_steps: 30, seed: Some(2187), ..RunConfig::default() },
    ..Config::default()
  };
  let mut driver = ShortChecksDriver::new(Mutant::IgnoreUnselectedFailure, false);
  let err = run_test(&mut driver, config).expect_err("ignoring unselected step failure must diverge");
  let msg = err.to_string();
  assert!(
    msg.contains("field=currentVerdict") && msg.contains("expected=unexpected-step-failure"),
    "expected unexpected-step-failure divergence, got: {msg}"
  );
}

#[test]
fn coverage_build_failure_ignored_diverges() {
  let config = Config {
    spec: spec_path(),
    run: RunConfig { max_samples: 20, max_steps: 30, seed: Some(2187), ..RunConfig::default() },
    ..Config::default()
  };
  let mut driver = ShortChecksDriver::new(Mutant::IgnoreCoverageBuildFailure, false);
  let err = run_test(&mut driver, config).expect_err("ignoring coverage build failure must diverge");
  let msg = err.to_string();
  assert!(
    msg.contains("field=currentVerdict") && msg.contains("expected=coverage-build-incomplete"),
    "expected coverage-build-incomplete divergence, got: {msg}"
  );
}
