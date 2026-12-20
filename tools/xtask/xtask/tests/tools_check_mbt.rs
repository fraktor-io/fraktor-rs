// SPDX-License-Identifier: Apache-2.0
//! Real-path replay of `tools/xtask/specs/tools_check.qnt` (#2075).
//!
//! Each trace state is replayed through `tools_check_domain` (`should_run_check_tools` and
//! `check_gate_verdict`) and through the `xtask check-tools-needed` CLI. Negative-control mutants
//! assert the exact diverging step, action, field, and expected/actual values.
use std::{
  path::{Path, PathBuf},
  process::Command,
  sync::OnceLock,
};

use serde_json::Value;
use tools_check_domain::{
  check_gate_verdict, should_run_check_tools, CheckToolsInput, DiffState, EventKind, GateVerdict, JobOutcome,
};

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

fn parse_event(raw: &str) -> EventKind {
  match raw {
    | "pull_request" => EventKind::PullRequest,
    | "merge_group" => EventKind::MergeGroup,
    | "schedule" => EventKind::Schedule,
    | "workflow_dispatch" => EventKind::WorkflowDispatch,
    | _ => EventKind::Other,
  }
}

fn parse_diff(raw: &str) -> DiffState {
  match raw {
    | "unavailable" => DiffState::Unavailable,
    | "empty" => DiffState::Empty,
    | "product_only" => DiffState::ProductCodeOnly,
    | "has_non_product" => DiffState::HasNonProductPath,
    | other => panic!("unknown diff state: {other}"),
  }
}

fn parse_outcome(raw: &str) -> JobOutcome {
  match raw {
    | "success" => JobOutcome::Success,
    | "failure" => JobOutcome::Failure,
    | "cancelled" => JobOutcome::Cancelled,
    | "skipped" => JobOutcome::Skipped,
    | other => panic!("unknown outcome: {other}"),
  }
}

fn observe_cli(event: &str, docs_only: bool, diff: &str) -> bool {
  let repo_root = Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("crates/fraktor-actor/Cargo.toml").is_file())
    .expect("repository root");
  let mut cmd = Command::new(xtask());
  cmd.args([
    "check-tools-needed",
    "--root",
    repo_root.to_str().unwrap(),
    "--event",
    event,
    "--docs-only",
    if docs_only { "true" } else { "false" },
  ]);
  match diff {
    | "unavailable" => {
      cmd.args(["--base", ""]);
    },
    | "empty" => {
      cmd.arg("--files");
    },
    | "product_only" => {
      cmd.args(["--files", "crates/fraktor-actor/src/lib.rs", "crates/fraktor-actor/tests/spec.rs"]);
    },
    | "has_non_product" => {
      cmd.args(["--files", "crates/fraktor-actor/src/lib.rs", "tools/xtask/xtask/src/main.rs"]);
    },
    | other => panic!("unknown diff state: {other}"),
  }
  let output = cmd.output().unwrap();
  assert_eq!(output.status.code(), Some(0), "check-tools-needed: {}", String::from_utf8_lossy(&output.stderr));
  match String::from_utf8(output.stdout).unwrap().trim() {
    | "true" => true,
    | "false" => false,
    | other => panic!("unexpected CLI output: {other}"),
  }
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step: usize,
  action: String,
  field: String,
  expected: bool,
  actual: bool,
}

fn replay(trace: &str) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(trace).expect("expected a Quint tools_check trace");
  let states = trace["verdictsTest"].as_array().unwrap();
  for (step, state) in states.iter().enumerate() {
    let action = state["action"].as_str().unwrap();
    let current = &state["current"];
    let result = &state["result"];

    let event_str = current["event"].as_str().unwrap();
    let docs_only = current["docsOnly"].as_bool().unwrap();
    let diff_str = current["diff"].as_str().unwrap();
    let tests = parse_outcome(current["tests"].as_str().unwrap());
    let lints = parse_outcome(current["lints"].as_str().unwrap());
    let tools = parse_outcome(current["tools"].as_str().unwrap());

    let expected_run = result["shouldRun"].as_bool().unwrap();
    let expected_pass = result["gatePass"].as_bool().unwrap();

    let actual_run =
      should_run_check_tools(CheckToolsInput { event: parse_event(event_str), docs_only, diff: parse_diff(diff_str) });
    if actual_run != expected_run {
      return Err(Divergence {
        step,
        action: action.into(),
        field: "shouldRun".into(),
        expected: expected_run,
        actual: actual_run,
      });
    }

    let cli_run = observe_cli(event_str, docs_only, diff_str);
    if cli_run != expected_run {
      return Err(Divergence {
        step,
        action: action.into(),
        field: "cli.shouldRun".into(),
        expected: expected_run,
        actual: cli_run,
      });
    }

    let actual_pass = check_gate_verdict(tests, lints, actual_run, tools) == GateVerdict::Pass;
    if actual_pass != expected_pass {
      return Err(Divergence {
        step,
        action: action.into(),
        field: "gatePass".into(),
        expected: expected_pass,
        actual: actual_pass,
      });
    }
  }
  Ok(())
}

#[test]
fn replays_tools_check_trace() {
  assert_eq!(replay(include_str!("data/tools_check_traces.json")), Ok(()));
}

#[test]
fn skip_on_non_product_diverges() {
  assert_eq!(
    replay(include_str!("data/tools_check_skip_on_non_product_traces.json")),
    Err(Divergence { step: 2, action: "step".into(), field: "shouldRun".into(), expected: false, actual: true })
  );
}

#[test]
fn skip_on_unavailable_diverges() {
  assert_eq!(
    replay(include_str!("data/tools_check_skip_on_unavailable_traces.json")),
    Err(Divergence { step: 4, action: "step".into(), field: "shouldRun".into(), expected: false, actual: true })
  );
}

#[test]
fn accept_skipped_required_diverges() {
  assert_eq!(
    replay(include_str!("data/tools_check_accept_skipped_required_traces.json")),
    Err(Divergence { step: 3, action: "step".into(), field: "gatePass".into(), expected: true, actual: false })
  );
}

#[test]
fn skip_on_schedule_diverges() {
  assert_eq!(
    replay(include_str!("data/tools_check_skip_on_schedule_traces.json")),
    Err(Divergence { step: 6, action: "step".into(), field: "shouldRun".into(), expected: false, actual: true })
  );
}

#[test]
fn reject_skipped_optional_diverges() {
  assert_eq!(
    replay(include_str!("data/tools_check_reject_skipped_optional_traces.json")),
    Err(Divergence { step: 0, action: "init".into(), field: "gatePass".into(), expected: false, actual: true })
  );
}

#[test]
fn accept_failed_tests_diverges() {
  assert_eq!(
    replay(include_str!("data/tools_check_accept_failed_tests_traces.json")),
    Err(Divergence { step: 11, action: "step".into(), field: "gatePass".into(), expected: true, actual: false })
  );
}
