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
    .find(|dir| dir.join("Cargo.toml").is_file() && dir.join("scripts/select_pr_ci_jobs.py").is_file())
    .expect("repository root");
  let actor_dir = if repo_root.join("crates/fraktor-actor/Cargo.toml").is_file() {
    "crates/fraktor-actor"
  } else {
    "crates/actor/bundle"
  };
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
      cmd.args([
        "--files",
        &format!("{actor_dir}/src/lib.rs"),
        &format!("{actor_dir}/tests/spec.rs"),
        "docs/verification/public-api-coverage.tsv",
      ]);
    },
    | "has_non_product" => {
      let tool = "tools/xtask/xtask/src/main.rs";
      cmd.args(["--files", &format!("{actor_dir}/src/lib.rs"), tool, "docs/verification/public-api-coverage.tsv"]);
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

#[test]
fn check_tools_needed_handles_grouped_layout_boundaries_and_fail_closed_manifests() {
  let run_cli = |root: &Path, files: &[&str]| {
    Command::new(xtask())
      .args(["check-tools-needed", "--root", root.to_str().unwrap(), "--event", "pull_request", "--docs-only", "false"])
      .arg("--files")
      .args(files)
      .output()
      .unwrap()
  };
  let write_ws = |root: &Path, crates: &[(&str, &str)]| {
    let mut members = Vec::new();
    for (dir, pkg) in crates {
      let manifest = root.join(dir).join("Cargo.toml");
      std::fs::create_dir_all(manifest.parent().unwrap()).unwrap();
      std::fs::write(&manifest, format!("[package]\nname = \"{pkg}\"\nversion = \"0.1.0\"\n")).unwrap();
      members.push(format!("\"{dir}\""));
    }
    std::fs::write(root.join("Cargo.toml"), format!("[workspace]\nmembers = [{}]\n", members.join(", "))).unwrap();
  };

  let flat = tempfile::tempdir().unwrap();
  let grouped = tempfile::tempdir().unwrap();
  write_ws(flat.path(), &[("crates/fraktor-actor", "fraktor-actor")]);
  write_ws(grouped.path(), &[("crates/actor/bundle", "fraktor-actor")]);
  for (f, g, want) in [
    ("crates/fraktor-actor/src/lib.rs", "crates/actor/bundle/src/lib.rs", "false"),
    ("crates/fraktor-actor/build.rs", "crates/actor/bundle/build.rs", "true"),
    ("crates/fraktor-actor-kernel/src/lib.rs", "crates/actor/kernel/src/lib.rs", "true"),
    ("crates/unregistered/src/lib.rs", "crates/unregistered/src/lib.rs", "true"),
  ] {
    let out_f = run_cli(flat.path(), &[f]);
    let out_g = run_cli(grouped.path(), &[g]);
    assert_eq!(String::from_utf8_lossy(&out_f.stdout).trim(), want, "{f}");
    assert_eq!(String::from_utf8_lossy(&out_g.stdout).trim(), want, "{g}");
  }

  // Broken manifest, duplicate package name, and zero crates fail closed with stderr warning.
  for (label, setup) in [
    ("broken", Box::new(|r: &Path| std::fs::write(r.join("Cargo.toml"), "[workspace\nbroken").unwrap()) as Box<dyn Fn(&Path)>),
    (
      "duplicate",
      Box::new(|r: &Path| write_ws(r, &[("crates/a", "fraktor-dup"), ("crates/b", "fraktor-dup")])),
    ),
    ("empty", Box::new(|r: &Path| std::fs::write(r.join("Cargo.toml"), "[workspace]\nmembers = [\"examples\"]\n").unwrap())),
  ] {
    let dir = tempfile::tempdir().unwrap();
    setup(dir.path());
    let out = run_cli(dir.path(), &["crates/a/src/lib.rs"]);
    assert_eq!(out.status.code(), Some(0), "{label}");
    assert_eq!(String::from_utf8_lossy(&out.stdout).trim(), "true", "{label}");
    assert!(String::from_utf8_lossy(&out.stderr).contains("warning:"), "{label}");
  }
}
