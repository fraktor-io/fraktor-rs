// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/quint_path.qnt` (#1819): for each selection line of the trace,
//! `workflows_domain::resolve` must give the quint the model resolves on both runner kinds,
//! `workflows_domain::runs_pinned_quint` the model's verdict, and then `xtask mbt-quint-path` on a
//! repository holding that line and its registration the same verdict.
use std::{fs, path::Path, process::Output};

use serde_json::Value;
use tempfile::tempdir;
use workflow_verify::xtask_cli;
use workflows_domain::{resolve, runs_pinned_quint, QuintInstall, QuintPath, ResolvedQuint, SelectionLine};

const PINNED: &str = r#"PATH="$PWD/node_modules/.bin:$PATH" "#;
const SELECTION: &str = r#"python3 scripts/mbt_test_selection.py --job check run --step "Workflow replays" -- cargo test -j2 --locked --manifest-path tools/xtask/Cargo.toml"#;
const REJECTION: &str = "1 MBT selection line(s) replay Quint through quint-connect without the pinned quint";

/// A change to how a trace state is written into the repository, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// The line is written without the pinned `PATH` prefix, as before #1819.
  DroppedPrefix,
  /// The registration is written with mode `fixture`, so the rule no longer sees its replay.
  FixtureMode,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: &'static str,
  actual:   &'static str,
}

fn line(state: &Value) -> SelectionLine {
  let current = &state["current"];
  SelectionLine {
    replays_quint: current["replaysQuint"].as_bool().unwrap(),
    path:          match current["path"].as_str().unwrap() {
      | "pinned" => QuintPath::Pinned,
      | "inherited" => QuintPath::Inherited,
      | other => panic!("unknown path {other}"),
    },
  }
}

fn resolved(quint: ResolvedQuint) -> &'static str {
  match quint {
    | ResolvedQuint::Pinned => "pinned",
    | ResolvedQuint::Global => "global",
    | ResolvedQuint::Missing => "missing",
  }
}

fn verdict(accepted: bool) -> &'static str {
  if accepted {
    "accepted"
  } else {
    "rejected"
  }
}

/// Runs `xtask mbt-quint-path` on a repository whose ci.yml holds `line` and whose only
/// registration names its step.
fn mbt_quint_path(line: SelectionLine, mutant: Mutant) -> Output {
  let root = tempdir().unwrap();
  let prefix = if line.path == QuintPath::Pinned && mutant != Mutant::DroppedPrefix { PINNED } else { "" };
  let ci = format!(
    "jobs:\n  check-tests:\n    steps:\n      - name: Workflow replays\n        run: |\n          {prefix}{SELECTION}\n"
  );
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  fs::write(root.path().join(".github/workflows/ci.yml"), ci).unwrap();
  let mode = if line.replays_quint && mutant != Mutant::FixtureMode { "quint-connect" } else { "fixture" };
  let registration = serde_json::json!({"mode": mode, "job": "check", "step": "Workflow replays"});
  fs::create_dir(root.path().join("mbt-replays")).unwrap();
  fs::write(root.path().join("mbt-replays/replay.json"), registration.to_string()).unwrap();
  xtask_cli().arg("mbt-quint-path").arg(root.path()).output().unwrap()
}

fn observe(output: &Output) -> &'static str {
  let stderr = String::from_utf8_lossy(&output.stderr);
  match output.status.code() {
    | Some(0) => "accepted",
    | Some(1) if stderr.lines().any(|l| l.starts_with(REJECTION)) => "rejected",
    | code => panic!("unexpected mbt-quint-path exit {code:?}: {stderr}"),
  }
}

fn compare(
  step: usize,
  action: &'static str,
  field: &'static str,
  expected: &'static str,
  actual: &'static str,
) -> Result<(), Divergence> {
  if expected == actual {
    return Ok(());
  }
  Err(Divergence { step, action, field, expected, actual })
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("quint_path.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 11);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let line = line(state);
    let expected = |field: &str| match state[field].as_str().unwrap() {
      | "pinned" => "pinned",
      | "global" => "global",
      | "missing" => "missing",
      | other => panic!("unknown resolved quint {other}"),
    };
    compare(step, action, "hosted", expected("hosted"), resolved(resolve(line.path, QuintInstall::NodeModules)))?;
    let self_hosted = resolved(resolve(line.path, QuintInstall::NodeModulesAndGlobal));
    compare(step, action, "selfHosted", expected("selfHosted"), self_hosted)?;
    let result = verdict(state["result"].as_bool().unwrap());
    compare(step, action, "domain", result, verdict(runs_pinned_quint(line)))?;
    compare(step, action, "cli", result, observe(&mbt_quint_path(line, mutant)))?;
  }
  Ok(())
}

#[test]
fn replays_quint_path_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn dropped_prefix_diverges() {
  let divergence =
    Divergence { step: 0, action: "init", field: "cli", expected: "accepted", actual: "rejected" };
  assert_eq!(replay(Mutant::DroppedPrefix), Err(divergence));
}

#[test]
fn fixture_mode_diverges() {
  let divergence =
    Divergence { step: 1, action: "step", field: "cli", expected: "rejected", actual: "accepted" };
  assert_eq!(replay(Mutant::FixtureMode), Err(divergence));
}

/// The repository's own ci.yml and registrations pass the rule; before #1819 they did not.
#[test]
fn the_repository_pins_quint_for_every_replay() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let output = xtask_cli().arg("mbt-quint-path").arg(repo).output().unwrap();
  assert_eq!(observe(&output), "accepted", "{}", String::from_utf8_lossy(&output.stderr));
}
