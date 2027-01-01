// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/mbt_gate_layers.qnt` (#1225): for each set of MBT gate calls in the fast gates,
//! `workflows_domain::runs_both_modes` and then `xtask check-workflows` must give the model's
//! verdict.
use std::{fs, os::unix::fs::symlink, path::Path, process::Output};

use serde_json::Value;
use tempfile::tempdir;
use workflow_verify::xtask_cli;
use workflows_domain::{runs_both_modes, GateCall, Interpreter, Layers};

const SCRIPT: &str = include_str!("../../../scripts/check_fast_gates.sh");
const REJECTION: &str = "check_fast_gates.sh must run the MBT gate on every layer";

/// A change to how a trace state is written into the script, never to the trace.
#[derive(Clone, Copy, PartialEq)]
enum Mutant {
  None,
  /// The call keeps the gate it had before it ran on every diff.
  OldLabel,
  /// The call is written without its layer flag.
  DroppedFlag,
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   &'static str,
  field:    &'static str,
  expected: &'static str,
  actual:   &'static str,
}

fn calls(state: &Value) -> Vec<GateCall> {
  let calls = state["calls"].as_array().unwrap();
  calls
    .iter()
    .map(|call| GateCall {
      interpreter: match call["interpreter"].as_str().unwrap() {
        | "uv" => Interpreter::Uv,
        | "python3" => Interpreter::Python3,
        | other => panic!("unknown interpreter {other}"),
      },
      layers:      match call["layers"].as_str().unwrap() {
        | "every" => Layers::Every,
        | "io-adaptor" => Layers::IoAdaptor,
        | "trace-rules" => Layers::TraceRules,
        | "other" => Layers::Other,
        | other => panic!("unknown layers {other}"),
      },
    })
    .collect()
}

fn line(call: GateCall, mutant: Mutant) -> String {
  let gate = if mutant == Mutant::OldLabel { "python" } else { "mbt" };
  let command = match call.interpreter {
    | Interpreter::Uv => "uv run python3 scripts/check_mbt_gate.py",
    | Interpreter::Python3 => "python3 scripts/check_mbt_gate.py",
  };
  let flag = match (call.layers, mutant) {
    | (_, Mutant::DroppedFlag) | (Layers::Every, _) => "",
    | (Layers::IoAdaptor, _) => " --io-adaptor",
    | (Layers::TraceRules, _) => " --trace-rules",
    | (Layers::Other, _) => " --summary",
  };
  format!("  queue_task \"{gate}\" \"scripts/check_mbt_gate.py{flag}\" {command}{flag}\n")
}

fn check_workflows(script: &str) -> Output {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let root = tempdir().unwrap();
  fs::create_dir(root.path().join("scripts")).unwrap();
  for path in [".github", "Makefile.toml", "scripts/check_pr.sh", "scripts/select_check_pr_jobs.py"] {
    symlink(repo.join(path), root.path().join(path)).unwrap();
  }
  fs::copy(repo.join("scripts/syn_check.sh"), root.path().join("scripts/syn_check.sh")).unwrap();
  fs::write(root.path().join("scripts/check_fast_gates.sh"), script).unwrap();
  // check-workflows runs scripts/syn_check.sh on this tree, which scans every crate of the repository (#1873).
  fs::copy(repo.join("Cargo.toml"), root.path().join("Cargo.toml")).unwrap();
  for path in ["crates", "examples", "tools", "Cargo.lock"] {
    symlink(repo.join(path), root.path().join(path)).unwrap();
  }
  xtask_cli().arg("check-workflows").current_dir(root.path()).output().unwrap()
}

fn observe(script: &str) -> &'static str {
  let output = check_workflows(script);
  let stderr = String::from_utf8_lossy(&output.stderr);
  match output.status.code() {
    | Some(0) => "accepted",
    | Some(1) if stderr.starts_with(REJECTION) => "rejected",
    | code => panic!("unexpected check-workflows exit {code:?}: {stderr}"),
  }
}

fn verdict(accepted: bool) -> &'static str {
  if accepted {
    "accepted"
  } else {
    "rejected"
  }
}

fn replay(mutant: Mutant) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("mbt_gate_layers.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 11);
  for (step, state) in states.iter().enumerate() {
    let action = if step == 0 { "init" } else { "step" };
    let expected = verdict(state["result"].as_bool().unwrap());
    let calls = calls(state);
    let domain = verdict(runs_both_modes(&calls));
    if domain != expected {
      return Err(Divergence { step, action, field: "domain", expected, actual: domain });
    }
    let mut script: String = calls.iter().map(|call| line(*call, mutant)).collect();
    for line in SCRIPT.lines().filter(|line| !line.contains("scripts/check_mbt_gate.py")) {
      script.push_str(line);
      script.push('\n');
    }
    let actual = observe(&script);
    if actual != expected {
      return Err(Divergence { step, action, field: "cli", expected, actual });
    }
  }
  Ok(())
}

#[test]
fn replays_mbt_gate_layers_trace() {
  assert_eq!(replay(Mutant::None), Ok(()));
}

#[test]
fn old_label_diverges() {
  let divergence =
    Divergence { step: 0, action: "init", field: "cli", expected: "accepted", actual: "rejected" };
  assert_eq!(replay(Mutant::OldLabel), Err(divergence));
}

#[test]
fn dropped_flag_diverges() {
  let divergence =
    Divergence { step: 0, action: "init", field: "cli", expected: "accepted", actual: "rejected" };
  assert_eq!(replay(Mutant::DroppedFlag), Err(divergence));
}

#[test]
fn the_fast_gates_run_both_modes() {
  assert_eq!(observe(SCRIPT), "accepted");
}

/// A check of every diff is called twice. A script that lost one of the calls is rejected by name.
#[test]
fn a_check_of_every_diff_needs_both_calls() {
  for (gate, name, args) in [
    ("mbt", "mbt-replay-policy", "mbt-replay-policy"),
    ("spec-kind", "spec-kind", "spec-kind ."),
    ("qnt-spec-lint", "qnt-spec-lint", "qnt-spec-lint ."),
    ("itf-cache-size-cap", "itf-cache size-cap", "itf-cache size-cap"),
  ] {
    let call = format!("cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- {args}");
    for line in [format!("  {call}\n"), format!("queue_task \"{gate}\" \"xtask {name}\" {call}\n")] {
      assert_eq!(SCRIPT.matches(&line).count(), 1, "{line}");
      let output = check_workflows(&SCRIPT.replace(&line, ""));
      let stderr = String::from_utf8_lossy(&output.stderr);
      let reason =
        format!("check_fast_gates.sh must run `xtask {name}` both on empty-gate diffs and in the `{gate}` gate");
      assert!(output.status.code() == Some(1) && stderr.starts_with(&reason), "{line}: {stderr}");
    }
  }
}
