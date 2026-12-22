// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::OnceLock,
};

use serde_json::Value;
use workflows_domain::heavy::{heavy_run_due, interval_elapsed, HourlyRuns, LastHeavyRun, LastOutcome};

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
#[derive(Clone, Copy)]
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

/// The verdict of `workflows_domain::heavy_run_due` for the case of one trace state.
fn decide(case: &Value) -> &'static str {
  let outcome = match case["last"].as_str().unwrap() {
    | "none" => return word(heavy_run_due(None)),
    | "running" => LastOutcome::Running,
    | "succeeded" => LastOutcome::Succeeded,
    | "failed" => LastOutcome::Failed,
    | other => panic!("unknown last {other}"),
  };
  let minutes = case["minutes"]["#bigint"].as_str().unwrap().parse().unwrap();
  word(heavy_run_due(Some(LastHeavyRun {
    same_head: case["head"] == "same",
    outcome,
    interval_elapsed: interval_elapsed(minutes),
  })))
}

fn listed_as_last(count: &Value) -> (&'static str, Option<LastHeavyRun>) {
  let n: i64 = count["#bigint"].as_str().unwrap().parse().unwrap();
  if n > 0 {
    ("running", Some(LastHeavyRun { same_head: true, outcome: LastOutcome::Running, interval_elapsed: false }))
  } else {
    ("none", None)
  }
}

fn replay_walk(states: &[Value], mutant: Option<Mutant>) -> Result<(), Divergence> {
  for (step, state) in states.iter().enumerate() {
    let action = state["act"].as_str().unwrap();
    if action != "visit" {
      continue;
    }
    let case = &state["current"];
    let expected = word(state["verdict"].as_bool().unwrap()).to_owned();
    let diverged = |field, actual: String| Divergence {
      trace: "states",
      step,
      action: action.to_owned(),
      field,
      expected: expected.clone(),
      actual,
    };
    let domain = decide(case);
    if domain != expected {
      return Err(diverged("domain", domain.to_owned()));
    }
    let mut last = case["last"].as_str().unwrap();
    let mut minutes = case["minutes"]["#bigint"].as_str().unwrap();
    match mutant {
      | Some(Mutant::FailureAsSuccess) if last == "failed" => last = "succeeded",
      | Some(Mutant::IntervalIgnored) => minutes = "175",
      | _ => (),
    }
    let args = [
      "heavy-due".to_owned(),
      "decide".to_owned(),
      format!("last={last}"),
      format!("head={}", case["head"].as_str().unwrap()),
      format!("minutes={minutes}"),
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

fn replay_round(name: &'static str, states: &[Value], mutant: Option<Mutant>) -> Result<(), Divergence> {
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

fn replay(mutant: Option<Mutant>) -> Result<(), Divergence> {
  let trace: Value = serde_json::from_str(include_str!("data/heavy_dispatch.json")).unwrap();
  assert_eq!(trace["states"].as_array().unwrap().len(), 13);
  replay_walk(trace["states"].as_array().unwrap(), mutant)?;
  for name in ["round", "ci_failure", "cron"] {
    replay_round(name, trace[name].as_array().unwrap(), mutant)?;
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
  assert_eq!(replay(None), Ok(()));
}

#[test]
fn rejects_a_failed_head_that_is_not_rerun() {
  assert_eq!(replay(Some(Mutant::FailureAsSuccess)), Err(divergence("states", 10, "visit", "due", "skip")));
}

#[test]
fn rejects_a_run_started_before_the_interval() {
  assert_eq!(replay(Some(Mutant::IntervalIgnored)), Err(divergence("states", 7, "visit", "skip", "due")));
}

#[test]
fn rejects_a_listed_run_read_as_no_run() {
  assert_eq!(
    replay(Some(Mutant::ListedRunAsNone)),
    Err(divergence("round", 6, "settle", "ci=skip lean=skip quint=skip", "ci=due lean=due quint=due")),
  );
}

#[test]
fn rejects_a_shared_verdict_after_ci_dispatch_fails() {
  assert_eq!(
    replay(Some(Mutant::SharedVerdict)),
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

/// The state of the two-round trace after its first `action`.
fn round_state(action: &str) -> Value {
  let trace: Value = serde_json::from_str(include_str!("data/heavy_dispatch.json")).unwrap();
  let state = trace["round"].as_array().unwrap().iter().find(|state| state["act"] == action);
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
