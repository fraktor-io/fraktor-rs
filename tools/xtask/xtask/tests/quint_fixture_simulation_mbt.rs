// SPDX-License-Identifier: Apache-2.0
//! Real-path replay of `tools/xtask/specs/quint_fixture_simulation.qnt` (#1746).
//!
//! Every trace state names one judged `quint run` of a simulation declaration and the
//! registration of its output. Each state is replayed on a sample spec: Quint itself
//! confirms the sample meets the state's facts, `xtask quint-fixtures` must exit with the
//! spec's status and diagnostic, and `quint_fixtures_domain` must give the spec's verdict.
//! The negative traces are the spec's mutants, and each replay names the step, the field
//! and the two values that diverged.
//!
//! Quint 0.35.0 exits 0 on `--observation` only after printing `Observed complete`, so a
//! fixed step that exits 0 without it is covered by the spec and Lean, not replayed here.
use std::{
  fs,
  path::{Path, PathBuf},
  process::Command,
  sync::OnceLock,
};

use quint_fixtures_domain::{role_carried, simulation_has_rows, simulation_outcome_ok};
use serde_json::{json, Value};

const GENERATOR: &str = "tools/xtask/xtask/src/quint_fixtures.rs";

fn xtask() -> &'static Path {
  static CLI: OnceLock<PathBuf> = OnceLock::new();
  CLI.get_or_init(|| {
    if let Some(path) = option_env!("CARGO_BIN_EXE_xtask") {
      return PathBuf::from(path);
    }
    let output = Command::new(env!("CARGO"))
      .args(["build", "-j2", "--locked", "-p", "xtask", "--bin", "xtask", "--message-format=json"])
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

fn repo_root() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR")).ancestors().find(|p| p.join("package.json").is_file()).unwrap().to_path_buf()
}

fn traces(fixture: &str) -> Vec<Value> {
  let fixture: Value = serde_json::from_str(fixture).unwrap();
  fixture["verdictsTest"].as_array().unwrap().clone()
}

struct Case {
  counterexample: bool,
  exit_code:      i32,
  observed:       bool,
  violated:       bool,
  states:         usize,
  declared:       bool,
  negative:       bool,
}

impl Case {
  fn read(current: &Value) -> Self {
    let flag = |key: &str| current[key].as_bool().unwrap();
    let int = |key: &str| current[key].as_i64().unwrap();
    Self {
      counterexample: flag("counterexample"),
      exit_code:      i32::try_from(int("exitCode")).unwrap(),
      observed:       flag("observed"),
      violated:       flag("violated"),
      states:         usize::try_from(int("states")).unwrap(),
      declared:       flag("declared"),
      negative:       flag("negative"),
    }
  }

  /// The counterexample step: `broken` violates `invariant` at its third state, `holds`
  /// observes `complete` like the fixed step, and `stalls` reaches neither within the steps.
  fn counterexample_step(&self) -> &'static str {
    match (self.counterexample, self.exit_code, self.violated) {
      | (true, 0, _) => "holds",
      | (true, 1, false) => "stalls",
      | _ => "broken",
    }
  }

  fn judged_step(&self) -> &'static str {
    if self.counterexample {
      self.counterexample_step()
    } else {
      "step"
    }
  }

  fn model(&self) -> String {
    let limit = if !self.counterexample && self.states == 1 { 0 } else { 3 };
    let fixed_breaks = !self.counterexample && self.exit_code != 0;
    format!(
      r#"module sample {{
  pure val LIMIT: int = {limit}
  var cursor: int
  var observed: int
  action init = all {{ cursor' = 0, observed' = 0 }}
  action create(bad: bool): bool = all {{
    cursor < LIMIT,
    cursor' = cursor + 1,
    observed' = if (bad and cursor == 1) 99 else cursor + 1,
  }}
  action step = create({fixed_breaks})
  action broken = create(true)
  action holds = create(false)
  action stalls = all {{ cursor' = cursor, observed' = observed }}
  val invariant = observed <= cursor
  val complete = cursor == LIMIT
}}
"#
    )
  }

  /// The file the generator writes when the state passes: the fixed step's rows, then the
  /// final state of `broken`, the one counterexample a passing state can declare.
  fn text(&self) -> String {
    let rows = if self.counterexample { 3 } else { self.states - 1 };
    let row = |cursor: usize, observed: usize| {
      format!("{{\"cursor\": {{\"#bigint\": \"{cursor}\"}}, \"observed\": {{\"#bigint\": \"{observed}\"}}}}")
    };
    let fixed = (1..=rows).map(|n| row(n, n)).collect::<Vec<_>>().join(",\n    ");
    let broken = if self.declared { format!(",\n  \"broken\": {}", row(2, 99)) } else { String::new() };
    format!("{{\n  \"fixed\": [\n    {fixed}\n  ]{broken}\n}}\n")
  }

  fn diagnostic(&self) -> String {
    let step = self.judged_step();
    if self.negative && !self.declared {
      "wrong registration for sample.json in mbt-replays/negative.json".to_owned()
    } else if self.counterexample && !(self.exit_code == 1 && self.violated) {
      format!("sample.qnt --step={step}: expected exit 1 and Invariant violated, got exit {}", self.exit_code)
    } else if !self.counterexample && !(self.exit_code == 0 && self.observed) {
      format!("sample.qnt --step={step}: expected exit 0 and Observed complete, got exit {}", self.exit_code)
    } else {
      format!("sample.qnt --step={step}: no state after the initial one")
    }
  }
}

fn write(root: &Path, file: &str, data: &Value) {
  fs::write(root.join(file), data.to_string()).unwrap();
}

fn setup(root: &Path, case: &Case) {
  fs::create_dir_all(root.join("quint-fixtures")).unwrap();
  fs::create_dir_all(root.join("mbt-replays")).unwrap();
  std::os::unix::fs::symlink(repo_root().join("node_modules"), root.join("node_modules")).unwrap();
  fs::write(root.join("sample.qnt"), case.model()).unwrap();
  let counterexamples = if case.declared { vec![case.counterexample_step()] } else { vec![] };
  write(
    root,
    "quint-fixtures/sample.json",
    &json!({
      "spec": "sample.qnt",
      "out": "sample.json",
      "simulation": {"seed": "0x1", "keys": ["cursor", "observed"], "counterexamples": counterexamples},
    }),
  );
  let registration =
    |role: &str| json!({"spec": "sample.qnt", "generator": GENERATOR, "role": role, "fixture": "sample.json"});
  write(root, "mbt-replays/positive.json", &registration("positive"));
  if case.negative {
    write(root, "mbt-replays/negative.json", &registration("negative"));
  }
}

/// Runs the judged step through Quint directly, so a sample that drifts from the state's
/// facts fails here instead of passing for the wrong reason.
fn assert_facts(root: &Path, case: &Case, index: usize) {
  let step = case.judged_step();
  let output = Command::new(root.join("node_modules/.bin/quint"))
    .current_dir(root)
    .args(["run", "sample.qnt", "--backend=typescript", "--seed=0x1", "--max-steps=32"])
    .args(["--invariant=invariant", "--observation=complete", &format!("--step={step}"), "--out-itf=facts.json"])
    .env_remove("FORCE_COLOR")
    .env("NO_COLOR", "1")
    .output()
    .unwrap();
  let text = format!("{}{}", String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  let states = fs::read(root.join("facts.json"))
    .map_or(0, |bytes| serde_json::from_slice::<Value>(&bytes).unwrap()["states"].as_array().unwrap().len());
  let facts = (output.status.code(), text.contains("Observed complete"), text.contains("Invariant violated"), states);
  assert_eq!(
    facts,
    (Some(case.exit_code), case.observed, case.violated, case.states),
    "step {index}: the sample's --step={step} does not meet the state's facts"
  );
}

#[derive(Debug, PartialEq)]
struct Divergence {
  step:  usize,
  field: &'static str,
  spec:  String,
  real:  String,
}

fn diverge(step: usize, field: &'static str, spec: impl ToString, real: impl ToString) -> Result<(), Divergence> {
  let (spec, real) = (spec.to_string(), real.to_string());
  if spec == real {
    Ok(())
  } else {
    Err(Divergence { step, field, spec, real })
  }
}

fn replay_state(index: usize, state: &Value) -> Result<(), Divergence> {
  let case = Case::read(&state["current"]);
  let result = &state["result"];
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  setup(root, &case);
  assert_facts(root, &case, index);
  let run = |args: &[&str]| Command::new(xtask()).current_dir(root).arg("quint-fixtures").args(args).output().unwrap();
  let output = run(&["sample"]);
  let stderr = String::from_utf8_lossy(&output.stderr);
  let status = output.status.code().unwrap();
  diverge(index, "status", &result["status"], status)?;
  if status == 0 {
    diverge(index, "text", case.text(), fs::read_to_string(root.join("sample.json")).unwrap())?;
    diverge(index, "check", 0, run(&["--check", "sample"]).status.code().unwrap())?;
    fs::write(root.join("sample.json"), case.text().replacen("\"3\"", "\"4\"", 1)).unwrap();
    let stale = run(&["--check", "sample"]);
    diverge(index, "stale check", 1, stale.status.code().unwrap())?;
    let differs = String::from_utf8_lossy(&stale.stderr).contains("sample.json differs from sample.qnt");
    diverge(index, "stale check reason", true, differs)?;
  } else {
    diverge(index, "diagnostic", true, stderr.contains(&case.diagnostic()))?;
  }
  let outcome = simulation_outcome_ok(case.counterexample, case.exit_code, case.observed, case.violated);
  diverge(index, "outcomeOk", &result["outcomeOk"], outcome)?;
  diverge(index, "hasRows", &result["hasRows"], simulation_has_rows(case.states))?;
  diverge(index, "roleOk", &result["roleOk"], role_carried(case.negative, true, case.declared))
}

fn replay(fixture: &str) -> Result<(), Divergence> {
  for (index, state) in traces(fixture).iter().enumerate() {
    replay_state(index, state)?;
  }
  Ok(())
}

#[test]
fn replay_simulation_verdicts() {
  assert_eq!(replay(include_str!("data/quint_fixture_simulation_traces.json")), Ok(()));
}

#[test]
fn counterexample_unchecked_diverges() {
  assert_eq!(
    replay(include_str!("data/quint_fixture_simulation_counterexample_unchecked_traces.json")),
    Err(Divergence { step: 3, field: "status", spec: "0".into(), real: "1".into() })
  );
}

#[test]
fn message_unchecked_diverges() {
  assert_eq!(
    replay(include_str!("data/quint_fixture_simulation_message_unchecked_traces.json")),
    Err(Divergence { step: 4, field: "outcomeOk", spec: "true".into(), real: "false".into() })
  );
}

#[test]
fn rows_unchecked_diverges() {
  assert_eq!(
    replay(include_str!("data/quint_fixture_simulation_rows_unchecked_traces.json")),
    Err(Divergence { step: 5, field: "status", spec: "0".into(), real: "1".into() })
  );
}

#[test]
fn roles_unchecked_diverges() {
  assert_eq!(
    replay(include_str!("data/quint_fixture_simulation_roles_unchecked_traces.json")),
    Err(Divergence { step: 6, field: "status", spec: "0".into(), real: "2".into() })
  );
}

#[test]
fn reject_malformed_simulation_declarations() {
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  let case = Case {
    counterexample: false,
    exit_code:      0,
    observed:       true,
    violated:       false,
    states:         4,
    declared:       true,
    negative:       true,
  };
  setup(root, &case);
  let input = "quint-fixtures/sample.json";
  let declaration: Value = serde_json::from_slice(&fs::read(root.join(input)).unwrap()).unwrap();
  for (field, value, reason) in [
    ("seed", json!("0xZZ"), "seed must be decimal or 0x-prefixed hexadecimal"),
    ("seed", json!("-1"), "seed must be decimal or 0x-prefixed hexadecimal"),
    ("keys", json!([]), "empty, invalid or duplicate names"),
    ("counterexamples", json!(["step"]), "reserved counterexample names"),
    ("counterexamples", json!(["fixed"]), "reserved counterexample names"),
    ("counterexamples", json!(["broken", "broken"]), "empty, invalid or duplicate names"),
    ("runs", json!(["sampleTest"]), "unknown field `runs`"),
  ] {
    let mut changed = declaration.clone();
    changed["simulation"][field] = value.clone();
    write(root, input, &changed);
    let out = Command::new(xtask()).current_dir(root).args(["quint-fixtures", "--inspect"]).output().unwrap();
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "{field}={value}: {stderr}");
    assert!(stderr.contains(reason), "{field}={value}: {stderr}");
  }
}
