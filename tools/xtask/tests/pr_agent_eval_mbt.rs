// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/pr_agent_eval.qnt` through the real `pr-agent-eval score` command. Each Quint
//! state is turned into stored PR-Agent output for an arm and for A0, and the scorer's bar,
//! adoption and halving decisions must equal the state's.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{id, Command},
  sync::OnceLock,
};

use pr_agent_eval_domain::{adopt, bar, halves, Runs, Tally, Verdict};
use serde_json::{json, Value};

const COMMIT: &str = "1111111111111111111111111111111111111111";

fn binary() -> &'static Path {
  static BINARY: OnceLock<PathBuf> = OnceLock::new();
  BINARY.get_or_init(|| {
    let output = Command::new(env!("CARGO"))
      .args(["build", "--locked", "-p", "xtask", "--bin", "pr-agent-eval", "--message-format=json"])
      .output()
      .unwrap();
    assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
    String::from_utf8(output.stdout)
      .unwrap()
      .lines()
      .filter_map(|line| serde_json::from_str::<Value>(line).ok())
      .find_map(|row| row["executable"].as_str().map(PathBuf::from))
      .unwrap()
  })
}

#[derive(Clone, Copy, PartialEq)]
enum Mutation {
  None,
  /// The arm never raises the labelled valid finding (the negative control #1118 asks for).
  DropValid,
  /// The findings that need hand labels are labelled behind the scorer's back.
  HideUnlabelled,
}

fn int(v: &Value) -> usize {
  v["#bigint"].as_str().unwrap().parse().unwrap()
}

fn ints(v: &Value) -> Vec<usize> {
  v.as_array().unwrap().iter().map(int).collect()
}

fn label(id: String, path: String, class: &str) -> Value {
  json!({"id": id, "pr": 1, "commit": COMMIT, "command": "review", "path": path, "lines": [1, 1],
    "header": "h", "text": "plain text", "self_score": null, "class": class, "evidence": "fixture"})
}

fn issue(path: String, header: &str) -> Value {
  json!({"relevant_file": path, "issue_header": header, "issue_content": "plain text", "start_line": 1, "end_line": 1})
}

fn write(path: &Path, value: &Value) {
  fs::create_dir_all(path.parent().unwrap()).unwrap();
  fs::write(path, value.to_string()).unwrap();
}

/// Stores three runs of one arm; entry `t1-1` carries every finding, the others none.
fn store(root: &Path, arm: &str, prs: usize, runs: &[Vec<Value>]) {
  for (r, issues) in runs.iter().enumerate() {
    for pr in 1..=prs {
      let found = if pr == 1 { issues.clone() } else { Vec::new() };
      let path = root.join(arm).join(format!("run-{}", r + 1)).join(format!("t1-{pr}.review.json"));
      write(&path, &json!({"review": {"key_issues_to_review": found}}));
    }
  }
}

fn replay(root: &Path, input: &Value, mutation: Mutation) -> Value {
  let prs = int(&input["prs"]);
  let (valid, falses, low) = (ints(&input["valid"]), ints(&input["falses"]), ints(&input["low"]));
  let (unlabelled, patterns, a0) = (ints(&input["unlabelled"]), ints(&input["patterns"]), ints(&input["a0"]));
  let entries: Vec<Value> = (1..=prs).map(|pr| json!({"pr": pr, "commit": COMMIT})).collect();
  write(
    &root.join("data/manifest.json"),
    &json!({"repository": "o/r", "commands": ["review"], "runs": 3, "tier1": entries, "tier2": []}),
  );
  let mut labels = vec![label("V".into(), "valid.rs".into(), "TP_UNIQUE")];
  labels.extend((0..9).map(|i| label(format!("F{i}"), format!("false{i}.rs"), "FP_FACTUAL")));
  labels.extend((0..30).map(|i| label(format!("L{i}"), format!("low{i}.rs"), "LOW_VALUE_NIT")));
  if mutation == Mutation::HideUnlabelled {
    labels.extend((0..9).map(|i| label(format!("N{i}"), format!("new{i}.rs"), "LOW_VALUE_NIT")));
  }
  write(&root.join("data/labels.json"), &json!({"labels": labels}));
  let arm: Vec<Vec<Value>> = (0..3)
    .map(|r| {
      let mut issues = Vec::new();
      if valid[r] == 1 && mutation != Mutation::DropValid {
        issues.push(issue("valid.rs".into(), "Defect"));
      }
      issues.extend((0..falses[r]).map(|i| issue(format!("false{i}.rs"), "Defect")));
      issues.extend(
        (0..low[r]).map(|i| issue(format!("low{i}.rs"), if i < patterns[r] { "Possible Issue" } else { "Nit" })),
      );
      issues.extend((0..unlabelled[r]).map(|i| issue(format!("new{i}.rs"), "Defect")));
      issues
    })
    .collect();
  store(root, "arm", prs, &arm);
  let a0_rec = int(&input["a0Rec"]);
  let baseline: Vec<Vec<Value>> = (0..3)
    .map(|r| {
      let mut issues: Vec<Value> = (0..a0[r]).map(|i| issue(format!("low{i}.rs"), "Nit")).collect();
      if r < a0_rec {
        issues.push(issue("valid.rs".into(), "Defect"));
      }
      issues
    })
    .collect();
  store(root, "A0", prs, &baseline);
  let output = Command::new(binary())
    .arg("score")
    .args(["--data".as_ref(), root.join("data").as_os_str()])
    .args(["--out".as_ref(), root.as_os_str()])
    .args(["--baseline", "A0", "arm"])
    .output()
    .unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice::<Value>(&output.stdout).unwrap()["arms"][0].clone()
}

/// The pure rules on the state's counts, in the scorer's report format.
fn domain(input: &Value) -> Value {
  let sum = |field: &str| u32::try_from(ints(&input[field]).iter().sum::<usize>()).unwrap();
  let runs = |v: Vec<usize>| Runs {
    first:  u32::try_from(v[0]).unwrap(),
    second: u32::try_from(v[1]).unwrap(),
    third:  u32::try_from(v[2]).unwrap(),
  };
  let (falses, low, unlabelled) = (ints(&input["falses"]), ints(&input["low"]), ints(&input["unlabelled"]));
  let non_valid: Vec<usize> = (0..3).map(|r| falses[r] + low[r] + unlabelled[r]).collect();
  let verdict = bar(Tally {
    valid:          sum("valid"),
    false_findings: sum("falses"),
    non_valid:      sum("falses") + sum("low") + sum("unlabelled"),
    slots:          3 * u32::try_from(int(&input["prs"])).unwrap(),
    pattern_hits:   sum("patterns"),
    unlabelled:     sum("unlabelled"),
  });
  let (a0, arm) = (runs(ints(&input["a0"])), runs(non_valid));
  json!({
    "bar": match verdict { Verdict::Blocking => "blocking".to_owned(), Verdict::Rejected(r) => format!("rejected:{r:?}") },
    "adopted": adopt(a0, arm, sum("valid") as usize >= int(&input["a0Rec"])),
    "halves": halves(a0, arm),
  })
}

/// The first state and field where the scorer disagrees with the model. The pure rules must
/// agree with the model on every state whatever the mutation, which only touches stored output.
fn compare(mutation: Mutation) -> Result<(), (usize, &'static str)> {
  let trace: Value = serde_json::from_str(include_str!("pr_agent_eval.json")).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 11);
  for (index, state) in states.iter().enumerate() {
    let root = env::temp_dir().join(format!("pr-agent-eval-{}-{index}-{}", id(), mutation as u8));
    let report = replay(&root, &state["input"], mutation);
    fs::remove_dir_all(root).unwrap();
    let pure = domain(&state["input"]);
    for field in ["adopted", "bar", "halves"] {
      assert_eq!(pure[field], state[field], "domain diverges at state {index} on {field}");
      if report[field] != state[field] {
        return Err((index, field));
      }
    }
  }
  Ok(())
}

#[test]
fn decision_rules() {
  assert_eq!(compare(Mutation::None), Ok(()));
}

#[test]
fn rejects_arm_missing_labelled_valid_finding() {
  assert_eq!(compare(Mutation::DropValid), Err((0, "adopted")));
}

#[test]
fn rejects_hidden_unlabelled_findings() {
  assert_eq!(compare(Mutation::HideUnlabelled), Err((1, "bar")));
}
