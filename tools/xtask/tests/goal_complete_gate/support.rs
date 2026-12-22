// SPDX-License-Identifier: Apache-2.0
//! Shared fixture builders and runners for `xtask goal-complete-gate` integration tests.

use std::{
  fs,
  path::{Path, PathBuf},
  process::Output,
};

use serde_json::{json, Value};
use workflow_verify::xtask_cli;

pub const SLUG: &str = "20260101-000000-test-run";
pub const UUID: &str = "11111111-2222-3333-4444-555555555555";

pub fn repo_root() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("ledger/nodes.yaml").is_file())
    .expect("repository root")
    .to_path_buf()
}

pub fn write_file(path: &Path, text: &str) {
  if let Some(parent) = path.parent() {
    fs::create_dir_all(parent).unwrap();
  }
  fs::write(path, text).unwrap();
}

pub fn copy_baseline(root: &Path) {
  let baseline = repo_root().join("tools/pekko-source/pekko-baseline.env");
  write_file(&root.join("tools/pekko-source/pekko-baseline.env"), &fs::read_to_string(baseline).unwrap());
}

pub fn node_yaml(node_id: &str, status: &str, goal: Option<&str>) -> String {
  let goal_line = goal.unwrap_or("null");
  let cases = if status == "green" { "  cases:\n    total: 0\n    ported: 0\n    passing: 0\n" } else { "" };
  format!("- id: {node_id}\n  kind: test\n  pekko:\n    module: stub\n  status: {status}\n  goal: {goal_line}\n{cases}")
}

pub fn ledger_yaml(nodes: &[(&str, &str, Option<&str>)]) -> String {
  let mut out = String::from("nodes:\n");
  for &(id, status, goal) in nodes {
    out.push_str(&node_yaml(id, status, goal));
  }
  out
}

pub fn goal_doc(goal_id: &str, ids: &[&str], columns: &str) -> String {
  let (header, rows): (&str, String) = match columns {
    | "two" => ("| id | ケース数（近似） |\n|---|---|\n", ids.iter().map(|i| format!("| `{i}` | 1 |\n")).collect()),
    | "five" => (
      "| 処理順 | id | kind | ケース数（近似） | needs.testkit |\n|---|---|---|---|---|\n",
      ids.iter().map(|i| format!("| 1 | `{i}` | test | 1 | none |\n")).collect(),
    ),
    | other => panic!("unknown columns format: {other}"),
  };
  format!("# ゴール {goal_id}：テスト用のゴール\n\n本文。\n\n## 対象ノード（{}件）\n\n{header}{rows}\n", ids.len())
}

pub fn order_with(paths: &[&str]) -> String {
  let body: Vec<String> = paths.iter().map(|p| format!("参照: {p}")).collect();
  format!("# タスク\n\nこのゴールを進める。\n\n{}\n", body.join("\n"))
}

pub fn one_goal_doc(goal_id: &str, ids: &[&str], columns: &str) -> Vec<(String, String)> {
  vec![(format!("{}-stub.md", goal_id.to_ascii_lowercase()), goal_doc(goal_id, ids, columns))]
}

pub fn make_run(root: &Path, order_text: &str, ledger: &str, goal_docs: &[(String, String)]) -> PathBuf {
  let run = root.join(".fraktor-state/runs").join(SLUG);
  let response = run.join("context/system-commands").join(UUID).join("response.txt");
  write_file(&response, "dummy\n");
  write_file(&run.join("context/task/order.md"), order_text);
  write_file(&root.join("ledger/nodes.yaml"), ledger);
  copy_baseline(root);
  for (name, text) in goal_docs {
    write_file(&root.join("docs/goals").join(name), text);
  }
  response
}

pub fn make_run_without_order(root: &Path, task_text: &str, ledger: &str, goal_docs: &[(String, String)]) -> PathBuf {
  let run = root.join(".fraktor-state/runs").join(SLUG);
  let response = run.join("context/system-commands").join(UUID).join("response.txt");
  write_file(&response, "dummy\n");
  write_file(&run.join("meta.json"), &json!({ "task": task_text }).to_string());
  write_file(&root.join("ledger/nodes.yaml"), ledger);
  copy_baseline(root);
  for (name, text) in goal_docs {
    write_file(&root.join("docs/goals").join(name), text);
  }
  response
}

pub fn run_gate(root: &Path, response: Option<&Path>) -> Value {
  let mut cmd = xtask_cli();
  cmd
    .arg("goal-complete-gate")
    .current_dir(root)
    .env_remove("TAKT_PREVIOUS_RESPONSE_FILE")
    .env_remove("PEKKO_BASELINE_FILE");
  if let Some(resp) = response {
    cmd.env("TAKT_PREVIOUS_RESPONSE_FILE", resp);
  }
  let output = cmd.output().expect("run xtask goal-complete-gate");
  assert_eq!(
    output.status.code(),
    Some(0),
    "gate must always exit 0 for takt output: json; got {:?}\nstdout={}\nstderr={}",
    output.status.code(),
    String::from_utf8_lossy(&output.stdout),
    String::from_utf8_lossy(&output.stderr)
  );
  serde_json::from_slice(&output.stdout).expect("valid JSON output")
}

pub fn run_gate_args(cwd: &Path, args: &[&str]) -> Output {
  xtask_cli()
    .arg("goal-complete-gate")
    .args(args)
    .current_dir(cwd)
    .env_remove("TAKT_PREVIOUS_RESPONSE_FILE")
    .env_remove("PEKKO_BASELINE_FILE")
    .output()
    .expect("run xtask goal-complete-gate")
}

pub fn exit_code(result: &Value) -> i64 {
  result["exit_code"].as_i64().expect("integer exit_code")
}

pub fn output_str(result: &Value) -> &str {
  result["output"].as_str().unwrap_or("")
}

pub fn detail_str(result: &Value) -> &str {
  result["detail"].as_str().unwrap_or("")
}
