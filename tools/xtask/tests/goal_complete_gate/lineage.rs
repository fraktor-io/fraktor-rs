// SPDX-License-Identifier: Apache-2.0
//! Retired lineage and carryover tests ported from `goal_complete_gate_lineage_test.py`.

use tempfile::TempDir;

use super::support::{
  copy_baseline, exit_code, make_run, one_goal_doc, order_with, output_str, run_gate, run_gate_args, write_file,
};

const CARRIED_YAML: &str = concat!(
  "    carried:\n",
  "    - name: case\n",
  "      from: old/A.scala\n",
  "      source: new/S.scala L1\n",
  "      rust_test: t.rs\n",
  "      verified_against: v2.0.0\n",
  "      evidence: 1 passed\n",
);

const RETIRED_YAML: &str = concat!(
  "retired:\n",
  "- id: old/A.scala\n",
  "  kind: test\n",
  "  pekko:\n",
  "    module: stub\n",
  "  cases:\n",
  "    ported: 1\n",
  "  goal: G0r\n",
  "  retired:\n",
  "    at: 2026-11-25\n",
  "    reason: moved\n",
  "    successor: new/S.scala\n",
);

fn lineage_node(node_id: &str, goal: &str, status: &str, total: i64, ported: i64, excluded: &str) -> String {
  format!(
    "- id: {node_id}\n  kind: test\n  pekko:\n    module: stub\n  status: {status}\n  cases:\n    total: {total}\n    \
     ported: {ported}\n    passing: {ported}\n{excluded}{CARRIED_YAML}  goal: {goal}\n"
  )
}

fn gate_and_whole(ledger: &str, goal: &str, member: &str) -> (i64, i32) {
  let tmp = TempDir::new().unwrap();
  let order_path = format!("docs/goals/{}-stub.md", goal.to_ascii_lowercase());
  let resp = make_run(tmp.path(), &order_with(&[&order_path]), ledger, &one_goal_doc(goal, &[member], "five"));
  let gate_code = exit_code(&run_gate(tmp.path(), Some(&resp)));
  let whole = run_gate_args(tmp.path(), &["--rollup", "--ledger", "ledger/nodes.yaml"]);
  (gate_code, whole.status.code().unwrap_or(1))
}

#[test]
fn malformed_lineage_is_diagnosed_and_unrelated_goal_continues() {
  let tmp = TempDir::new().unwrap();
  let ledger = concat!(
    "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  cases:\n    total: 0\n    ported: 0\n    passing: 0\n",
    "  goal: G0k\n- id: new/S.scala\n  kind: test\n  pekko:\n    module: stub\n",
    "  status: unported\n  cases:\n    carried: 1\n  goal: null\n",
    "retired:\n- id: old/A.scala\n  kind: test\n  pekko:\n    module: stub\n  goal: G0z\n",
    "  retired:\n    at: 2026-11-25\n    reason: moved\n    successor: [new/S.scala]\n",
  );
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0k-stub.md"]),
    ledger,
    &one_goal_doc("G0k", &["a/A.scala"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  assert_eq!(exit_code(&res), 0, "{res}");
  assert!(output_str(&res).contains("退役・引き継ぎの記録が不足"), "{res}");
}

#[test]
fn retired_side_problem_blocks_successor_goal_and_whole_rollup_only() {
  let template = concat!(
    "nodes:\n- id: new/S.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n",
    "  cases:\n    total: 1\n    ported: 1\n    passing: 1\n",
    "    carried:\n    - name: case\n      from: old/A.scala\n      source: new/S.scala L1\n",
    "      rust_test: t.rs\n      verified_against: v2.0.0\n      evidence: 1 passed\n",
    "  goal: G0s\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  cases:\n    total: 0\n    ported: 0\n    passing: 0\n",
    "  goal: G0t\nretired:\n- id: old/A.scala\n  kind: test\n  pekko:\n    module: stub\n",
    "  cases:\n    ported: 1\n  goal: G0r\n  retired:\n    at: 2026-11-25\n    reason: REASON\n    successor: new/S.scala\n",
  );
  let broken = template.replace("REASON", "''");
  let fixed = template.replace("REASON", "moved");

  // Successor goal fails
  let tmp = TempDir::new().unwrap();
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0s-stub.md"]),
    &broken,
    &one_goal_doc("G0s", &["new/S.scala"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  assert_eq!(exit_code(&res), 1, "{res}");
  assert!(output_str(&res).contains("退役・引き継ぎの記録が不足"), "{res}");

  // Unrelated goal passes; whole rollup fails when broken and passes when fixed
  let tmp = TempDir::new().unwrap();
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0t-stub.md"]),
    &broken,
    &one_goal_doc("G0t", &["a/A.scala"], "five"),
  );
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);
  let whole_bad = run_gate_args(tmp.path(), &["--rollup", "--ledger", "ledger/nodes.yaml"]);
  assert!(!whole_bad.status.success());
  write_file(&tmp.path().join("ledger/nodes.yaml"), &fixed);
  let whole_ok = run_gate_args(tmp.path(), &["--rollup", "--ledger", "ledger/nodes.yaml"]);
  assert!(whole_ok.status.success(), "{}", String::from_utf8_lossy(&whole_ok.stdout));
}

#[test]
fn non_list_retired_diagnosed_without_crashing_even_when_goal_is_green() {
  // Scalar retired
  let tmp = TempDir::new().unwrap();
  write_file(&tmp.path().join("ledger/nodes.yaml"), "nodes: []\nretired: 1\n");
  copy_baseline(tmp.path());
  let out = run_gate_args(tmp.path(), &["--rollup", "--ledger", "ledger/nodes.yaml", "--goal", "G0issue99"]);
  assert_eq!(out.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&out.stdout).contains("retired が配列でない"));

  // Map retired with green goal still exits 1
  let tmp = TempDir::new().unwrap();
  write_file(
    &tmp.path().join("ledger/nodes.yaml"),
    "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  cases:\n    total: 0\n    ported: 0\n    passing: 0\n  goal: G0t\nretired: {}\n",
  );
  copy_baseline(tmp.path());
  let out = run_gate_args(tmp.path(), &["--rollup", "--ledger", "ledger/nodes.yaml", "--goal", "G0t"]);
  assert_eq!(out.status.code(), Some(1));
}

#[test]
fn successor_order_invariance_exclusions_and_unquoted_bad_date() {
  // 43k: Named successor judged identically regardless of node order
  let right = lineage_node("new/S.scala", "G0s", "green", 1, 1, "    excluded: []\n");
  let wrong = lineage_node("new/W.scala", "G0w", "unported", 3, 1, "    excluded: []\n");
  for nodes in [format!("{wrong}{right}"), format!("{right}{wrong}")] {
    let (gate, whole) = gate_and_whole(&format!("nodes:\n{nodes}{RETIRED_YAML}"), "G0s", "new/S.scala");
    assert_eq!(gate, 0);
    assert_ne!(whole, 0);
  }

  // 43l: Repeated exclusion copies or ported=0 green successor fail
  let approval = "      approved_by: someone\n      approved_at: 2026-01-01\n";
  let repeated = format!(
    "    excluded:\n{}",
    (0..19).map(|_| format!("    - name: same\n      reason: r\n{approval}")).collect::<String>()
  );
  let distinct20 = format!(
    "    excluded:\n{}",
    (0..20).map(|i| format!("    - name: case {i}\n      reason: r\n{approval}")).collect::<String>()
  );
  for node in [
    lineage_node("new/S.scala", "G0s", "green", 20, 1, &repeated),
    lineage_node("new/S.scala", "G0s", "green", 20, 0, &distinct20),
  ] {
    let (gate, whole) = gate_and_whole(&format!("nodes:\n{node}{RETIRED_YAML}"), "G0s", "new/S.scala");
    assert_ne!(gate, 0);
    assert_ne!(whole, 0);
  }

  // 43m: Unquoted invalid retired date does not crash gate
  let tmp = TempDir::new().unwrap();
  let ledger = concat!(
    "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  cases:\n    total: 0\n    ported: 0\n    passing: 0\n  goal: G0t\n",
    "retired:\n- id: old/A.scala\n  kind: test\n  pekko:\n    module: stub\n  goal: G0r\n",
    "  retired:\n    at: 2026-02-30\n    reason: moved\n    successor: a/A.scala\n",
  );
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0t-stub.md"]),
    ledger,
    &one_goal_doc("G0t", &["a/A.scala"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  assert_eq!(exit_code(&res), 1, "{res}");
  assert!(output_str(&res).contains("a/A.scala"), "{res}");

  // 43p: Carried case cannot also be counted as an exclusion
  let overlap_excl = format!(
    "    excluded:\n{}    - name: case\n      reason: r\n{approval}",
    (0..18).map(|i| format!("    - name: other {i}\n      reason: r\n{approval}")).collect::<String>()
  );
  let overlap_ledger =
    format!("nodes:\n{}{RETIRED_YAML}", lineage_node("new/S.scala", "G0s", "green", 20, 1, &overlap_excl));
  let (gate, whole) = gate_and_whole(&overlap_ledger, "G0s", "new/S.scala");
  assert_ne!(gate, 0);
  assert_ne!(whole, 0);

  let tmp = TempDir::new().unwrap();
  write_file(&tmp.path().join("ledger/nodes.yaml"), &overlap_ledger);
  copy_baseline(tmp.path());
  let whole_out = run_gate_args(tmp.path(), &["--rollup", "--ledger", "ledger/nodes.yaml"]);
  assert!(String::from_utf8_lossy(&whole_out.stdout).contains("除外=18（記録 19）"));

  let distinct19 = format!(
    "    excluded:\n{}",
    (0..19).map(|i| format!("    - name: other {i}\n      reason: r\n{approval}")).collect::<String>()
  );
  let clean_ledger =
    format!("nodes:\n{}{RETIRED_YAML}", lineage_node("new/S.scala", "G0s", "green", 20, 1, &distinct19));
  let (gate, whole) = gate_and_whole(&clean_ledger, "G0s", "new/S.scala");
  assert_eq!(gate, 0);
  assert_eq!(whole, 0);
}

#[test]
fn active_plus_retired_members_do_not_port_successor_and_all_retired_goal() {
  // 43q: Goal with active and retired members completes when active member is green
  let tmp = TempDir::new().unwrap();
  let ledger = format!(
    "nodes:\n- id: new/S.scala\n  kind: test\n  pekko:\n    module: stub\n  status: unported\n  cases:\n    total: 2\n    \
     ported: 1\n    passing: 1\n{CARRIED_YAML}  goal: null\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  \
     status: green\n  cases:\n    total: 0\n    ported: 0\n    passing: 0\n  goal: G0r\n{RETIRED_YAML}"
  );
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0r-stub.md"]),
    &ledger,
    &one_goal_doc("G0r", &["a/A.scala", "old/A.scala"], "five"),
  );
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 43r: do_not_port successor with carried cases does not complete its goal
  let dnp = format!(
    "- id: new/S.scala\n  kind: test\n  pekko:\n    module: stub\n  status: do_not_port\n  cases:\n    total: 20\n    \
     ported: 1\n    passing: 1\n    excluded: []\n{CARRIED_YAML}  goal: G0s\n"
  );
  let (gate, whole) = gate_and_whole(&format!("nodes:\n{dnp}{RETIRED_YAML}"), "G0s", "new/S.scala");
  assert_ne!(gate, 0);
  assert_ne!(whole, 0);

  // 44: Goal whose nodes are all retired is not complete (exits 1 with 退役した)
  let tmp = TempDir::new().unwrap();
  let all_retired = format!(
    "nodes:\n- id: new/S.scala\n  kind: test\n  pekko:\n    module: stub\n  status: unported\n  cases:\n    total: 2\n    \
     ported: 1\n    passing: 1\n{CARRIED_YAML}  goal: null\n{RETIRED_YAML}"
  );
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0r-stub.md"]),
    &all_retired,
    &one_goal_doc("G0r", &["old/A.scala"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  assert_eq!(exit_code(&res), 1, "{res}");
  assert!(output_str(&res).contains("退役した"), "{res}");
}
