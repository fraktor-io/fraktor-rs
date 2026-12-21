// SPDX-License-Identifier: Apache-2.0
//! Goal discovery, order.md / meta.json fallback, and YAML failure tests ported from
//! `goal_complete_gate_discovery_test.py`.

use std::fs;

use tempfile::TempDir;

use super::support::{
  copy_baseline, detail_str, exit_code, goal_doc, ledger_yaml, make_run, make_run_without_order, one_goal_doc,
  order_with, run_gate, write_file, SLUG, UUID,
};

#[test]
fn discovery_error_paths_fail_closed_with_json_exit_code() {
  let ids = ["a/A.scala"];

  // 4. Goal without members
  let tmp = TempDir::new().unwrap();
  let ledger = ledger_yaml(&[(ids[0], "green", Some("G0y"))]);
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger, &one_goal_doc("G0z", &ids, "five"));
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 5. Order without goal path
  let tmp = TempDir::new().unwrap();
  let ledger = ledger_yaml(&[(ids[0], "green", Some("G0z"))]);
  let resp =
    make_run(tmp.path(), "# タスク\n\nゴール文書の指定が無い。\n", &ledger, &one_goal_doc("G0z", &ids, "five"));
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 6. Multiple goal paths
  let tmp = TempDir::new().unwrap();
  let docs = vec![
    ("g0z-stub.md".to_owned(), goal_doc("G0z", &ids, "five")),
    ("g0w-stub.md".to_owned(), goal_doc("G0w", &ids, "five")),
  ];
  let resp = make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md", "docs/goals/g0w-stub.md"]), &ledger, &docs);
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 7. Missing goal document
  let tmp = TempDir::new().unwrap();
  let resp = make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger, &[]);
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 8. Unreadable goal id
  let tmp = TempDir::new().unwrap();
  let body = goal_doc("G0z", &ids, "five");
  let bad_doc = format!("先頭行にゴール見出しが無い文書。\n\n{}", body.split_once('\n').unwrap().1);
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger, &[("g0z-stub.md".to_owned(), bad_doc)]);
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 9. Missing env var & 10. Missing response file
  let tmp = TempDir::new().unwrap();
  make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger, &one_goal_doc("G0z", &ids, "five"));
  assert_ne!(exit_code(&run_gate(tmp.path(), None)), 0);
  let absent =
    tmp.path().join(".fraktor-state/runs").join(SLUG).join("context/system-commands").join(UUID).join("absent.txt");
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&absent))), 0);

  // 11. Two levels up does not reach order.md
  let tmp = TempDir::new().unwrap();
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger, &one_goal_doc("G0z", &ids, "five"));
  let run = tmp.path().join(".fraktor-state/runs").join(SLUG);
  fs::remove_file(run.join("context/task/order.md")).unwrap();
  write_file(&run.join("context/system-commands/task/order.md"), &order_with(&["docs/goals/g0z-stub.md"]));
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);
}

#[test]
fn table_mismatch_column_variants_meta_json_and_invalid_yaml() {
  // 12. Table ids must match ledger goal
  let tmp = TempDir::new().unwrap();
  let doc_ids = ["a/A.scala", "a/B.scala"];
  let ledger = ledger_yaml(&[(doc_ids[0], "green", Some("G0z")), (doc_ids[1], "green", Some("G0y"))]);
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger, &one_goal_doc("G0z", &doc_ids, "five"));
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 13. Table without id column fails
  let tmp = TempDir::new().unwrap();
  let ledger = ledger_yaml(&[("a/A.scala", "green", Some("G0z"))]);
  let no_id_doc =
    "# ゴール G0z：テスト用のゴール\n\n## 対象ノード（1件）\n\n| 名前 | ケース数 |\n|---|---|\n| `a/A.scala` | 1 |\n";
  let resp = make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger, &[(
    "g0z-stub.md".to_owned(),
    no_id_doc.to_owned(),
  )]);
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 14. Two- and five-column tables both pass
  for cols in ["two", "five"] {
    let tmp = TempDir::new().unwrap();
    let ledger = ledger_yaml(&[(doc_ids[0], "green", Some("G0z")), (doc_ids[1], "do_not_port", Some("G0z"))]);
    let resp =
      make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger, &one_goal_doc("G0z", &doc_ids, cols));
    assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0, "columns={cols}");
  }

  // 17. Without order.md uses meta.json task
  let tmp = TempDir::new().unwrap();
  let ledger = ledger_yaml(&[(doc_ids[0], "green", Some("G0z")), (doc_ids[1], "green", Some("G0z"))]);
  let resp = make_run_without_order(
    tmp.path(),
    &order_with(&["docs/goals/g0z-stub.md"]),
    &ledger,
    &one_goal_doc("G0z", &doc_ids, "five"),
  );
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 18. Neither order.md nor meta.json fails
  let tmp = TempDir::new().unwrap();
  let run = tmp.path().join(".fraktor-state/runs").join(SLUG);
  let resp = run.join("context/system-commands").join(UUID).join("response.txt");
  write_file(&resp, "dummy\n");
  write_file(&tmp.path().join("ledger/nodes.yaml"), &ledger);
  copy_baseline(tmp.path());
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 19. Invalid ledger YAML yields JSON failure with non-empty detail
  let tmp = TempDir::new().unwrap();
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0z-stub.md"]),
    "nodes: [\n",
    &one_goal_doc("G0z", &["a/A.scala"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  assert_ne!(exit_code(&res), 0);
  assert!(!detail_str(&res).is_empty(), "{res}");
}
