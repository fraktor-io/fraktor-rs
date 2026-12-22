// SPDX-License-Identifier: Apache-2.0
//! Markdown table, English/JA headings, code fences, and `--check-docs` tests ported from
//! `goal_complete_gate_markdown_test.py`.

use std::fs;

use tempfile::TempDir;

use super::support::{
  detail_str, exit_code, goal_doc, ledger_yaml, make_run, one_goal_doc, order_with, repo_root, run_gate, run_gate_args,
  write_file,
};

fn english_goal_doc(goal_id: &str, ids: &[&str], colon: &str, section: &str) -> String {
  let header = "| Order | id | kind | Cases (approx) | needs.testkit |\n|---|---|---|---|---|\n";
  let rows: String = ids.iter().map(|i| format!("| 1 | `{i}` | test | 1 | none |\n")).collect();
  format!("# Goal {goal_id}{colon} Test goal\n\nBody.\n\n{section} ({})\n\n{header}{rows}\n", ids.len())
}

#[test]
fn table_boundaries_separators_and_goal_path_rules() {
  let ids = ["a/A.scala", "a/B.scala"];
  let ledger_two = ledger_yaml(&[(ids[0], "green", Some("G0z")), (ids[1], "green", Some("G0z"))]);
  let ledger_one = ledger_yaml(&[(ids[0], "green", Some("G0z"))]);

  // 20. Table after target section is ignored
  let tmp = TempDir::new().unwrap();
  let mut doc = goal_doc("G0z", &ids, "five");
  doc.push_str("\n## 検証結果\n\n| Check | Result |\n|---|---|\n| x | ok |\n");
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger_two, &[("g0z-stub.md".to_owned(), doc)]);
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 21. Second table inside target section is ignored
  let tmp = TempDir::new().unwrap();
  let mut doc = goal_doc("G0z", &ids, "five");
  doc
    .push_str("\n| 名前 | 備考 |\n|---|---|\n| 補足A | x |\n\n### 補足\n\n| 名前 | 備考 |\n|---|---|\n| 補足B | y |\n");
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger_two, &[("g0z-stub.md".to_owned(), doc)]);
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 22 & 23. Trailing subpath or extension rejected
  for text in ["参照: docs/goals/g0z-stub.md/notes.md を確認する。\n", "参照: docs/goals/g0z-stub.md.bak\n"] {
    let tmp = TempDir::new().unwrap();
    let resp = make_run(tmp.path(), text, &ledger_one, &one_goal_doc("G0z", &[ids[0]], "five"));
    let res = run_gate(tmp.path(), Some(&resp));
    assert_ne!(exit_code(&res), 0);
    assert!(detail_str(&res).contains("0 件"), "{res}");
  }

  // 24. Goal path followed by sentence punctuation is adopted
  let tmp = TempDir::new().unwrap();
  let resp =
    make_run(tmp.path(), "定義の正は docs/goals/g0z-stub.md。\n", &ledger_two, &one_goal_doc("G0z", &ids, "five"));
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 26. Single-dash data row is not treated as separator
  let tmp = TempDir::new().unwrap();
  let doc = "# ゴール G0z：テスト用のゴール\n\n## 対象ノード（1件）\n\n| id | ケース数 |\n|---|---|\n| `a/A.scala` | 1 |\n| - | - |\n";
  let resp = make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger_one, &[(
    "g0z-stub.md".to_owned(),
    doc.to_owned(),
  )]);
  let res = run_gate(tmp.path(), Some(&resp));
  assert_ne!(exit_code(&res), 0);
  assert!(!detail_str(&res).contains("対象ノードの表に行が無い"), "{res}");
  assert!(detail_str(&res).contains("\"-\""), "{res}");

  // 27. Row missing id column fails with shape reason
  let tmp = TempDir::new().unwrap();
  let doc = "# ゴール G0z：テスト用のゴール\n\n## 対象ノード（1件）\n\n| 処理順 | id | ケース数 |\n|---|---|---|\n| 1 | `a/A.scala` | 1 |\n| 2 |\n";
  let resp = make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger_one, &[(
    "g0z-stub.md".to_owned(),
    doc.to_owned(),
  )]);
  let res = run_gate(tmp.path(), Some(&resp));
  assert_ne!(exit_code(&res), 0);
  assert!(detail_str(&res).contains("id 列が欠けた行"), "{res}");
}

#[test]
fn english_headings_ja_companion_rejection_and_code_fences() {
  let ids = ["a/A.scala", "a/B.scala"];
  let ledger_two = ledger_yaml(&[(ids[0], "green", Some("G0z")), (ids[1], "green", Some("G0z"))]);
  let ledger_one = ledger_yaml(&[(ids[0], "green", Some("G0z"))]);

  // 49a & 49b. English ASCII and fullwidth colon
  for colon in [":", "："] {
    let tmp = TempDir::new().unwrap();
    let doc = english_goal_doc("G0z", &ids, colon, "## Target Nodes");
    let resp =
      make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger_two, &[("g0z-stub.md".to_owned(), doc)]);
    assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);
  }

  // 49c. Fenced heading skipped before real heading
  let tmp = TempDir::new().unwrap();
  let fenced = "# Goal G0z: Test goal\n\n```markdown\n## Target Nodes\n\n| id |\n|---|\n| `bogus/X.scala` |\n```\n\n## Target Nodes (1)\n\n| id |\n|---|\n| `a/A.scala` |\n";
  let resp = make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger_one, &[(
    "g0z-stub.md".to_owned(),
    fenced.to_owned(),
  )]);
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 50. *.ja.md companion goal path rejected
  let tmp = TempDir::new().unwrap();
  let docs = vec![
    ("g0z-stub.md".to_owned(), english_goal_doc("G0z", &[ids[0]], ":", "## Target Nodes")),
    ("g0z-stub.ja.md".to_owned(), goal_doc("G0z", &[ids[0]], "five")),
  ];
  let resp = make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.ja.md"]), &ledger_one, &docs);
  let res = run_gate(tmp.path(), Some(&resp));
  assert_ne!(exit_code(&res), 0);
  assert!(detail_str(&res).contains("0 件"), "{res}");

  // 51a..51g. Invalid or fenced-only headings fail
  let bad_docs = [
    english_goal_doc("G0z", &[ids[0]], "", "## Target Nodes"),
    english_goal_doc("G0z", &[ids[0]], ":", "## Target Node"),
    "# Goal G0z: Test goal\n\n| id |\n|---|\n| `a/A.scala` |\n".to_owned(),
    english_goal_doc("G0z", &[ids[0]], ":", "## Target NodesOops"),
    "# Goal G0z: Test goal\n\n```markdown\n## Target Nodes\n\n| id |\n|---|\n| `a/A.scala` |\n```\n".to_owned(),
    "# Goal G0z: Test goal\n\n~~~\n## Target Nodes\n\n| id |\n|---|\n| `a/A.scala` |\n~~~\n".to_owned(),
    "# ゴール G0z：テスト\n\n```markdown\n## 対象ノード\n\n| id |\n|---|\n| `a/A.scala` |\n```\n".to_owned(),
  ];
  for bad in bad_docs {
    let tmp = TempDir::new().unwrap();
    let resp =
      make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger_one, &[("g0z-stub.md".to_owned(), bad)]);
    assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);
  }

  // 52. Four-space-indented backticks do not open a fence
  let tmp = TempDir::new().unwrap();
  let indented = "# Goal G0z: Test goal\n\n    ```\n\n## Target Nodes (1)\n\n| id |\n|---|\n| `a/A.scala` |\n";
  let resp = make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger_one, &[(
    "g0z-stub.md".to_owned(),
    indented.to_owned(),
  )]);
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // 53a & 53b. Split fence closer keeps fence open
  for fence in ["~~~", "```"] {
    let tmp = TempDir::new().unwrap();
    let doc = format!(
      "# Goal G0z: Test goal\n\n{fence}\n{fence} {fence}\n## Target Nodes (1)\n\n| id |\n|---|\n| `a/A.scala` |\n"
    );
    let resp =
      make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger_one, &[("g0z-stub.md".to_owned(), doc)]);
    assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);
  }
}

#[test]
fn check_docs_passes_real_repo_and_fails_closed_on_broken_docs_and_refs() {
  // Real repo passes
  let real = run_gate_args(&repo_root(), &["--check-docs"]);
  assert!(
    real.status.success(),
    "stdout={}\nstderr={}",
    String::from_utf8_lossy(&real.stdout),
    String::from_utf8_lossy(&real.stderr)
  );
  assert!(String::from_utf8_lossy(&real.stdout).contains("0 error(s)"));

  // Negative control 1: table id mismatch fails closed
  let tmp = TempDir::new().unwrap();
  write_file(
    &tmp.path().join("docs/goals/g0z.md"),
    "# Goal G0z: sample\n\n## Target Nodes\n\n| id |\n| --- |\n| `a/Wrong.scala` |\n",
  );
  write_file(&tmp.path().join("ledger/nodes.yaml"), &ledger_yaml(&[("a/Expected.scala", "green", Some("G0z"))]));
  let bad_table = run_gate_args(tmp.path(), &["--check-docs"]);
  assert!(!bad_table.status.success());
  assert!(String::from_utf8_lossy(&bad_table.stderr).contains("G0z"));

  // Negative control 2: missing goal header fails closed
  write_file(
    &tmp.path().join("docs/goals/g0z.md"),
    "# Not a goal header\n\n## Target Nodes\n\n| id |\n| --- |\n| `a/Expected.scala` |\n",
  );
  let bad_header = run_gate_args(tmp.path(), &["--check-docs"]);
  assert!(!bad_header.status.success());

  // #469: tests_not_counted doc refs for nodes and retired
  let tmp = TempDir::new().unwrap();
  write_file(
    &tmp.path().join("docs/goals/g0z.md"),
    "# Goal G0z: sample\n\n## Target Nodes\n\n| id |\n| --- |\n| `a/A.scala` |\n| `a/Old.scala` |\n",
  );
  let active_doc = tmp.path().join("docs/design/active-decision.md");
  let retired_doc = tmp.path().join("docs/design/retired-decision.md");
  write_file(&active_doc, "# active\n");
  write_file(&retired_doc, "# retired\n");
  let ledger_path = tmp.path().join("ledger/nodes.yaml");
  let ledger_text = concat!(
    "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  goal: G0z\n",
    "  rust:\n    tests_not_counted:\n    - test: helper_test\n      kind: auxiliary\n",
    "      reason: 'documented in docs/design/active-decision.md'\n",
    "retired:\n- id: a/Old.scala\n  goal: G0z\n",
    "  rust:\n    tests_not_counted:\n    - test: old_helper\n      kind: auxiliary\n",
    "      reason: 'documented in docs/design/retired-decision.md'\n",
  );
  write_file(&ledger_path, ledger_text);

  let ok = run_gate_args(tmp.path(), &["--check-docs"]);
  assert!(ok.status.success(), "{}", String::from_utf8_lossy(&ok.stderr));

  // Deleting active doc fails closed
  fs::remove_file(&active_doc).unwrap();
  let miss_active = run_gate_args(tmp.path(), &["--check-docs"]);
  assert!(!miss_active.status.success());
  let stderr = String::from_utf8_lossy(&miss_active.stderr);
  assert!(stderr.contains("docs/design/active-decision.md") && stderr.contains("rust.tests_not_counted[0].reason"));

  // Deleting retired doc fails closed
  write_file(&active_doc, "# active\n");
  fs::remove_file(&retired_doc).unwrap();
  let miss_retired = run_gate_args(tmp.path(), &["--check-docs"]);
  assert!(!miss_retired.status.success());
  assert!(String::from_utf8_lossy(&miss_retired.stderr).contains("docs/design/retired-decision.md"));

  // Directory reference under docs/ fails closed
  write_file(&retired_doc, "# retired\n");
  write_file(&ledger_path, &ledger_text.replace("docs/design/active-decision.md", "docs/design"));
  let dir_ref = run_gate_args(tmp.path(), &["--check-docs"]);
  assert!(!dir_ref.status.success());
  assert!(String::from_utf8_lossy(&dir_ref.stderr).contains("docs/design"));
}
