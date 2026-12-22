// SPDX-License-Identifier: Apache-2.0
//! Core status, `not_built`, and mixed-green completion tests ported from
//! `goal_complete_gate_test.py`.

use tempfile::TempDir;

use super::support::{exit_code, ledger_yaml, make_run, one_goal_doc, order_with, output_str, run_gate, write_file};

const NOT_BUILT_CASE: &str = concat!(
  "    total: 1\n",
  "    ported: 0\n",
  "    passing: 0\n",
  "    excluded: []\n",
  "    not_built:\n",
  "    - name: someCase\n",
  "      reason: the original checks a Java helper\n",
  "      alternative: a Rust match\n",
);

const APPROVAL: &str = "      approved_by: someone\n      approved_at: 2026-01-01\n";

const MIXED_GREEN_CASES: &str = concat!(
  "    total: 3\n",
  "    ported: 2\n",
  "    passing: 2\n",
  "    excluded: []\n",
  "    not_built:\n",
  "    - name: someCase\n",
  "      reason: the original checks a JVM-only helper\n",
  "      alternative: a compile_fail doctest\n",
);

const GOOD_TRIAGE: &str = "  triage:\n    kind: not_built\n    reason: served by the language\n";

fn not_built_node(node_id: &str, goal: &str, approval: &str, cases: &str) -> String {
  format!(
    "- id: {node_id}\n  kind: test\n  pekko:\n    module: stub\n  status: not_built\n  triage:\n    kind: \
     not_built\n    reason: served by the language\n  cases:\n{cases}{approval}  goal: {goal}\n"
  )
}

fn mixed_green_node(node_id: &str, goal: &str, approval: &str, cases: &str) -> String {
  format!(
    "- id: {node_id}\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  cases:\n{cases}{approval}  goal: \
     {goal}\n"
  )
}

fn raw_not_built_node(node_id: &str, goal: &str, triage: &str, cases: &str) -> String {
  format!(
    "- id: {node_id}\n  kind: test\n  pekko:\n    module: stub\n  status: not_built\n{triage}{cases}  goal: {goal}\n"
  )
}

fn assert_not_built_incomplete(label: &str, approval: &str, cases: &str, names_node: bool) {
  let tmp = TempDir::new().unwrap();
  let ids = ["a/A.java"];
  let ledger = format!("nodes:\n{}", not_built_node(ids[0], "G0u", approval, cases));
  let response =
    make_run(tmp.path(), &order_with(&["docs/goals/g0u-stub.md"]), &ledger, &one_goal_doc("G0u", &ids, "five"));
  let result = run_gate(tmp.path(), Some(&response));
  assert_ne!(exit_code(&result), 0, "{label}: {result}");
  if names_node {
    assert!(output_str(&result).contains("a/A.java"), "{label}: {result}");
  }
}

#[test]
fn core_statuses_pending_green_do_not_port_and_not_built() {
  // Pending node is incomplete
  let tmp = TempDir::new().unwrap();
  let ids = ["a/A.scala", "a/B.scala"];
  let ledger = ledger_yaml(&[(ids[0], "green", Some("G0z")), (ids[1], "unported", Some("G0z"))]);
  let response =
    make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger, &one_goal_doc("G0z", &ids, "five"));
  let result = run_gate(tmp.path(), Some(&response));
  assert_ne!(exit_code(&result), 0, "{result}");
  assert!(output_str(&result).contains("a/B.scala"), "{result}");

  // All green is complete
  let tmp = TempDir::new().unwrap();
  let ledger = ledger_yaml(&[(ids[0], "green", Some("G0z")), (ids[1], "green", Some("G0z"))]);
  let response =
    make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger, &one_goal_doc("G0z", &ids, "five"));
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&response))), 0);

  // Green + do_not_port is complete
  let tmp = TempDir::new().unwrap();
  let ledger = ledger_yaml(&[(ids[0], "green", Some("G0z")), (ids[1], "do_not_port", Some("G0z"))]);
  let response =
    make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger, &one_goal_doc("G0z", &ids, "five"));
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&response))), 0);

  // Green + approved not_built is complete
  let tmp = TempDir::new().unwrap();
  let ids = ["a/A.java", "a/B.java"];
  let ledger = format!(
    "{}{}",
    ledger_yaml(&[(ids[0], "green", Some("G0w"))]),
    not_built_node(ids[1], "G0w", APPROVAL, NOT_BUILT_CASE)
  );
  let response =
    make_run(tmp.path(), &order_with(&["docs/goals/g0w-stub.md"]), &ledger, &one_goal_doc("G0w", &ids, "five"));
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&response))), 0);
}

#[test]
fn mixed_green_validation_cases() {
  // Approved not_built passes
  let tmp = TempDir::new().unwrap();
  let ids = ["a/A.java"];
  let ledger = format!("nodes:\n{}", mixed_green_node(ids[0], "G0x", APPROVAL, MIXED_GREEN_CASES));
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0x-stub.md"]), &ledger, &one_goal_doc("G0x", &ids, "five"));
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // Unapproved not_built fails
  let tmp = TempDir::new().unwrap();
  let ledger = format!("nodes:\n{}", mixed_green_node(ids[0], "G0y", "", MIXED_GREEN_CASES));
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0y-stub.md"]), &ledger, &one_goal_doc("G0y", &ids, "five"));
  let res = run_gate(tmp.path(), Some(&resp));
  assert_ne!(exit_code(&res), 0, "{res}");
  assert!(output_str(&res).contains("a/A.java"), "{res}");

  // Count mismatch fails
  let tmp = TempDir::new().unwrap();
  let bad_total = MIXED_GREEN_CASES.replace("    total: 3\n", "    total: 4\n");
  let ledger = format!("nodes:\n{}", mixed_green_node(ids[0], "G0z", APPROVAL, &bad_total));
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0z-stub.md"]), &ledger, &one_goal_doc("G0z", &ids, "five"));
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // Unapproved excluded fails
  let unapproved_excluded = concat!(
    "    total: 4\n    ported: 2\n    passing: 2\n    excluded:\n",
    "    - name: excludedCase\n      reason: the original checks a JVM-only helper\n",
    "    not_built:\n    - name: someCase\n      reason: the original checks a JVM-only helper\n",
    "      alternative: a compile_fail doctest\n      approved_by: someone\n      approved_at: 2026-01-01\n",
  );
  let tmp = TempDir::new().unwrap();
  let ledger = format!("nodes:\n{}", mixed_green_node(ids[0], "G0u", "", unapproved_excluded));
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0u-stub.md"]), &ledger, &one_goal_doc("G0u", &ids, "five"));
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // Cross-list duplicate fails
  let cross_dup = concat!(
    "    total: 4\n    ported: 2\n    passing: 2\n    excluded:\n",
    "    - name: sharedCase\n      reason: r\n      approved_by: someone\n      approved_at: 2026-01-01\n",
    "    not_built:\n    - name: sharedCase\n      reason: r\n      alternative: a\n",
    "      approved_by: someone\n      approved_at: 2026-01-01\n",
  );
  let tmp = TempDir::new().unwrap();
  let ledger = format!("nodes:\n{}", mixed_green_node(ids[0], "G0t", "", cross_dup));
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0t-stub.md"]), &ledger, &one_goal_doc("G0t", &ids, "five"));
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // Ported above passing fails
  let tmp = TempDir::new().unwrap();
  let bad_ported = MIXED_GREEN_CASES.replace("    ported: 2\n", "    ported: 3\n");
  let ledger = format!("nodes:\n{}", mixed_green_node(ids[0], "G0s", APPROVAL, &bad_ported));
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0s-stub.md"]), &ledger, &one_goal_doc("G0s", &ids, "five"));
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // Negative counts fail
  let neg = format!(
    "    total: 1\n    ported: -1\n    passing: -1\n    excluded: []\n    not_built:\n\
     \x20   - name: someCase\n      reason: r\n      alternative: a\n{APPROVAL}\
     \x20   - name: otherCase\n      reason: r\n      alternative: a\n"
  );
  let tmp = TempDir::new().unwrap();
  let ledger = format!("nodes:\n{}", mixed_green_node(ids[0], "G0v", APPROVAL, &neg));
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0v-stub.md"]), &ledger, &one_goal_doc("G0v", &ids, "five"));
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // Scalar not_built fails
  let scalar = "    total: 3\n    ported: 2\n    passing: 2\n    excluded: []\n    not_built: someCase\n";
  let tmp = TempDir::new().unwrap();
  let ledger = format!("nodes:\n{}", mixed_green_node(ids[0], "G0r", "", scalar));
  let resp =
    make_run(tmp.path(), &order_with(&["docs/goals/g0r-stub.md"]), &ledger, &one_goal_doc("G0r", &ids, "five"));
  assert_ne!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);
}

#[test]
fn not_built_approvals_duplicates_blanks_and_counts() {
  assert_not_built_incomplete("without approval", "", NOT_BUILT_CASE, true);
  assert_not_built_incomplete(
    "quoted nonexistent date",
    "      approved_by: someone\n      approved_at: '2026-02-30'\n",
    NOT_BUILT_CASE,
    true,
  );
  assert_not_built_incomplete(
    "unquoted nonexistent date",
    "      approved_by: someone\n      approved_at: 2026-02-30\n",
    NOT_BUILT_CASE,
    true,
  );
  assert_not_built_incomplete(
    "timestamp instead of date",
    "      approved_by: someone\n      approved_at: 2026-01-01T00:00:00Z\n",
    NOT_BUILT_CASE,
    true,
  );
  assert_not_built_incomplete(
    "list as approver",
    "      approved_by: [someone]\n      approved_at: 2026-01-01\n",
    NOT_BUILT_CASE,
    true,
  );
  assert_not_built_incomplete(
    "blank approver",
    "      approved_by: '  '\n      approved_at: 2026-01-01\n",
    NOT_BUILT_CASE,
    true,
  );

  // Duplicated case names
  let rec = "    - name: someCase\n      reason: r\n      alternative: a\n      approved_by: someone\n      approved_at: 2026-01-01\n";
  let dup_cases = format!("    total: 2\n    ported: 0\n    passing: 0\n    excluded: []\n    not_built:\n{rec}{rec}");
  assert_not_built_incomplete("duplicated case names", "", &dup_cases, true);

  // Blank case name
  let blank = NOT_BUILT_CASE.replace("name: someCase", "name: '  '");
  assert_not_built_incomplete("blank case name", APPROVAL, &blank, true);

  // Non-zero or missing passing
  for (label, replacement) in [
    ("passing 1", "    passing: 1\n"),
    ("passing null", "    passing: null\n"),
    ("passing false", "    passing: false\n"),
    ("passing missing", ""),
  ] {
    let cases = NOT_BUILT_CASE.replace("    passing: 0\n", replacement);
    assert_not_built_incomplete(label, APPROVAL, &cases, true);
  }

  // Non-integer total and padded duplicate name
  let bool_total = NOT_BUILT_CASE.replace("    total: 1\n", "    total: true\n");
  assert_not_built_incomplete("total: true", APPROVAL, &bool_total, true);
  let padded = format!(
    "    total: 2\n    ported: 0\n    passing: 0\n    excluded: []\n    not_built:\n{rec}\
     \x20   - name: 'someCase '\n      reason: r\n      alternative: a\n      approved_by: someone\n      approved_at: 2026-01-01\n"
  );
  assert_not_built_incomplete("padded duplicate name", "", &padded, true);
}

#[test]
fn broken_not_built_isolation_and_double_counting_prevention() {
  // Non-list not_built diagnosed without crashing, and unrelated goal succeeds
  let non_list = "    total: 1\n    ported: 0\n    passing: 0\n    excluded: []\n    not_built: 1\n";
  assert_not_built_incomplete("non-list not_built", "", non_list, true);
  let tmp = TempDir::new().unwrap();
  let ledger = format!(
    "{}{}",
    ledger_yaml(&[("a/A.java", "green", Some("G0t"))]),
    not_built_node("b/B.java", "G0s", "", non_list)
  );
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0t-stub.md"]),
    &ledger,
    &one_goal_doc("G0t", &["a/A.java"], "five"),
  );
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);

  // Another goal's not_built shortfall stays out of this goal's pending list
  let tmp = TempDir::new().unwrap();
  let ledger = format!(
    "{}{}",
    ledger_yaml(&[("a/A.java", "unported", Some("G0r"))]),
    not_built_node("b/B.java", "G0q", "", NOT_BUILT_CASE)
  );
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0r-stub.md"]),
    &ledger,
    &one_goal_doc("G0r", &["a/A.java"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  assert_ne!(exit_code(&res), 0);
  let pending = output_str(&res).split_once("未完了").unwrap().1;
  assert!(pending.contains("a/A.java (unported)"), "{pending}");
  assert!(!pending.contains("b/B.java"), "{pending}");

  let own = format!(
    "{}{}",
    ledger_yaml(&[("a/A.java", "unported", Some("G0r"))]),
    not_built_node("b/B.java", "G0r", "", NOT_BUILT_CASE)
  );
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0r-stub.md"]),
    &own,
    &one_goal_doc("G0r", &["a/A.java", "b/B.java"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  let pending = output_str(&res).split_once("未完了").unwrap().1;
  assert!(pending.contains("b/B.java (not_built、作らない区分の記録が不足"), "{pending}");

  // Non-mapping triage or cases diagnosed, other goals continue
  let good_cases = format!("  cases:\n{NOT_BUILT_CASE}{APPROVAL}");
  for (triage, cases) in [("  triage: not_built\n", good_cases.as_str()), (GOOD_TRIAGE, "  cases: 1\n")] {
    let tmp = TempDir::new().unwrap();
    let broken = raw_not_built_node("b/B.java", "G0p", triage, cases);
    let resp = make_run(
      tmp.path(),
      &order_with(&["docs/goals/g0p-stub.md"]),
      &format!("nodes:\n{broken}"),
      &one_goal_doc("G0p", &["b/B.java"], "five"),
    );
    let res = run_gate(tmp.path(), Some(&resp));
    assert_eq!(exit_code(&res), 1, "{res}");
    assert!(output_str(&res).contains("b/B.java (not_built、作らない区分の記録が不足"), "{res}");

    let ledger = format!("{}{}", ledger_yaml(&[("a/A.java", "green", Some("G0o"))]), broken);
    let resp = make_run(
      tmp.path(),
      &order_with(&["docs/goals/g0o-stub.md"]),
      &ledger,
      &one_goal_doc("G0o", &["a/A.java"], "five"),
    );
    assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);
  }

  // not_built node with an approved exclusion is incomplete and not double counted
  let excluded = "    excluded:\n    - name: someCase\n      reason: also excluded\n      approved_by: someone\n      approved_at: 2026-01-01\n";
  let cases = NOT_BUILT_CASE.replace("    excluded: []\n", excluded);
  assert_not_built_incomplete("not_built with exclusion", APPROVAL, &cases, true);
  let tmp = TempDir::new().unwrap();
  let ledger = format!("nodes:\n{}", not_built_node("a/A.java", "G0l", APPROVAL, &cases));
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0l-stub.md"]),
    &ledger,
    &one_goal_doc("G0l", &["a/A.java"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  assert!(output_str(&res).contains("除外=0（記録 1） 作らない=0（記録 1）"), "{res}");
}

#[test]
fn ignored_counted_test_and_unfulfilled_conditional_exclusion_block_completion() {
  // Negative control: green node with #[ignore] counted test fails
  let tmp = TempDir::new().unwrap();
  write_file(&tmp.path().join("crates/demo/tests/demo_spec.rs"), "#[test]\n#[ignore = \"todo\"]\nfn one_case() {}\n");
  let ledger = concat!(
    "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  goal: G0i\n",
    "  rust:\n    test_file: crates/demo/tests/demo_spec.rs\n",
    "  cases:\n    total: 1\n    ported: 1\n    passing: 1\n",
  );
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0i-stub.md"]),
    ledger,
    &one_goal_doc("G0i", &["a/A.scala"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  assert_eq!(exit_code(&res), 1, "{res}");
  assert!(output_str(&res).contains("#[ignore]"), "{res}");

  // Negative control: green node with ignored Unicode-named counted test fails
  let tmp = TempDir::new().unwrap();
  write_file(&tmp.path().join("crates/demo/tests/demo_spec.rs"), "#[test] #[ignore = \"pending\"] fn café() {}\n");
  let ledger = concat!(
    "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  goal: G0u\n",
    "  rust:\n    test_file: crates/demo/tests/demo_spec.rs\n",
    "  cases:\n    total: 1\n    ported: 1\n    passing: 1\n",
  );
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0u-stub.md"]),
    ledger,
    &one_goal_doc("G0u", &["a/A.scala"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  assert_eq!(exit_code(&res), 1, "{res}");
  assert!(output_str(&res).contains("crates/demo/tests/demo_spec.rs::café"), "{res}");

  // Negative control: unfulfilled conditional_exclusion blocks green completion
  let tmp = TempDir::new().unwrap();
  write_file(&tmp.path().join("docs/design/inquiry.md"), "# inquiry\n");
  let ledger = concat!(
    "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  goal: G0c\n",
    "  cases:\n    total: 0\n    ported: 0\n    passing: 0\n",
    "  conditional_exclusion:\n    bundle: b1\n    decision: d1\n    reason: r1\n",
    "    approved_by: owner\n    approved_at: 2026-01-01\n    inquiry_doc: docs/design/inquiry.md\n",
    "    alternatives:\n    - kind: rust_test\n      target: foo\n      description: desc\n      fulfilled: false\n",
  );
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0c-stub.md"]),
    ledger,
    &one_goal_doc("G0c", &["a/A.scala"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  assert_eq!(exit_code(&res), 1, "{res}");
  assert!(output_str(&res).contains("unfulfilled"), "{res}");
}

#[test]
fn yaml_1_1_boolean_words_fail_approval_checks_while_quoted_pass() {
  for word in ["yes", "no", "on", "off", "True", "False", "y", "n"] {
    let approval = format!("      approved_by: {word}\n      approved_at: 2026-01-01\n");
    assert_not_built_incomplete(&format!("unquoted approved_by: {word}"), &approval, NOT_BUILT_CASE, true);
  }

  let tmp = TempDir::new().unwrap();
  let quoted_approval = "      approved_by: \"yes\"\n      approved_at: 2026-01-01\n";
  let ledger = format!("nodes:\n{}", not_built_node("a/A.java", "G0b", quoted_approval, NOT_BUILT_CASE));
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0b-stub.md"]),
    &ledger,
    &one_goal_doc("G0b", &["a/A.java"], "five"),
  );
  assert_eq!(exit_code(&run_gate(tmp.path(), Some(&resp))), 0);
}

#[test]
fn malformed_ledger_entries_cannot_complete_green_goal() {
  let green_member = concat!(
    "- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  goal: G0m\n",
    "  cases:\n    total: 0\n    ported: 0\n    passing: 0\n",
  );
  let cases = [
    ("non-mapping node", format!("nodes:\n{green_member}- junk\n")),
    ("missing node id", format!("nodes:\n{green_member}- kind: test\n  pekko:\n    module: stub\n  status: green\n")),
    (
      "missing pekko.module",
      format!("nodes:\n{green_member}- id: b/B.scala\n  kind: test\n  pekko: {{}}\n  status: unported\n"),
    ),
    ("non-mapping retired", format!("nodes:\n{green_member}retired:\n- junk\n")),
    ("missing retired id", format!("nodes:\n{green_member}retired:\n- goal: G0r\n")),
  ];
  for (label, ledger) in cases {
    let tmp = TempDir::new().unwrap();
    let resp = make_run(
      tmp.path(),
      &order_with(&["docs/goals/g0m-stub.md"]),
      &ledger,
      &one_goal_doc("G0m", &["a/A.scala"], "five"),
    );
    let res = run_gate(tmp.path(), Some(&resp));
    assert_ne!(exit_code(&res), 0, "{label}: {res}");
  }
}

#[test]
fn invalid_tests_not_counted_does_not_hide_ignored_test() {
  let test_src = "#[test]\nfn counted_ok() {}\n\n#[test]\n#[ignore = \"todo\"]\nfn ignored_case() {}\n";

  // 1. Invalid auxiliary (no issue or docs/ ref) must NOT exempt ignored_case
  let invalid_cases = [
    (
      "auxiliary without ref",
      "    - test: ignored_case\n      kind: auxiliary\n      reason: helper without issue or doc ref\n",
      "must reference an issue or a decision record",
    ),
    (
      "deferred without open issue",
      "    - test: ignored_case\n      kind: deferred\n      reason: 'tracked by #999999'\n",
      "kind deferred",
    ),
    (
      "split without representative",
      "    - test: ignored_case\n      kind: split\n      reason: 'split from original case (#123)'\n",
      "kind split",
    ),
    ("unknown kind", "    - test: ignored_case\n      kind: bogus\n      reason: 'tracked by #123'\n", "is not one of"),
  ];
  for (label, entry, expected_err) in invalid_cases {
    let tmp = TempDir::new().unwrap();
    write_file(&tmp.path().join("crates/demo/tests/demo_spec.rs"), test_src);
    let ledger = format!(
      "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  goal: G0n\n  \
       rust:\n    test_file: crates/demo/tests/demo_spec.rs\n    tests_not_counted:\n{entry}  \
       cases:\n    total: 1\n    ported: 1\n    passing: 1\n"
    );
    let resp = make_run(
      tmp.path(),
      &order_with(&["docs/goals/g0n-stub.md"]),
      &ledger,
      &one_goal_doc("G0n", &["a/A.scala"], "five"),
    );
    let res = run_gate(tmp.path(), Some(&resp));
    assert_eq!(exit_code(&res), 1, "{label}: {res}");
    let out = output_str(&res);
    assert!(out.contains("#[ignore] の残る数える試験: crates/demo/tests/demo_spec.rs::ignored_case"), "{label}: {out}");
    assert!(out.contains(expected_err), "{label}: {out}");
  }

  // 2. Positive control: valid auxiliary exemption with quoted issue ref succeeds
  let tmp = TempDir::new().unwrap();
  write_file(&tmp.path().join("crates/demo/tests/demo_spec.rs"), test_src);
  let ledger = concat!(
    "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  goal: G0n\n",
    "  rust:\n    test_file: crates/demo/tests/demo_spec.rs\n",
    "    tests_not_counted:\n    - test: ignored_case\n      kind: auxiliary\n      reason: 'helper documented in #123'\n",
    "  cases:\n    total: 1\n    ported: 1\n    passing: 1\n",
  );
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0n-stub.md"]),
    ledger,
    &one_goal_doc("G0n", &["a/A.scala"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  assert_eq!(exit_code(&res), 0, "valid auxiliary exemption must pass: {res}");

  // 3. Invalid tests_not_counted on a non-ignored test still surfaces its validation error
  let tmp = TempDir::new().unwrap();
  write_file(&tmp.path().join("crates/demo/tests/demo_spec.rs"), "#[test]\nfn counted_ok() {}\n");
  let ledger = concat!(
    "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  goal: G0n\n",
    "  rust:\n    test_file: crates/demo/tests/demo_spec.rs\n",
    "    tests_not_counted:\n    - test: counted_ok\n      kind: auxiliary\n      reason: missing ref\n",
    "  cases:\n    total: 1\n    ported: 1\n    passing: 1\n",
  );
  let resp = make_run(
    tmp.path(),
    &order_with(&["docs/goals/g0n-stub.md"]),
    ledger,
    &one_goal_doc("G0n", &["a/A.scala"], "five"),
  );
  let res = run_gate(tmp.path(), Some(&resp));
  assert_eq!(exit_code(&res), 1, "invalid tests_not_counted must fail closed: {res}");
  assert!(output_str(&res).contains("must reference an issue or a decision record"), "{res}");
}
