// SPDX-License-Identifier: Apache-2.0
//! Unit tests for `goal_complete_gate` internals (lineage, strict YAML, and all real goal docs
//! in-memory).

use std::{
  collections::BTreeSet,
  fs,
  path::{Path, PathBuf},
};

use super::{
  approval::is_calendar_day_str,
  check_docs,
  lineage::lineage_problems,
  markdown::{goal_id_from_document, table_ids_from_document},
  rollup::{is_node_done, run_rollup_in_memory},
  rust_tests::{audit_rust_tests, ScanCache},
  sorted_goal_docs,
  yaml::{load_ledger_doc, parse_ledger_yaml, YamlValue},
};

fn repo_root() -> PathBuf {
  Path::new(env!("CARGO_MANIFEST_DIR"))
    .ancestors()
    .find(|dir| dir.join("ledger/nodes.yaml").is_file())
    .expect("repository root")
    .to_path_buf()
}

fn default_tags() -> BTreeSet<String> {
  ["v2.0.0", "v1.7.1"].into_iter().map(str::to_owned).collect()
}

fn parse_nodes_and_retired(yaml: &str) -> (Vec<YamlValue>, Option<YamlValue>) {
  let doc = parse_ledger_yaml(yaml).expect("valid yaml");
  let nodes = doc.get("nodes").and_then(YamlValue::as_seq).map(<[YamlValue]>::to_vec).unwrap_or_default();
  let retired = doc.get("retired").cloned();
  (nodes, retired)
}

#[test]
fn strict_yaml_rejects_duplicate_keys_merge_keys_and_aliases() {
  let dup = "nodes:\n  - id: a\n    status: green\n    status: red\n";
  assert!(parse_ledger_yaml(dup).is_err(), "duplicate key must fail");

  let merge = "base: &b\n  approved_by: someone\n  approved_at: 2026-01-01\nitem:\n  <<: *b\n";
  assert!(parse_ledger_yaml(merge).is_err(), "merge key must fail");

  let alias = "a: &a\n  x: 1\nb: *a\n";
  assert!(parse_ledger_yaml(alias).is_err(), "alias must fail");
}

#[test]
fn yaml_1_1_boolean_words_parse_as_bool_while_quoted_stay_strings() {
  let true_words = ["y", "Y", "yes", "Yes", "YES", "true", "True", "TRUE", "on", "On", "ON"];
  let false_words = ["n", "N", "no", "No", "NO", "false", "False", "FALSE", "off", "Off", "OFF"];
  for word in true_words {
    let doc = parse_ledger_yaml(&format!("approved_by: {word}\n")).expect("parse unquoted true word");
    let val = doc.get("approved_by").expect("approved_by");
    assert_eq!(val, &YamlValue::Bool(true), "unquoted {word} must be Bool(true)");
    assert!(!val.is_text(), "unquoted {word} must not pass is_text");
  }
  for word in false_words {
    let doc = parse_ledger_yaml(&format!("approved_by: {word}\n")).expect("parse unquoted false word");
    let val = doc.get("approved_by").expect("approved_by");
    assert_eq!(val, &YamlValue::Bool(false), "unquoted {word} must be Bool(false)");
    assert!(!val.is_text(), "unquoted {word} must not pass is_text");
  }
  for word in ["yes", "no", "on", "off", "True", "y", "n"] {
    let doc = parse_ledger_yaml(&format!("approved_by: \"{word}\"\n")).expect("parse quoted word");
    let val = doc.get("approved_by").expect("approved_by");
    assert_eq!(val, &YamlValue::Str(word.to_owned()), "quoted {word} must stay Str");
    assert!(val.is_text(), "quoted {word} must pass is_text");
  }
}

#[test]
fn malformed_ledger_shapes_fail_closed_in_rollup() {
  let root = repo_root();
  let mut cache = ScanCache::default();
  let bad_docs = [
    ("non-mapping root", "- a\n- b\n"),
    ("non-sequence nodes", "nodes: {}\n"),
    ("null nodes", "nodes: null\n"),
    ("non-sequence retired", "nodes: []\nretired: {}\n"),
    (
      "non-mapping node entry",
      "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  cases:\n    total: 0\n    ported: 0\n    passing: 0\n  goal: G0m\n- not-a-map\n",
    ),
    (
      "missing node id",
      "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  cases:\n    total: 0\n    ported: 0\n    passing: 0\n  goal: G0m\n- kind: test\n  pekko:\n    module: stub\n  status: green\n",
    ),
    (
      "empty node id",
      "nodes:\n- id: '   '\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  cases:\n    total: 0\n    ported: 0\n    passing: 0\n  goal: G0m\n",
    ),
    (
      "missing pekko.module",
      "nodes:\n- id: a/A.scala\n  kind: test\n  pekko: {}\n  status: green\n  cases:\n    total: 0\n    ported: 0\n    passing: 0\n  goal: G0m\n",
    ),
    (
      "empty pekko.module",
      "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: ''\n  status: green\n  cases:\n    total: 0\n    ported: 0\n    passing: 0\n  goal: G0m\n",
    ),
    (
      "non-mapping retired entry",
      "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  cases:\n    total: 0\n    ported: 0\n    passing: 0\n  goal: G0m\nretired:\n- not-a-map\n",
    ),
    (
      "missing retired id",
      "nodes:\n- id: a/A.scala\n  kind: test\n  pekko:\n    module: stub\n  status: green\n  cases:\n    total: 0\n    ported: 0\n    passing: 0\n  goal: G0m\nretired:\n- goal: G0r\n",
    ),
  ];
  for (label, raw) in bad_docs {
    let doc = parse_ledger_yaml(raw).expect(label);
    let (goal_code, goal_out) = run_rollup_in_memory(&doc, &root, Some("G0m"), &mut cache);
    assert_ne!(goal_code, 0, "{label}: goal rollup must fail closed, got: {goal_out}");
    let (whole_code, whole_out) = run_rollup_in_memory(&doc, &root, None, &mut cache);
    assert_ne!(whole_code, 0, "{label}: whole rollup must fail closed, got: {whole_out}");
  }
}

#[test]
fn calendar_day_validation_matches_gregorian_rules() {
  assert!(is_calendar_day_str("2026-01-01"));
  assert!(is_calendar_day_str("2024-02-29"));
  assert!(!is_calendar_day_str("2026-02-29"));
  assert!(!is_calendar_day_str("2026-02-30"));
  assert!(!is_calendar_day_str("2026-01-01T00:00:00Z"));
  assert!(!is_calendar_day_str("2026-1-01"));
}

#[test]
fn lineage_unit_rules_match_python_lineage_suite() {
  let base_yaml = r#"
nodes:
- id: new/S.scala
  status: unported
  cases:
    total: 20
    ported: 1
    passing: 1
    carried:
    - name: case
      from: old/A.scala
      source: new/S.scala L1-2
      rust_test: t.rs
      verified_against: v2.0.0
      evidence: 1 passed
retired:
- id: old/A.scala
  goal: G0r
  cases:
    ported: 1
  retired:
    at: 2026-11-25
    reason: moved
    successor: new/S.scala
"#;
  let (nodes, retired) = parse_nodes_and_retired(base_yaml);
  assert!(lineage_problems(&nodes, retired.as_ref(), &default_tags()).is_empty());

  // ported must equal carried cases for partial port
  let bad_ported = base_yaml.replace("ported: 1\n    passing: 1", "ported: 2\n    passing: 2");
  let (n, r) = parse_nodes_and_retired(&bad_ported);
  assert!(lineage_problems(&n, r.as_ref(), &default_tags()).contains_key("new/S.scala"));

  // total must exceed ported for partial port
  let bad_total = base_yaml.replace("total: 20", "total: 1");
  let (n, r) = parse_nodes_and_retired(&bad_total);
  assert!(lineage_problems(&n, r.as_ref(), &default_tags()).contains_key("new/S.scala"));

  // carried from non-retired node
  let bad_from = base_yaml.replace("from: old/A.scala", "from: other/B.scala");
  let (n, r) = parse_nodes_and_retired(&bad_from);
  assert!(lineage_problems(&n, r.as_ref(), &default_tags()).contains_key("new/S.scala"));

  // nonexistent calendar day and timestamp on retired.at
  for bad_at in ["2026-02-30", "2026-11-25T00:00:00"] {
    let bad = base_yaml.replace("at: 2026-11-25", &format!("at: {bad_at}"));
    let (n, r) = parse_nodes_and_retired(&bad);
    assert!(lineage_problems(&n, r.as_ref(), &default_tags()).contains_key("old/A.scala"));
  }

  // unknown baseline tag
  let bad_tag = base_yaml.replace("verified_against: v2.0.0", "verified_against: not-a-tag");
  let (n, r) = parse_nodes_and_retired(&bad_tag);
  assert!(lineage_problems(&n, r.as_ref(), &default_tags()).contains_key("new/S.scala"));

  // non-list retired
  let (n, _) = parse_nodes_and_retired(base_yaml);
  let map_retired = YamlValue::Map(Vec::new());
  assert!(lineage_problems(&n, Some(&map_retired), &default_tags()).contains_key("retired"));
}

#[test]
fn lineage_unit_refuses_wrong_successor_duplicates_renamed_evidence_and_bad_id() {
  // 43c: case carried to a node other than the successor
  let wrong_succ = r#"
nodes:
- id: new/S.scala
  status: unported
  cases:
    total: 20
    ported: 1
    passing: 1
    carried:
    - name: case
      from: old/A.scala
      source: s L1
      rust_test: t.rs
      verified_against: v2.0.0
      evidence: 1 passed
- id: other/O.scala
  status: unported
  cases:
    total: 3
    ported: 1
    passing: 1
    carried:
    - name: case
      from: old/A.scala
      source: s L1
      rust_test: t.rs
      verified_against: v2.0.0
      evidence: 1 passed
retired:
- id: old/A.scala
  cases:
    ported: 1
  retired:
    at: 2026-11-25
    reason: moved
    successor: new/S.scala
"#;
  let (n, r) = parse_nodes_and_retired(wrong_succ);
  let probs = lineage_problems(&n, r.as_ref(), &default_tags());
  assert!(probs.contains_key("other/O.scala") && !probs.contains_key("new/S.scala"), "{probs:?}");

  // 43g: renamed duplicate (same evidence) and exceeding retired ported count
  let dup_ev = r#"
nodes:
- id: new/S.scala
  status: unported
  cases:
    total: 20
    ported: 2
    passing: 2
    carried:
    - name: case
      from: old/A.scala
      source: s L1
      rust_test: t.rs
      verified_against: v2.0.0
      evidence: 1 passed
    - name: case (alias)
      from: old/A.scala
      source: s L1
      rust_test: t.rs
      verified_against: v2.0.0
      evidence: 1 passed
retired:
- id: old/A.scala
  cases:
    ported: 1
  retired:
    at: 2026-11-25
    reason: moved
    successor: new/S.scala
"#;
  let (n, r) = parse_nodes_and_retired(dup_ev);
  let probs = lineage_problems(&n, r.as_ref(), &default_tags());
  let msgs = probs.get("new/S.scala").expect("expected problem");
  assert!(msgs.iter().any(|m| m.contains("同じ")), "{msgs:?}");
  assert!(msgs.iter().any(|m| m.contains("移植数")), "{msgs:?}");

  // 43h: duplicated retired id reaches every successor it names
  let dup_rid = r#"
nodes:
- id: new/S.scala
  status: green
  cases:
    total: 1
    ported: 1
    passing: 1
    excluded: []
    carried:
    - name: case
      from: old/A.scala
      source: s L1
      rust_test: t.rs
      verified_against: v2.0.0
      evidence: 1 passed
- id: new/T.scala
  status: unported
  cases: {}
retired:
- id: old/A.scala
  cases:
    ported: 1
  retired:
    at: 2026-11-25
    reason: moved
    successor: new/S.scala
- id: old/A.scala
  cases:
    ported: 1
  retired:
    at: 2026-11-25
    reason: moved
    successor: new/T.scala
"#;
  let (n, r) = parse_nodes_and_retired(dup_rid);
  let probs = lineage_problems(&n, r.as_ref(), &default_tags());
  assert!(probs.contains_key("new/S.scala") && probs.contains_key("new/T.scala"), "{probs:?}");

  // 43n: bad retired id still reaches its named successor
  let bad_rid = r#"
nodes:
- id: new/S.scala
  status: green
  cases:
    total: 1
    ported: 1
    passing: 1
retired:
- id: ""
  retired:
    at: 2026-11-25
    reason: moved
    successor: new/S.scala
"#;
  let (n, r) = parse_nodes_and_retired(bad_rid);
  let probs = lineage_problems(&n, r.as_ref(), &default_tags());
  assert!(probs.contains_key("new/S.scala"), "{probs:?}");
}

#[test]
fn real_goal_documents_all_match_current_ledger_single_parse() {
  let root = repo_root();
  let goals_dir = root.join("docs/goals");
  let ledger_path = root.join("ledger/nodes.yaml");

  // 1. Full --check-docs verification across all docs/goals/*.md + tests_not_counted doc refs.
  let (checked, errors) = check_docs(&goals_dir, &ledger_path, &root);
  assert!(checked > 0, "expected real goal docs");
  assert!(errors.is_empty(), "check_docs errors: {errors:#?}");

  // 2. Load ledger/nodes.yaml ONCE and verify every real goal document against full rollup
  //    evaluation.
  let doc = load_ledger_doc(&ledger_path).expect("load real ledger/nodes.yaml");
  let nodes = doc.get("nodes").and_then(YamlValue::as_seq).expect("nodes sequence");
  let retired = doc.get("retired").and_then(YamlValue::as_seq).unwrap_or(&[]);
  let docs = sorted_goal_docs(&goals_dir).expect("goal docs");
  let mut cache = ScanCache::default();

  for doc_path in docs {
    let text = fs::read_to_string(&doc_path).expect("read goal doc");
    let goal_id = goal_id_from_document(&text).expect("goal id");
    let mut table_ids = table_ids_from_document(&text).expect("table ids");
    table_ids.sort();

    let member_nodes: Vec<&YamlValue> =
      nodes.iter().filter(|n| n.get("goal").and_then(YamlValue::as_str) == Some(goal_id.as_str())).collect();
    let (exit_code, output) = run_rollup_in_memory(&doc, &root, Some(&goal_id), &mut cache);
    if member_nodes.is_empty() {
      let mut retired_ids: Vec<String> = retired
        .iter()
        .filter(|r| r.get("goal").and_then(YamlValue::as_str) == Some(goal_id.as_str()))
        .filter_map(|r| r.get("id").and_then(YamlValue::as_str).map(str::to_owned))
        .collect();
      retired_ids.sort();
      assert!(!retired_ids.is_empty(), "{}: no active or retired members", doc_path.display());
      assert_eq!(table_ids, retired_ids, "{}", doc_path.display());
      assert_eq!(exit_code, 1, "{}: retired goal must exit 1", doc_path.display());
      assert!(output.contains("退役した"), "{}: expected 退役した in output: {output}", doc_path.display());
      continue;
    }
    let complete = member_nodes.iter().all(|n| is_node_done(n, &root, &mut cache));
    let expected = if complete { 0 } else { 1 };
    assert_eq!(exit_code, expected, "{}: goal {goal_id} mismatch\n{output}", doc_path.display());
  }
}

#[test]
fn audit_rust_tests_recognizes_unicode_and_raw_identifiers() {
  let tmp = tempfile::TempDir::new().expect("tempdir");
  let test_path = tmp.path().join("crates/demo/tests/unicode_spec.rs");
  fs::create_dir_all(test_path.parent().expect("parent")).expect("mkdir");
  fs::write(
    &test_path,
    concat!(
      "#[test] #[ignore = \"pending\"] fn café() {}\n",
      "#[test] fn é_rep() {}\n",
      "#[test] #[ignore = \"split\"] fn é_split() {}\n",
      "mod naïve {\n",
      "  #[test]\n",
      "  #[ignore = \"pending\"]\n",
      "  fn r#match() {}\n",
      "  #[test]\n",
      "  #[ignore = \"pending\"]\n",
      "  fn r#café() {}\n",
      "}\n",
    ),
  )
  .expect("write rust test file");

  let node = parse_ledger_yaml(concat!(
    "id: a/A.scala\n",
    "status: green\n",
    "rust:\n",
    "  test_file: crates/demo/tests/unicode_spec.rs\n",
    "  tests_not_counted:\n",
    "  - test: é_split\n",
    "    kind: split\n",
    "    reason: 'split from é_repé_rep and é_rep original case (#123)'\n",
    "cases:\n",
    "  total: 4\n",
    "  ported: 4\n",
    "  passing: 4\n",
  ))
  .expect("parse node yaml");

  let mut cache = ScanCache::default();
  let audit = audit_rust_tests(&node, tmp.path(), &mut cache);
  assert!(audit.not_counted_errors.is_empty(), "unexpected not_counted errors: {:?}", audit.not_counted_errors);
  let expected = vec![
    "crates/demo/tests/unicode_spec.rs::café".to_owned(),
    "crates/demo/tests/unicode_spec.rs::naïve::r#match".to_owned(),
    "crates/demo/tests/unicode_spec.rs::naïve::r#café".to_owned(),
  ];
  assert_eq!(audit.ignored, expected);
}
