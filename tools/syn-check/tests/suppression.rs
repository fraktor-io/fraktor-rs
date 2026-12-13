//! Suppression comments are violations and suppress nothing (#1044).
//!
//! The negative controls: a comment added without approval, a reason
//! rewritten to look approved, a rule added to a comment, and the other
//! spellings of a comment. Each still reports the finding it names.

use std::path::{Path, PathBuf};

use syn_check::{layout::Layout, options::Options, report::Report};

const FIXTURES: &str = "tests/ui/synthetic/suppression";

fn run_with(path: &Path, rules: &[&str]) -> Report {
  let options = Options { layout: Layout::Ng, rules: Some(rules.iter().map(|rule| rule.to_string()).collect()) };
  let report = syn_check::run(&[path.to_path_buf()], &options).expect("run the checker");
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  report
}

fn run(fixture: &str) -> Report {
  run_with(&PathBuf::from(FIXTURES).join(fixture), &["type-per-file", "use-placement"])
}

fn violations(report: &Report) -> Vec<(&str, usize, usize)> {
  report
    .violations
    .iter()
    .map(|violation| (violation.rule.as_str(), violation.position.line, violation.position.column))
    .collect()
}

/// Where the suppression comments in `path` are reported, with no rule selected.
fn comments(path: &str) -> Vec<(usize, usize)> {
  let report = run_with(Path::new(path), &[]);
  assert!(report.violations.iter().all(|violation| violation.rule == "suppression"), "{path}");
  report.violations.iter().map(|violation| (violation.position.line, violation.position.column)).collect()
}

#[test]
fn a_comment_added_without_approval_is_a_violation_and_suppresses_nothing() {
  let report = run("added_without_approval.rs");
  assert_eq!(violations(&report), vec![("suppression", 3, 1), ("type-per-file", 5, 1), ("type-per-file", 9, 1)]);
  assert!(!report.is_clean());
}

#[test]
fn a_reason_that_claims_approval_suppresses_nothing() {
  assert_eq!(
    violations(&run("reason_rewritten.rs")),
    vec![("suppression", 3, 1), ("type-per-file", 4, 1), ("suppression", 6, 1), ("type-per-file", 7, 1)]
  );
}

#[test]
fn a_rule_added_to_a_comment_suppresses_nothing() {
  assert_eq!(
    violations(&run("rule_added.rs")),
    vec![("suppression", 3, 1), ("type-per-file", 4, 1), ("suppression", 7, 5), ("use-placement", 8, 5)]
  );
}

#[test]
fn a_comment_over_a_body_suppresses_nothing_inside_it() {
  assert_eq!(
    violations(&run("allow_over_a_body.rs")),
    vec![("suppression", 1, 1), ("use-placement", 5, 9), ("use-placement", 10, 5)]
  );
}

#[test]
fn a_comment_separated_by_a_blank_line_is_still_a_violation() {
  assert_eq!(violations(&run("allow_blank_line.rs")), vec![("suppression", 3, 1), ("type-per-file", 5, 1)]);
}

#[test]
fn allow_file_with_several_rules_suppresses_nothing() {
  assert_eq!(
    violations(&run("allow_file_with_rules.rs")),
    vec![("suppression", 1, 1), ("type-per-file", 4, 1), ("use-placement", 6, 1)]
  );
}

#[test]
fn every_spelling_of_a_comment_is_a_violation() {
  // 行末、ブロック、doc、空白なし、大文字のどれも違反になる。文の途中の `syn-check:` と文字列の中は指定ではない。
  assert_eq!(
    violations(&run("forms.rs")),
    vec![
      ("suppression", 1, 1),
      ("type-per-file", 4, 1),
      ("suppression", 4, 20),
      ("suppression", 6, 1),
      ("type-per-file", 7, 1),
      ("suppression", 9, 1),
      ("type-per-file", 10, 1),
      ("suppression", 12, 5),
      ("type-per-file", 13, 1),
      ("suppression", 15, 1),
      ("type-per-file", 16, 1),
    ]
  );
}

#[test]
fn a_line_inside_a_block_comment_of_several_lines_is_a_violation() {
  // 本文の行には開く記号が無い。空白と先頭の `*` の後の本文が指定で始まれば、違反になる（#1081 のレビュー）。
  assert_eq!(
    violations(&run("block_lines.rs")),
    vec![("suppression", 2, 1), ("suppression", 7, 2), ("type-per-file", 9, 1)]
  );
}

// tests-location は抑制できない（#958）。そのルールを含む指定も、ほかの指定と同じに違反になり、
// 並べたほかのルールも抑制しない（#1044）。
#[test]
fn naming_an_unsuppressible_rule_is_a_violation_and_suppresses_nothing() {
  assert_eq!(violations(&run("unsuppressible.rs")), vec![("suppression", 3, 1), ("type-per-file", 4, 1)]);
}

#[test]
fn a_comment_of_any_shape_is_a_violation() {
  assert_eq!(
    violations(&run("malformed.rs")),
    vec![
      ("suppression", 1, 1),
      ("suppression", 4, 1),
      ("type-per-file", 5, 1),
      ("suppression", 7, 1),
      ("type-per-file", 8, 1),
      ("suppression", 10, 1),
      ("type-per-file", 11, 1),
    ]
  );
}

#[test]
fn suppression_comments_are_reported_whatever_rules_are_selected() {
  for (path, expected) in [
    ("tests/ui/synthetic/ambiguous-suffix/suppressed.rs", vec![(1, 1), (7, 5), (12, 1)]),
    ("tests/ui/synthetic/ambiguous-suffix/file_name/suppressed_engine.rs", vec![(1, 1)]),
    ("tests/ui/synthetic/cfg-std-forbid/crates/actor/src/kernel/suppressed.rs", vec![(3, 1)]),
    ("tests/ui/synthetic/module-examples/ng_violation/crates/actor-core/examples/suppressed.rs", vec![(1, 1)]),
    ("tests/ui/synthetic/module-wiring/suppression/allow_inline_module.rs", vec![(1, 1)]),
    ("tests/ui/synthetic/module-wiring/suppression/allow_file.rs", vec![(1, 1)]),
    ("tests/ui/synthetic/port-adaptor-boundary/legacy/modules/cluster-adaptor-std/src/suppressed.rs", vec![(3, 1)]),
    ("tests/ui/synthetic/rustdoc/suppressed.rs", vec![(1, 1), (8, 1), (14, 1), (18, 1)]),
    ("tests/ui/synthetic/rustdoc/suppressed_file.rs", vec![(1, 1)]),
  ] {
    assert_eq!(comments(path), expected, "{path}");
  }
}

#[test]
fn json_has_no_suppression_records() {
  let json = run("added_without_approval.rs").to_json();
  assert_eq!(json["clean"], false);
  assert_eq!(json["summary"]["violations_by_rule"]["suppression"], 1);
  assert_eq!(json["summary"]["violations_by_rule"]["type-per-file"], 2);
  assert!(json["suppressions"].is_null());
  assert!(json["summary"]["suppressions"].is_null());
}
