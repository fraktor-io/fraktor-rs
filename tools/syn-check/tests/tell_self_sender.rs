//! Cases for `tell-self-sender` (#1845): the sends that shipped the bugs
//! #1810, #1844 and #1927 are reported, their fixes and the noSender of dead
//! letters are not, and test files are out of scope.

use std::path::PathBuf;

use syn_check::{layout::Layout, options::Options, violation::Violation};

fn run_fixture(fixture: &str) -> Vec<Violation> {
  let path = PathBuf::from("tests/ui/synthetic/tell-self-sender").join(fixture);
  let options = Options { layout: Layout::Ng, rules: Some(vec!["tell-self-sender".to_string()]) };
  let report = syn_check::run(&[path], &options).expect("run the checker");
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  report.violations
}

#[test]
fn rule_is_enabled_by_default() {
  assert!(syn_check::rule_ids().contains(&("tell-self-sender", true)));
}

#[test]
fn the_sends_of_past_bugs_are_reported() {
  let violations = run_fixture("forbidden.rs");
  let lines: Vec<usize> = violations.iter().map(|violation| violation.position.line).collect();
  // 5: #1810, 13: #1844, 23: #1927 through `let sender = reply_to.clone()`, 28: `&target`,
  // 47: after shadows that ended, 54: `let sender = sender;`, 64: after another function's parameter,
  // 70: a type annotation, 77: an assignment, 84: `let sender = sender.clone();`,
  // 91 and 97: the scrutinees of `if let` and `while let`, 111: after a closure that assigned,
  // 122: after an `if` whose both branches assign the recipient, 134: two names the same on every
  // path, 144: after a `while` condition that assigned, 150: once in a `while` condition read twice.
  assert_eq!(lines, vec![5, 13, 23, 28, 47, 54, 64, 70, 77, 84, 91, 97, 111, 122, 134, 144, 150]);
  assert!(violations[0].message.contains("recipient.no_sender()"), "{}", violations[0].message);
  assert!(violations[2].message.contains("`send_message`"), "{}", violations[2].message);
}

#[test]
fn fixes_and_the_no_sender_of_dead_letters_are_not_reported() {
  let violations = run_fixture("allowed.rs");
  assert!(violations.is_empty(), "unexpected violations: {violations:?}");
}

#[test]
fn test_files_are_out_of_scope() {
  assert!(run_fixture("tests/sample_test.rs").is_empty());
}
