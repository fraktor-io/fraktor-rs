//! Cases for `inline-qualified-path` (#2265): verifies positive controls
//! (attributes, `use`, `macro_rules!`, idiomatic 2-segment paths, `QSelf`)
//! and negative controls (inline crate-root paths, deep module paths, and
//! coverage of `tests/`, `examples/`, and `benches/`).

use std::path::PathBuf;

use syn_check::{layout::Layout, options::Options, violation::Violation};

fn run_fixture(fixture: &str) -> Vec<Violation> {
  let path = PathBuf::from("tests/ui/synthetic/inline-qualified-path").join(fixture);
  let options = Options { layout: Layout::Ng, rules: Some(vec!["inline-qualified-path".to_string()]) };
  let report = syn_check::run(&[path], &options).expect("run the checker");
  assert!(report.parse_failures.is_empty(), "{:?}", report.parse_failures);
  report.violations
}

fn violation_lines(fixture: &str) -> Vec<usize> {
  run_fixture(fixture).into_iter().map(|violation| violation.position.line).collect()
}

#[test]
fn rule_is_enabled_by_default() {
  assert!(syn_check::rule_ids().contains(&("inline-qualified-path", true)));
}

#[test]
fn allowed_uses_attributes_macros_and_idiomatic_paths_have_no_violations() {
  let violations = run_fixture("allowed.rs");
  assert!(violations.is_empty(), "unexpected violations: {violations:?}");
}

#[test]
fn forbidden_inline_qualified_paths_are_reported() {
  let violations = run_fixture("forbidden.rs");
  let lines: Vec<usize> = violations.iter().map(|v| v.position.line).collect();
  // Line 1: core::result::Result AND fraktor_actor_kernel::kernel::actor::supervision::ActorError
  // Line 5: alloc::sync::Arc, std::io::Result, crate::kernel::actor::ActorRef
  // Line 6: ::core::mem::take
  // Line 7: std::sync::Mutex::new
  // Line 8: tokio::time::timeout
  // Line 9: fraktor_actor_port::define_execution_host
  // Line 13: kernel::actor::supervision::ActorError
  // Line 17: core::fmt::Debug (trait bound)
  // Line 18: core::fmt::Debug (QSelf trait path)
  assert_eq!(lines, vec![1, 1, 5, 5, 5, 6, 7, 8, 9, 13, 17, 18]);
  assert!(violations.iter().any(|v| v.message.contains("core::result::Result")));
  assert!(
    violations.iter().any(|v| v.message.contains("fraktor_actor_kernel::kernel::actor::supervision::ActorError"))
  );
}

#[test]
fn examples_tests_and_benches_are_checked() {
  assert_eq!(violation_lines("examples/sample.rs"), vec![1, 1]);
  assert_eq!(violation_lines("tests/sample_test.rs"), vec![1, 1]);
  assert_eq!(violation_lines("benches/sample_bench.rs"), vec![1, 2]);
}
