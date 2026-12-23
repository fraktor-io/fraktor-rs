// SPDX-License-Identifier: Apache-2.0
use xtask_domain::light_check::{file_role, names_python_test, place, reach, FileRole, Placement, Reach};

#[test]
fn a_check_no_ci_job_runs_is_never_left_out() {
  for (light, docs_only) in [(false, false), (false, true), (true, false), (true, true)] {
    assert_eq!(place(true, light, false, docs_only), Placement::Run);
    assert_eq!(place(false, light, true, docs_only), Placement::Unaffected);
  }
  assert_eq!(place(true, false, true, false), Placement::LeaveToCi);
  assert_eq!(place(true, true, true, false), Placement::Run);
}

#[test]
fn a_documentation_only_change_leaves_no_check_to_the_jobs_ci_skips() {
  assert_eq!(place(true, false, true, true), Placement::Run);
}

#[test]
fn a_file_belongs_to_the_target_named_by_its_path() {
  let tests = [("one", "tests/one.rs"), ("group", "tests/group/main.rs"), ("moved", "../shared/moved.rs")];
  for (path, expected) in [
    ("tests/one.rs", (FileRole::TestTarget, Some("one"))),
    ("tests/group/part.rs", (FileRole::TestTarget, Some("group"))),
    ("tests/groups/part.rs", (FileRole::TestSupport, None)),
    ("tests/one/part.rs", (FileRole::TestSupport, None)),
    ("src/lib.rs", (FileRole::Source, None)),
    ("specs/s.qnt", (FileRole::Other, None)),
  ] {
    assert_eq!(file_role(path, &tests), expected, "{path}");
  }
  assert_eq!(file_role("tests/part.rs", &[("main", "main.rs")]), (FileRole::TestSupport, None));
}

#[test]
fn a_source_reaches_the_unit_tests_the_package_has() {
  assert_eq!(reach(FileRole::Source, true, false), Reach::Unit { lib: true, bins: false });
  assert_eq!(reach(FileRole::Source, false, false), Reach::Nothing);
  assert_eq!(reach(FileRole::TestSupport, true, true), Reach::Unresolved);
}

#[test]
fn a_python_test_is_named_by_itself_or_its_script() {
  let named = |changed: &[&str]| names_python_test("scripts/a_test.py", changed.iter().copied());
  assert!(named(&["scripts/a_test.py"]));
  assert!(named(&["x", "scripts/a.py"]));
  assert!(!named(&["scripts/ab.py", "tools/a.py"]));
  assert!(!names_python_test(".github/tests/test_a.py", [".github/tests/test_a"].into_iter()));
}
