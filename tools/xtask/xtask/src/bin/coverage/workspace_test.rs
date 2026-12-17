// SPDX-License-Identifier: Apache-2.0
use super::*;
use std::sync::atomic::{AtomicU64, Ordering};

static TEMP_SEQ: AtomicU64 = AtomicU64::new(0);

fn temp_dir(label: &str) -> PathBuf {
  let seq = TEMP_SEQ.fetch_add(1, Ordering::Relaxed);
  let dir = env::temp_dir().join(format!("coverage-workspace-{label}-{}-{seq}", std::process::id()));
  fs::create_dir_all(&dir).unwrap();
  dir
}

fn write_launch(raw: &Path, name: &str, owner: &Path, passed: Option<&str>, completed: bool) {
  let dir = raw.join(name);
  fs::create_dir(&dir).unwrap();
  fs::write(dir.join("owner"), owner.to_str().unwrap()).unwrap();
  if let Some(count) = passed {
    fs::write(dir.join("passed"), count).unwrap();
  }
  if completed {
    fs::write(dir.join("completed"), "").unwrap();
  }
}

#[test]
fn parse_test_result_uses_final_summary_when_child_reexec_leaks_stdout() {
  let stdout = "\
running 123 tests
running 1 test
test host::tests::utc_offset_follows_new_york_transitions_at_the_supplied_instant ... ok

test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 122 filtered out; finished in 0.00s

test host::tests::utc_offset_follows_new_york_transitions_at_the_supplied_instant ... ok

test result: ok. 123 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.55s
";
  assert_eq!(parse_test_result(stdout), Some(123));
}

#[test]
fn parse_test_result_rejects_filtered_failed_and_missing_summaries() {
  let filtered_only =
    "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 122 filtered out; finished in 0.00s\n";
  assert_eq!(parse_test_result(filtered_only), None);

  let child_ok_parent_failed = "\
test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 122 filtered out; finished in 0.00s
test result: FAILED. 122 passed; 1 failed; 0 ignored; 0 measured; 0 filtered out; finished in 1.55s
";
  assert_eq!(parse_test_result(child_ok_parent_failed), None);

  assert_eq!(parse_test_result("running 0 tests\n"), None);
  assert_eq!(
    parse_test_result(
      "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 0 filtered out; finished in 0.00s\n"
    ),
    Some(0)
  );
}

#[test]
fn verify_workspace_results_accepts_complete_per_launch_records() {
  let root = temp_dir("ok");
  let one = root.join("bin-one");
  let two = root.join("bin-two");
  let expected = BTreeSet::from([one.clone(), two.clone()]);

  write_launch(&root, "launch-1", &one, Some("123"), true);
  write_launch(&root, "launch-2", &two, Some("0"), true);

  verify_workspace_results(true, &root, &expected).expect("complete launches should pass");
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn verify_workspace_results_rejects_incomplete_or_mismatched_launches() {
  let root = temp_dir("reject");
  let one = root.join("bin-one");
  let two = root.join("bin-two");
  let expected = BTreeSet::from([one.clone(), two.clone()]);

  // Missing passed record (e.g. binary emitted only filtered child output or no summary).
  let missing_passed = root.join("missing-passed");
  fs::create_dir(&missing_passed).unwrap();
  write_launch(&missing_passed, "l1", &one, None, true);
  write_launch(&missing_passed, "l2", &two, Some("5"), true);
  assert!(verify_workspace_results(true, &missing_passed, &expected).is_err());

  // Missing completed marker.
  let missing_completed = root.join("missing-completed");
  fs::create_dir(&missing_completed).unwrap();
  write_launch(&missing_completed, "l1", &one, Some("123"), false);
  write_launch(&missing_completed, "l2", &two, Some("5"), true);
  assert!(verify_workspace_results(true, &missing_completed, &expected).is_err());

  // Unexecuted expected binary.
  let unexecuted = root.join("unexecuted");
  fs::create_dir(&unexecuted).unwrap();
  write_launch(&unexecuted, "l1", &one, Some("123"), true);
  assert!(verify_workspace_results(true, &unexecuted, &expected).unwrap_err().to_string().contains("unexecuted tests"));

  // Duplicate launch for the same binary.
  let duplicate = root.join("duplicate");
  fs::create_dir(&duplicate).unwrap();
  write_launch(&duplicate, "l1", &one, Some("123"), true);
  write_launch(&duplicate, "l2", &one, Some("123"), true);
  assert!(verify_workspace_results(true, &duplicate, &expected).is_err());

  // Zero total passed across workspace.
  let zero_total = root.join("zero-total");
  fs::create_dir(&zero_total).unwrap();
  write_launch(&zero_total, "l1", &one, Some("0"), true);
  write_launch(&zero_total, "l2", &two, Some("0"), true);
  assert!(verify_workspace_results(true, &zero_total, &expected).is_err());

  // Cargo test process failure.
  let failed_status = root.join("failed-status");
  fs::create_dir(&failed_status).unwrap();
  write_launch(&failed_status, "l1", &one, Some("123"), true);
  write_launch(&failed_status, "l2", &two, Some("5"), true);
  assert!(verify_workspace_results(false, &failed_status, &expected).is_err());

  fs::remove_dir_all(root).unwrap();
}
