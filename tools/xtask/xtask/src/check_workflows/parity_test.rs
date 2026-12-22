// SPDX-License-Identifier: Apache-2.0
use std::fs;

use super::{
  super::syn_scan::tests::{assert_stub_changes_rejected, committed_path, path_logging_checkout, snapshot},
  local_calls, STUBS, STUB_DIR,
};

#[test]
fn dry_run_uses_the_committed_stubs_and_leaves_them_untouched() {
  let (root, log) = path_logging_checkout(&["tools"], "scripts/check_pr.sh");
  let before = snapshot(STUB_DIR);
  let calls = local_calls(root.path()).expect("dry run");
  assert_eq!(snapshot(STUB_DIR), before, "the dry run must not write the committed stand-ins");
  assert!(calls.lines().any(|call| call == "\tcargo fmt --all -- --check"), "{calls}");
  assert_eq!(fs::read_to_string(log).expect("read PATH log"), format!("{}\n", committed_path(STUB_DIR)));
}

#[test]
fn dry_run_rejects_a_changed_stub() {
  let names: Vec<&str> = STUBS.iter().map(|(name, _)| *name).collect();
  assert_stub_changes_rejected(STUB_DIR, &names, |root| local_calls(root).map(drop));
}
