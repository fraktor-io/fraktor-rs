// SPDX-License-Identifier: Apache-2.0
//! End-to-end tests for the exit codes and the output of `xtask lean-targets` (#2164).

use std::{path::Path, process::Output};

use tempfile::tempdir;
use workflow_verify::xtask_cli;

fn lean_targets(dir: &Path, args: &[&str]) -> (Option<i32>, String, String) {
  let Output { status, stdout, stderr } =
    xtask_cli().arg("lean-targets").args(args).current_dir(dir).output().expect("spawn xtask lean-targets");
  (status.code(), String::from_utf8(stdout).unwrap(), String::from_utf8(stderr).unwrap())
}

#[test]
fn exits_0_on_this_repository_1_on_a_fault_and_2_on_a_wrong_argument() {
  let passed = (Some(0), "lean targets check: 0 violations\n".to_owned(), String::new());
  let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  assert_eq!(lean_targets(&repository, &[]), passed);

  let empty = tempdir().unwrap();
  assert_eq!(lean_targets(empty.path(), &["--root", repository.to_str().unwrap()]), passed);

  let (code, stdout, stderr) = lean_targets(empty.path(), &[]);
  assert_eq!((code, stdout.as_str()), (Some(1), "lean targets check: 2 violations\n"));
  let directory = empty.path().canonicalize().unwrap().join("tools/lean/targets");
  assert_eq!(stderr, format!("missing tools/lean/lakefile.lean\nmissing {}\n", directory.display()));

  for args in [&["--root"][..], &["PoolDrain"]] {
    let usage = (Some(2), String::new(), "usage: xtask lean-targets [--root DIR]\n".to_owned());
    assert_eq!(lean_targets(empty.path(), args), usage, "{args:?}");
  }
}
