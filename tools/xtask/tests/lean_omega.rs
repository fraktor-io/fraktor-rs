// SPDX-License-Identifier: Apache-2.0
//! End-to-end tests for the exit codes and the output of `xtask lean-omega` (#2164).

use std::{fs, path::Path, process::Output};

use tempfile::tempdir;
use workflow_verify::xtask_cli;

fn lean_omega(dir: &Path, args: &[&str]) -> (Option<i32>, String, String) {
  let Output { status, stdout, stderr } =
    xtask_cli().arg("lean-omega").args(args).current_dir(dir).output().expect("spawn xtask lean-omega");
  (status.code(), String::from_utf8(stdout).unwrap(), String::from_utf8(stderr).unwrap())
}

#[test]
fn exits_0_within_the_baseline_1_above_it_and_2_on_an_error() {
  let dir = tempdir().unwrap();
  let proofs = dir.path().join("tools/lean/Demo/Proofs.lean");
  fs::create_dir_all(proofs.parent().unwrap()).unwrap();
  fs::create_dir(dir.path().join("scripts")).unwrap();
  fs::write(dir.path().join("scripts/lean-omega-baseline.json"), r#"{"files": {"tools/lean/Demo/Proofs.lean": 1}}"#)
    .unwrap();

  fs::write(&proofs, "theorem a : 1 < 2 := by omega\n").unwrap();
  let clean = lean_omega(dir.path(), &[]);
  assert_eq!(clean, (Some(0), "lean omega check: checked 1 file(s), 0 violation(s)\n".to_owned(), String::new()));

  fs::write(&proofs, "theorem a : 1 < 2 := by omega\ntheorem b : 2 < 3 := by omega\n").unwrap();
  let (code, stdout, stderr) = lean_omega(dir.path(), &["tools/lean/Demo"]);
  assert_eq!((code, stdout.as_str()), (Some(1), "lean omega check: checked 1 file(s), 1 violation(s)\n"));
  let first = "tools/lean/Demo/Proofs.lean:2: [lean-omega] `omega` count 2 exceeds baseline 1";
  assert_eq!(stderr.lines().next(), Some(first));

  let (code, stdout, stderr) = lean_omega(dir.path(), &["tools/lean/Missing.lean"]);
  assert_eq!((code, stdout.as_str()), (Some(2), ""));
  assert!(stderr.starts_with("error: no such file or directory: ") && stderr.ends_with("Missing.lean\n"), "{stderr}");
}

#[test]
fn a_run_outside_a_repository_is_an_error_instead_of_0_checked_files() {
  let dir = tempdir().unwrap();
  let (code, stdout, stderr) = lean_omega(dir.path(), &[]);
  assert_eq!((code, stdout.as_str()), (Some(2), ""));
  assert!(stderr.starts_with("error: no tools/lean here; "), "{stderr}");
}
