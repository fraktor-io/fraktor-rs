// SPDX-License-Identifier: Apache-2.0
//! End-to-end tests for the exit codes and the output of `xtask lean-kernel-targets` (#2164).

use std::{fs, path::Path, process::Output};

use tempfile::tempdir;
use workflow_verify::xtask_cli;

const BASELINE: &str = "scripts/lean-kernel-targets-baseline.json";

fn run(dir: &Path, args: &[&str], envs: &[(&str, &str)]) -> (Option<i32>, String, String) {
  let mut command = xtask_cli();
  for name in ["GITHUB_ACTIONS", "GITHUB_EVENT_NAME", "MBT_BASE_SHA"] {
    command.env_remove(name);
  }
  let Output { status, stdout, stderr } = command
    .arg("lean-kernel-targets")
    .args(args)
    .envs(envs.iter().copied())
    .current_dir(dir)
    .output()
    .expect("spawn xtask lean-kernel-targets");
  (status.code(), String::from_utf8(stdout).unwrap(), String::from_utf8(stderr).unwrap())
}

fn write(root: &Path, path: &str, text: &str) {
  let file = root.join(path);
  fs::create_dir_all(file.parent().unwrap()).unwrap();
  fs::write(file, text).unwrap();
}

#[test]
fn exits_0_on_this_repository() {
  let repository = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let (code, stdout, stderr) = run(&repository, &[], &[]);
  assert_eq!(code, Some(0), "{stderr}");
  assert!(stdout.starts_with("lean kernel target check: 0 violations, "), "{stdout}");
}

#[test]
fn warnings_go_to_stderr_and_their_annotations_to_stdout() {
  let tree = tempdir().unwrap();
  let root = tree.path();
  write(root, "tools/lean/targets/A.json", r#"{"rust_paths": ["crates/x/kernel/a.rs"], "lean_paths": []}"#);
  let row = r##"{"target": "A", "sources": ["crates/x/kernel/a.rs"], "issue": "#1", "reason": "Pure."}"##;
  write(root, BASELINE, &format!(r#"{{"exceptions": [], "migration_debt": [{row}]}}"#));

  let text = "crates/x/kernel/a.rs: Pure. Move to crates/<group>/domain (#1)";
  let warning = format!("warning[lean-kernel-target]: tools/lean/targets/A.json: {text}\n");
  let summary = "lean kernel target check: 0 violations, 1 warnings\n";
  assert_eq!(run(root, &[], &[]), (Some(0), summary.to_owned(), warning.clone()));

  let annotation = format!("::warning file=tools/lean/targets/A.json,title=lean-kernel-target::{text}\n");
  let annotated = run(root, &[], &[("GITHUB_ACTIONS", "true")]);
  assert_eq!(annotated, (Some(0), format!("{annotation}{summary}"), warning));
}

#[test]
fn a_named_base_that_is_missing_exits_1() {
  let tree = tempdir().unwrap();
  let root = tree.path();
  write(root, "tools/lean/targets/A.json", r#"{"rust_paths": [], "lean_paths": []}"#);
  write(root, BASELINE, r#"{"exceptions": [], "migration_debt": []}"#);
  let missing = [("MBT_BASE_SHA", "no-such-commit")];
  let (code, stdout, stderr) = run(root, &[], &missing);
  assert_eq!((code, stdout.as_str()), (Some(1), "lean kernel target check: 1 violations, 0 warnings\n"));
  assert!(stderr.starts_with(&format!("{BASELINE}: cannot read the list: cannot read git base 'no-such-commit'")));
  assert_eq!(run(root, &["--no-base"], &missing).0, Some(0));
}

#[test]
fn exits_1_without_targets_and_2_on_wrong_arguments() {
  let empty = tempdir().unwrap();
  let (code, stdout, stderr) = run(empty.path(), &[], &[]);
  assert_eq!((code, stdout.as_str()), (Some(1), "lean kernel target check: 1 violations, 0 warnings\n"));
  assert!(stderr.starts_with("tools/lean/targets: cannot read targets: missing "), "{stderr}");

  let usage = "usage: xtask lean-kernel-targets [--root DIR] [--base REF | --no-base]\n".to_owned();
  for args in [&["--root"][..], &["--base", "HEAD", "--no-base"], &["AskStart"]] {
    assert_eq!(run(empty.path(), args, &[]), (Some(2), String::new(), usage.clone()), "{args:?}");
  }
}
