// SPDX-License-Identifier: Apache-2.0
//! `xtask lean-layout` in fixture repositories (#2224).

use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

use workflow_verify::xtask_cli;

const TARGET: &str = "tools/lean/targets/Ask.json";
const REGISTERED: &str = r#"{"rust_paths": ["crates/a/src/ask.rs"], "src_dir": "product",
  "lean_paths": ["tools/lean/product/Ask.lean", "tools/lean/product/Ask/*"]}"#;

fn write(root: &Path, path: &str, text: &str) {
  let path = root.join(path);
  fs::create_dir_all(path.parent().unwrap()).unwrap();
  fs::write(path, text).unwrap();
}

fn fixture(files: &[(&str, &str)]) -> tempfile::TempDir {
  let root = tempfile::tempdir().unwrap();
  assert!(Command::new("git").args(["init", "-q"]).current_dir(root.path()).status().unwrap().success());
  write(root.path(), "tools/lean/lakefile.lean", "");
  for (path, text) in files {
    write(root.path(), path, text);
  }
  root
}

fn run(root: &Path) -> (Output, String) {
  let output = xtask_cli().current_dir(root).arg("lean-layout").output().unwrap();
  let stderr = String::from_utf8(output.stderr.clone()).unwrap();
  (output, stderr)
}

#[test]
fn accepts_a_registered_proof() {
  let root = fixture(&[(TARGET, REGISTERED), ("tools/lean/product/Ask/Proofs.lean", "")]);
  let (output, stderr) = run(root.path());
  assert!(output.status.success(), "{stderr}");
  assert_eq!(String::from_utf8(output.stdout).unwrap(), "lean-layout: 1 targets, 0 faults\n");
}

#[test]
fn rejects_a_tree_without_a_target_file() {
  let (output, stderr) = run(fixture(&[]).path());
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("tools/lean/targets/: no target file found"), "{stderr}");
}

#[test]
fn rejects_an_undeclared_group_and_an_unowned_proof() {
  let undeclared = REGISTERED.replace(r#""crates/a/src/ask.rs""#, "");
  let root = fixture(&[(TARGET, &undeclared), ("tools/lean/product/Stray.lean", "")]);
  let (output, stderr) = run(root.path());
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains("tools/lean/targets/Ask.json: rust_paths is empty; declare \"group\""), "{stderr}");
  assert!(
    stderr.contains("tools/lean/product/Stray.lean: no target in tools/lean/targets/ owns this file"),
    "{stderr}"
  );
}
