// SPDX-License-Identifier: Apache-2.0
//! End-to-end CLI integration tests for `xtask src-hygiene` (#2184).

use std::{fs, path::Path, process::Output};

use tempfile::tempdir;
use workflow_verify::xtask_cli;

fn run_hygiene(root: &Path) -> Output {
  xtask_cli().args(["src-hygiene", "--root"]).arg(root).output().expect("spawn xtask src-hygiene")
}

fn write_crate(root: &Path, dir: &str, name: &str) {
  let src = root.join(dir).join("src");
  fs::create_dir_all(src.join("kernel")).unwrap();
  fs::write(
    root.join(dir).join("Cargo.toml"),
    format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n"),
  )
  .unwrap();
  fs::write(src.join("lib.rs"), "pub fn ok(_x: i32) {}\n").unwrap();
  fs::write(src.join("lib_test.rs"), "// design of #999\nfn t() { let _ = 1; }\n").unwrap();
  fs::write(src.join("kernel/x_test.rs"), "fn t() { let _ = 1; }\n").unwrap();
}

fn write_workspace(root: &Path, members: &[(&str, &str)]) {
  fs::create_dir_all(root).unwrap();
  let list = members.iter().map(|(_, dir)| format!("\"{dir}\"")).collect::<Vec<_>>().join(", ");
  fs::write(root.join("Cargo.toml"), format!("[workspace]\nmembers = [{list}]\nresolver = \"2\"\n")).unwrap();
  for (name, dir) in members {
    write_crate(root, dir, name);
  }
}

#[test]
fn cli_exits_0_when_clean_and_1_with_rules_on_flat_and_two_level_layouts() {
  for members in [
    [
      ("fraktor-actor-kernel", "crates/fraktor-actor-kernel"),
      ("fraktor-stream-kernel", "crates/fraktor-stream-kernel"),
    ],
    [("fraktor-actor-kernel", "crates/actor/kernel"), ("fraktor-stream-kernel", "crates/stream/kernel")],
  ] {
    let tmp = tempdir().unwrap();
    // A `tests` directory above the repo root must not exclude files inside the repo.
    let root = tmp.path().join("tests/repo");
    write_workspace(&root, &members);

    let clean = run_hygiene(&root);
    let clean_out = String::from_utf8_lossy(&clean.stdout);
    let clean_err = String::from_utf8_lossy(&clean.stderr);
    assert_eq!(clean.status.code(), Some(0), "stdout={clean_out}\nstderr={clean_err}");
    assert!(clean_out.contains("checked 4 file(s), 0 violation(s)"), "{clean_out}");

    // Inject violations in non-test production code and in a kernel test file.
    let first_src = root.join(members[0].1).join("src");
    fs::write(
      first_src.join("bad.rs"),
      "// 項目919\n#[allow(dead_code)]\n#[cfg_attr(not(test), allow(unused_imports))]\npub fn f() { let _ = 1; }\n",
    )
    .unwrap();
    fs::write(first_src.join("kernel/x_test.rs"), "use crate::adaptor::ChannelBoundary;\n").unwrap();

    let bad = run_hygiene(&root);
    let bad_out = String::from_utf8_lossy(&bad.stdout);
    let bad_err = String::from_utf8_lossy(&bad.stderr);
    assert_eq!(bad.status.code(), Some(1), "stdout={bad_out}\nstderr={bad_err}");
    assert!(bad_out.contains("checked 5 file(s), 5 violation(s)"), "{bad_out}");
    for rule in [
      "review-comment",
      "allow-dead-or-unused",
      "cfg-attr-allow-dead-or-unused",
      "let-underscore",
      "kernel-names-adaptor",
      "hint:",
    ] {
      assert!(bad_err.contains(rule), "missing {rule} in stderr:\n{bad_err}");
    }
  }
}

#[test]
fn cli_fails_when_crate_under_crates_is_missing_from_workspace_members() {
  let tmp = tempdir().unwrap();
  let root = tmp.path();
  write_workspace(root, &[("fraktor-actor-kernel", "crates/actor/kernel")]);
  // Add an unregistered crate under crates/ (not listed in [workspace] members).
  write_crate(root, "crates/actor/unregistered", "fraktor-actor-unregistered");

  let out = run_hygiene(root);
  let err = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(2), "stderr={err}");
  assert!(err.contains("crates/actor/unregistered/Cargo.toml"), "{err}");
}

#[test]
fn cli_fails_naming_crate_when_zero_files_are_checked() {
  // Case 1: custom [lib] path outside src/ with an empty src/ directory (B2).
  // Case 2: custom [lib] path outside src/ with no src/ directory at all (M4).
  for (crate_name, recreate_empty_src) in [("fraktor-empty", true), ("fraktor-no-src", false)] {
    let tmp = tempdir().unwrap();
    let root = tmp.path();
    write_workspace(root, &[("fraktor-actor-kernel", "crates/actor/kernel"), (crate_name, "crates/actor/empty")]);
    fs::remove_dir_all(root.join("crates/actor/empty/src")).unwrap();
    if recreate_empty_src {
      fs::create_dir_all(root.join("crates/actor/empty/src")).unwrap();
    }
    fs::create_dir_all(root.join("crates/actor/empty/source")).unwrap();
    fs::write(
      root.join("crates/actor/empty/Cargo.toml"),
      format!("[package]\nname = \"{crate_name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n\n[lib]\npath = \"source/lib.rs\"\n"),
    )
    .unwrap();
    fs::write(root.join("crates/actor/empty/source/lib.rs"), "pub fn f() { let _ = 1; }\n").unwrap();

    let out = run_hygiene(root);
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "crate={crate_name}\nstderr={err}");
    assert!(err.contains("missed workspace crate(s)"), "crate={crate_name}\nstderr={err}");
    assert!(err.contains(crate_name), "crate={crate_name}\nstderr={err}");
  }
}

#[test]
fn cli_classifies_tests_relative_to_crate_src_not_group_dir() {
  // A `tests` group directory above `src/` must not mark non-test files inside `src/` as tests,
  // even when `src/kernel/` is also present.
  let tmp = tempdir().unwrap();
  let root = tmp.path();
  write_workspace(root, &[("fraktor-tests-group", "crates/tests/kernel")]);
  let src = root.join("crates/tests/kernel/src");
  fs::write(src.join("kernel/x.rs"), "pub fn ok() {}\n").unwrap();
  fs::write(src.join("bad.rs"), "pub fn f() { let _ = 1; }\n").unwrap();

  let out = run_hygiene(root);
  let stdout = String::from_utf8_lossy(&out.stdout);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "stdout={stdout}\nstderr={stderr}");
  assert!(stderr.contains("crates/tests/kernel/src/bad.rs"), "{stderr}");
  assert!(stderr.contains("let-underscore"), "{stderr}");
}

#[test]
fn cli_fails_when_zero_crates_exist_under_crates_dir() {
  let tmp = tempdir().unwrap();
  let root = tmp.path();
  fs::create_dir_all(root.join("examples/src")).unwrap();
  fs::write(root.join("Cargo.toml"), "[workspace]\nmembers = [\"examples\"]\nresolver = \"2\"\n").unwrap();
  fs::write(
    root.join("examples/Cargo.toml"),
    "[package]\nname = \"examples\"\nversion = \"0.1.0\"\nedition = \"2021\"\n",
  )
  .unwrap();
  fs::write(root.join("examples/src/lib.rs"), "pub fn ok() {}\n").unwrap();

  let out = run_hygiene(root);
  let err = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(2), "stderr={err}");
  assert!(err.contains("no workspace crates found"), "{err}");
}
