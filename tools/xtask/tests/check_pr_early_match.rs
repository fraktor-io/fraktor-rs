// SPDX-License-Identifier: Apache-2.0
//! `scripts/check_pr.sh` reads the whole output of a command before it looks for a line in it, and
//! does not mistake a failed command for a missing line (#2308).
#![cfg(unix)]

use std::{fs, path::Path, process::Command};

use workflows_domain::LOCAL_SELECTED;

const TESTS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests");

struct Run {
  code:   Option<i32>,
  output: String,
}

/// Runs every stage of the script with stand-ins for its tools. `rustup`, `rustc` and `cargo` keep
/// writing after the line the script looks for. `fail` names the one that fails instead, and
/// `atomics` is the width of the atomics that `rustc` reports for armv5te.
fn check_pr(fail: &str, atomics: &str) -> Run {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
  let dir = tempfile::tempdir().unwrap();
  let root = dir.path();
  let scripts = root.join("scripts");
  let calls = root.join("calls");
  fs::create_dir(&scripts).unwrap();
  fs::create_dir(&calls).unwrap();
  fs::create_dir_all(root.join("crates/actor/bundle")).unwrap();
  for file in ["check_pr.sh", "syn_check.sh"] {
    fs::copy(repo.join("scripts").join(file), scripts.join(file)).unwrap();
  }
  for file in
    ["check_fast_gates.sh", "syn_check_at_base.sh", "select_formal_targets.py", "check_cargo_deny_licenses.py"]
  {
    fs::write(scripts.join(file), "").unwrap();
  }
  let other_tools = repo.join("tools/xtask/xtask/check-pr-stubs");
  let out = Command::new("bash")
    .args(["scripts/check_pr.sh", "--all"])
    .current_dir(root)
    .env_clear()
    .env("PATH", format!("{TESTS}/check-pr-early-match-stubs:{}:/usr/bin:/bin", other_tools.display()))
    .env("HOME", root)
    .env("CI", "true")
    .env("WORKFLOW_CALLS", &calls)
    .env("WORKFLOW_SELECTED", LOCAL_SELECTED.join(" "))
    .env("MOCK_FAIL", fail)
    .env("MOCK_ATOMICS", atomics)
    .output()
    .unwrap();
  let output = format!("{}{}", String::from_utf8_lossy(&out.stdout), String::from_utf8_lossy(&out.stderr));
  Run { code: out.status.code(), output }
}

#[test]
fn a_command_that_keeps_writing_after_the_match_counts_as_a_match() {
  let run = check_pr("", "32");
  assert_eq!(run.code, Some(0), "{}", run.output);
  assert!(run.output.contains("ALL PASS"), "{}", run.output);
}

#[test]
fn armv5te_with_64_bit_atomics_is_refused_while_rustc_keeps_writing() {
  let run = check_pr("", "64");
  assert_eq!(run.code, Some(1), "{}", run.output);
  assert!(run.output.contains("error: armv5te-unknown-linux-gnueabi has 64-bit atomics"), "{}", run.output);
}

#[test]
fn a_failed_command_is_named_and_not_reported_as_a_missing_line() {
  for (tool, code, message) in [
    ("rustup", 2, "error: 'rustup target list --installed' failed"),
    ("rustc", 1, "error: 'rustc --print cfg --target armv5te-unknown-linux-gnueabi' failed"),
    ("cargo", 1, "error: 'cargo tree' failed for the default bundle"),
  ] {
    let run = check_pr(tool, "32");
    assert_eq!(run.code, Some(code), "{tool}: {}", run.output);
    let errors: Vec<_> = run.output.lines().filter(|line| line.starts_with("error:")).collect();
    assert_eq!(errors, [message], "{tool}: {}", run.output);
  }
}
