// SPDX-License-Identifier: Apache-2.0
//! Run the actual fast gates and their task runner, with recorded commands instead of CI workloads.
use std::{
  env, fs,
  os::unix::fs::symlink,
  path::{Path, PathBuf},
  process::Command,
};

use tempfile::tempdir;

const SCRIPT: &str = include_str!("../../../scripts/check_fast_gates.sh");
const GATE: &str = "scripts/check_mbt_gate.py";

fn executable(name: &str) -> PathBuf {
  env::split_paths(&env::var_os("PATH").unwrap()).map(|dir| dir.join(name)).find(|p| p.is_file()).unwrap()
}

fn aislop_diff(root: &Path) {
  let git = |args: &[&str]| {
    let out = Command::new("git")
      .args(["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"])
      .args(args)
      .current_dir(root)
      .output()
      .unwrap();
    assert!(out.status.success(), "{}", String::from_utf8_lossy(&out.stderr));
  };
  fs::create_dir_all(root.join("docs/design")).unwrap();
  fs::write(root.join("docs/design/issue-206-file-origin.tsv"), "path\torigin\n").unwrap();
  fs::write(root.join(".gitignore"), "/bin/\n/calls\n/pekko/\n").unwrap();
  git(&["init", "-q", "-b", "main"]);
  git(&["add", "."]);
  git(&["commit", "-qm", "fixture"]);
  fs::create_dir(root.join(".aislop")).unwrap();
  fs::write(root.join(".aislop/config.json"), "{}\n").unwrap();
}

fn setup(root: &Path) {
  let bin = root.join("bin");
  fs::create_dir(&bin).unwrap();
  fs::create_dir(root.join("node_modules")).unwrap();
  fs::create_dir_all(root.join("pekko/.git")).unwrap();
  fs::create_dir(root.join("scripts")).unwrap();
  let selector = "scripts/select_fast_gates.py";
  symlink(Path::new(env!("CARGO_MANIFEST_DIR")).join("../..").join(selector), root.join(selector)).unwrap();
  fs::write(root.join("scripts/check_fast_gates.sh"), SCRIPT).unwrap();
  fs::write(
    root.join("scripts/run_fast_gates_parallel.py"),
    include_str!("../../../scripts/run_fast_gates_parallel.py"),
  )
  .unwrap();
  let compiled = Command::new("rustc")
    .args(["--edition=2021", "-Ccodegen-units=1", "tests/fast_gates/recorder.rs", "-o"])
    .arg(bin.join("python3"))
    .output()
    .unwrap();
  assert!(compiled.status.success(), "{}", String::from_utf8_lossy(&compiled.stderr));
  for tool in ["cargo", "npm", "uv"] {
    symlink("python3", bin.join(tool)).unwrap();
  }
  for tool in ["dirname", "mktemp", "rm", "git"] {
    symlink(executable(tool), bin.join(tool)).unwrap();
  }
  aislop_diff(root);
}

fn run(root: &Path, args: &[&str], fail: &str, exit: i32) -> Vec<String> {
  fs::write(root.join("calls"), "").unwrap();
  let output = Command::new("/bin/bash")
    .arg("scripts/check_fast_gates.sh")
    .args(args)
    .current_dir(root)
    .env_clear()
    .env("PATH", root.join("bin"))
    .env("REAL_PYTHON", executable("python3"))
    .env("GITHUB_ACTIONS", if args.is_empty() { "false" } else { "true" })
    .env("FAST_GATES_JOBS", "1")
    .env("FAIL_CALL", fail)
    .output()
    .unwrap();
  let err = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(exit), "{args:?} {fail}: {err}");
  if exit == 2 {
    assert!(err.contains("'uv' is required"), "{err}");
  } else if exit == 1 {
    let label = fail.split_once(GATE).unwrap().1.replace('\t', " ");
    assert!(err.contains(&format!("fast gates failed (1): {GATE}{label}\n")), "{err}");
  }
  fs::read_to_string(root.join("calls")).unwrap().lines().map(String::from).collect()
}

fn check_modes(root: &Path, args: &[&str], interpreter: &str) {
  let every = format!("{interpreter}\t{GATE}");
  let io = format!("{every}\t--io-adaptor");
  for (fail, exit) in [("", 0), (every.as_str(), 1), (io.as_str(), 1)] {
    let calls = run(root, args, fail, exit);
    let mbt: Vec<_> = calls.iter().filter(|line| line.contains(GATE)).collect();
    assert_eq!(mbt, [&every, &io], "{args:?} {fail}: {calls:?}");
    if args.is_empty() && exit == 0 {
      assert!(calls.iter().any(|c| c == "python3\tscripts/check_public_hygiene.py"));
      assert!(calls.iter().any(|c| c == "npm\trun\tcheck:aislop"));
      assert!(!calls.iter().any(|c| c.starts_with("uv\t")));
    }
  }
}

#[test]
fn both_modes_run_once_and_propagate_each_failure() {
  let dir = tempdir().unwrap();
  let root = dir.path();
  setup(root);
  let paths = ["--docs-only", "--skip-aislop"];
  for arg in paths {
    check_modes(root, &[arg], "uv\trun\tpython3");
  }
  fs::remove_file(root.join("bin/uv")).unwrap();
  for arg in paths {
    let calls = run(root, &[arg], "", 2);
    assert!(!calls.iter().any(|c| c.contains(GATE)), "{calls:?}");
  }
  check_modes(root, &[], "python3");
}
