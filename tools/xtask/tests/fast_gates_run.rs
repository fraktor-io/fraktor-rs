// SPDX-License-Identifier: Apache-2.0
//! End-to-end CLI tests and negative controls for `xtask fast-gates-run` (#2155).

use std::{
  fs,
  io::{ErrorKind, Write},
  process::{Output, Stdio},
};

use tempfile::tempdir;
use workflow_verify::xtask_cli;

fn run_cli(manifest: &str, jobs: Option<&str>, extra_args: &[&str]) -> Output {
  let mut cmd = xtask_cli();
  cmd.arg("fast-gates-run").args(extra_args).stdin(Stdio::piped()).stdout(Stdio::piped()).stderr(Stdio::piped());
  match jobs {
    | Some(val) => {
      cmd.env("FAST_GATES_JOBS", val);
    },
    | None => {
      cmd.env_remove("FAST_GATES_JOBS");
    },
  }
  let mut child = cmd.spawn().expect("spawn xtask fast-gates-run");
  // Invalid args or FAST_GATES_JOBS exit before reading stdin, so the child may close the pipe
  // first.
  match child.stdin.take().unwrap().write_all(manifest.as_bytes()) {
    | Ok(()) => {},
    | Err(error) if error.kind() == ErrorKind::BrokenPipe => {},
    | Err(error) => panic!("write manifest to stdin: {error}"),
  }
  child.wait_with_output().expect("wait for xtask fast-gates-run")
}

#[test]
fn passes_valid_manifest_and_caps_default_jobs() {
  let manifest =
    ["python\ttask-alpha\tpython3\t-c\tprint('alpha')", "hygiene\ttask-beta\tpython3\t-c\tprint('beta')"].join("\n");
  let out = run_cli(&manifest, None, &[]);
  let stdout = String::from_utf8_lossy(&out.stdout);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(0), "stdout:\n{stdout}\nstderr:\n{stderr}");
  assert!(stdout.contains("scheduling 2 tasks with FAST_GATES_JOBS="), "{stdout}");
  assert!(stdout.contains("[PASS] (python) task-alpha ("), "{stdout}");
  assert!(stdout.contains("[PASS] (hygiene) task-beta ("), "{stdout}");
  assert!(stdout.contains("2/2 passed, 0 failed"), "{stdout}");
  assert!(stderr.is_empty(), "{stderr}");
}

#[test]
fn negative_control_rejects_invalid_jobs_and_malformed_manifest_and_extra_args() {
  for bad_jobs in ["0", "-3", "not-a-number"] {
    let out = run_cli("python\tok\tpython3\t-c\tpass\n", Some(bad_jobs), &[]);
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.code(), Some(2), "expected exit 2 for {bad_jobs:?}, got {:?}: {stderr}", out.status.code());
    assert!(stderr.contains("FAST_GATES_JOBS"), "{stderr}");
  }

  let out = run_cli("python\tmissing-command\n", Some("2"), &[]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(2), "{stderr}");
  assert!(stderr.contains("invalid task manifest line 1"), "{stderr}");

  let out = run_cli("", Some("2"), &["--unexpected"]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(2), "{stderr}");
  assert!(stderr.contains("usage: xtask fast-gates-run"), "{stderr}");
}

/// Holds the marker directory for a moment. `mkdir` takes it or fails in one step, and only the
/// probe that took it gives it back.
const PROBE: &str = r#"import pathlib
import sys
import time

active = pathlib.Path(sys.argv[1])
overlap = pathlib.Path(sys.argv[2])
try:
    active.mkdir()
except FileExistsError:
    overlap.write_text("overlap", encoding="utf-8")
else:
    try:
        time.sleep(0.05)
    finally:
        active.rmdir()
"#;

/// Runs `labels` with four slots and fails when two of them are active at the same time.
fn assert_never_overlap(labels: &[&str]) {
  let tmp = tempdir().unwrap();
  let [probe, active, overlap] = ["probe.py", "active", "overlap"].map(|name| tmp.path().join(name));
  fs::write(&probe, PROBE).unwrap();
  let paths = [&probe, &active, &overlap].map(|path| path.display().to_string()).join("\t");
  let manifest: String = labels.iter().map(|label| format!("cargo-test\t{label}\tpython3\t{paths}\n")).collect();

  let out = run_cli(&manifest, Some("4"), &[]);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(0), "{stderr}");
  assert!(!overlap.exists(), "two of these tasks ran at the same time: {labels:?}");
}

#[test]
fn tasks_that_use_the_xtask_or_workspace_target_never_overlap_in_parallel_cli() {
  assert_never_overlap(&[
    "xtask mbt-replay-policy",
    "ledger-scala-cases reads pekko/ as the Python scanner did",
    "xtask tests that read ledger/nodes.yaml",
    "ledger/tools/cargo_test_target_test.py",
    "scripts/actor_internal_hook_test.py",
    ".github/tests/test_release_gate.py",
    ".github/tests/test_release_standalone_locks.py",
    ".github/tests/test_release_workflow_shape.py",
    "scripts/check_crate_packaging.py",
    "scripts/check_crate_packaging_test.py",
  ]);
}

/// Outside macOS these tasks wait for each other and not for the tasks of the test above, so the
/// two groups never share a probe.
#[test]
fn tasks_that_build_syn_check_never_overlap_in_parallel_cli() {
  assert_never_overlap(&[
    "xtask public-api-coverage",
    "ledger/tools/verify_green_test.py",
    "scripts/check_test_time_factor.py",
    "scripts/check_test_time_factor_test.py",
  ]);
}

#[test]
fn negative_control_propagates_nonzero_exit_and_captured_output() {
  let manifest = [
    "python\tok-task\tpython3\t-c\tprint('ok')",
    "python\tfail-task\tpython3\t-c\timport sys; print('out-marker'); sys.stderr.write('err-marker\\n'); sys.exit(3)",
  ]
  .join("\n");
  let out = run_cli(&manifest, Some("2"), &[]);
  let stdout = String::from_utf8_lossy(&out.stdout);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(1), "stdout:\n{stdout}\nstderr:\n{stderr}");
  assert!(stdout.contains("[PASS] (python) ok-task ("), "{stdout}");
  assert!(stderr.contains("[FAIL] (python) fail-task (exit=3, "), "{stderr}");
  assert!(stderr.contains("--- stdout: fail-task ---\nout-marker\n"), "{stderr}");
  assert!(stderr.contains("--- stderr: fail-task ---\nerr-marker\n"), "{stderr}");
  assert!(stderr.contains("error: fast gates failed (1): fail-task\n"), "{stderr}");
}

#[test]
fn forwards_replay_policy_warnings_and_gha_annotations_on_pass() {
  let manifest = concat!(
    "mbt\txtask mbt-replay-policy\tpython3\t-c\t",
    "import sys; print('::warning file=mbt-replays/frozen-fixtures.lock::debt'); print('ok'); ",
    "sys.stderr.write('warning[legacy-fixture-compat]: a.json\\n')\n"
  );
  let out = run_cli(manifest, Some("2"), &[]);
  let stdout = String::from_utf8_lossy(&out.stdout);
  let stderr = String::from_utf8_lossy(&out.stderr);
  assert_eq!(out.status.code(), Some(0), "stdout:\n{stdout}\nstderr:\n{stderr}");
  assert!(stdout.contains("[PASS] (mbt) xtask mbt-replay-policy ("), "{stdout}");
  assert!(stdout.contains("::warning file=mbt-replays/frozen-fixtures.lock::debt\n"), "{stdout}");
  assert!(!stdout.contains("\nok\n"), "{stdout}");
  assert!(stderr.contains("warning[legacy-fixture-compat]: a.json\n"), "{stderr}");
}

#[test]
fn github_actions_refuses_a_light_run() {
  let out = xtask_cli()
    .args(["fast-gates-run", "--light"])
    .env("GITHUB_ACTIONS", "true")
    .stdin(Stdio::null())
    .output()
    .expect("run xtask fast-gates-run");
  assert_eq!(out.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&out.stderr).contains("outside CI only"));
}
