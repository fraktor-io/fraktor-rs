// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  process::{id, Command},
};
use std::{os::unix::fs::symlink, path::Path};
use tempfile::tempdir;

#[test]
fn publish_requires_both_success_and_evidence() {
  let output = env::temp_dir().join(format!("workflow-output-{}", id()));
  fs::File::create_new(&output).unwrap();
  for outcome in ["success", "skipped", "cancelled", "failure", ""] {
    for full in ["true", "false", ""] {
      fs::write(&output, "").unwrap();
      let result = Command::new(env!("CARGO_BIN_EXE_xtask"))
        .args(["check-workflows", "--publish"])
        .env("GITHUB_OUTPUT", &output)
        .env("VERIFY_OUTCOME", outcome)
        .env("FULL_CHECK", full)
        .output()
        .unwrap();
      let expected = outcome == "success" && full == "true";
      assert_eq!(result.status.success(), expected);
      assert_eq!(fs::read_to_string(&output).unwrap(), format!("full-check={expected}\n"));
    }
  }
  fs::remove_file(output).unwrap();
}

#[test]
fn only_workflow_checker_is_queued_as_cargo() {
  let script = include_str!("../../../../scripts/check_fast_gates.sh");
  let invocation = r#"queue_task "python" "xtask check-workflows" cargo run --locked --manifest-path tools/xtask/Cargo.toml -p xtask -- check-workflows"#;
  let calls: Vec<_> =
    script.lines().map(str::trim).filter(|line| !line.starts_with('#') && line.contains("cargo ")).collect();
  assert_eq!(calls, [invocation]);
  assert!(script.split_once("if selected python; then").unwrap().1.split_once("\nfi").unwrap().0.contains(invocation));
}

#[test]
fn workflow_and_local_drift_are_rejected() {
  let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let root = tempdir().unwrap();
  let dir = root.path().join(".github/workflows");
  fs::create_dir_all(&dir).unwrap();
  for entry in fs::read_dir(repo.join(".github/workflows")).unwrap() {
    let entry = entry.unwrap();
    if entry.path().is_file() {
      fs::copy(entry.path(), dir.join(entry.file_name())).unwrap();
    }
  }
  fs::create_dir(root.path().join("scripts")).unwrap();
  symlink(repo.join("scripts/select_check_pr_jobs.py"), root.path().join("scripts/select_check_pr_jobs.py")).unwrap();
  let script = "scripts/check_pr.sh";
  let ci = ".github/workflows/ci.yml";
  fs::copy(repo.join(script), root.path().join(script)).unwrap();
  let run =
    || Command::new(env!("CARGO_BIN_EXE_xtask")).current_dir(root.path()).arg("check-workflows").output().unwrap();
  let baseline = run();
  assert!(baseline.status.success(), "{}", String::from_utf8_lossy(&baseline.stderr));
  for (file, from, to, reason) in [
    (ci, "timeout-minutes: 54", "timeout-minutes: 55", "layout=false"),
    (ci, "elapsed * 2 > limit", "elapsed > limit", "layout=false"),
    (ci, "git rev-list --first-parent", "git rev-list", "layout=false"),
    (ci, "  check:\n", "  check-tests: {}\n  check:\n", "invalid worker set"),
    (ci, "  check:\n", "  surprise: {}\n  check:\n", "layout=false"),
    (".github/workflows/main-pr-ci.yml", "reopened, ready_for_review", "reopened", "invalid main PR gate triggers"),
    (
      script,
      r#"cargo clippy -j "$jobs" -p fraktor-actor-kernel --all-targets -- -D warnings"#,
      ":",
      "missing local command",
    ),
    (
      script,
      r#"RUSTFLAGS="-D warnings" cargo check -j "$jobs" -p fraktor-actor-port"#,
      r#"cargo check -j "$jobs" -p fraktor-actor-port"#,
      "missing local command",
    ),
    (script, "-C instrument-coverage", "-C debug-assertions", "missing local command"),
    (script, "scripts/condition_one_coverage.py", "scripts/other.py", "missing local script"),
  ] {
    let target = root.path().join(file);
    let original = fs::read_to_string(&target).unwrap();
    assert!(original.contains(from), "{from}");
    fs::write(&target, original.replacen(from, to, 1)).unwrap();
    let output = run();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(!output.status.success() && error.contains(reason), "{from}: {error}");
    fs::write(target, original).unwrap();
  }
}
