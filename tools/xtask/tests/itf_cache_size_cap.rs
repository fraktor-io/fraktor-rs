// SPDX-License-Identifier: Apache-2.0
//! End-to-end CLI tests for `xtask itf-cache size-cap` in a real Git repository (#4084).

use std::{fs, path::Path, process::Command};

use tempfile::TempDir;
use workflow_verify::xtask_cli;

const LOCK: &str = "docs/verification/itf-cache-size-cap.lock";
const SMALL: &str = "itf-cache/traces/demo/small.itf.json";
const LARGE: &str = "itf-cache/traces/demo/walk.itf.json";
const CAP: u64 = 1_048_576;

fn write(root: &Path, rel: &str, content: &str) {
  let path = root.join(rel);
  fs::create_dir_all(path.parent().expect("a file has a parent")).expect("create parent dirs");
  fs::write(path, content).expect("write fixture file");
}

/// Writes a sparse trace of `bytes` bytes. The gate reads only the size.
fn trace(root: &Path, rel: &str, bytes: u64) {
  write(root, rel, "");
  fs::File::options().write(true).open(root.join(rel)).expect("open trace").set_len(bytes).expect("size trace");
}

fn git(root: &Path, args: &[&str]) {
  let identity = ["-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c", "commit.gpgsign=false"];
  let output = Command::new("git").arg("-C").arg(root).args(identity).args(args).output().expect("run git");
  assert!(output.status.success(), "git {args:?}: {}", String::from_utf8_lossy(&output.stderr));
}

/// Runs the gate and returns whether it passed, with its stdout and stderr.
fn size_cap(root: &Path, args: &[&str]) -> (bool, String, String) {
  let output = xtask_cli()
    .args(["itf-cache", "size-cap", "--root"])
    .arg(root)
    .args(args)
    .env_remove("MBT_BASE_SHA")
    .env_remove("GITHUB_EVENT_NAME")
    .env("GITHUB_ACTIONS", "true")
    .output()
    .expect("run xtask");
  let text = |bytes: &[u8]| String::from_utf8_lossy(bytes).into_owned();
  (output.status.success(), text(&output.stdout), text(&output.stderr))
}

fn assert_fails_with(root: &Path, fault: &str) {
  let (passed, _, stderr) = size_cap(root, &[]);
  assert!(!passed && stderr.lines().any(|line| line.starts_with(fault)), "expected `{fault}`, got: {stderr}");
  assert!(stderr.contains("itf-cache size-cap: 1 fault(s)"), "{stderr}");
}

/// A repository whose `main` holds one trace within the cap and one above it, without a lockfile.
fn repository() -> TempDir {
  let dir = TempDir::new().expect("create temp dir");
  let root = dir.path();
  trace(root, SMALL, CAP);
  trace(root, LARGE, CAP + 10);
  write(root, "docs/verification/README.md", "");
  git(root, &["init", "-q", "-b", "main"]);
  git(root, &["add", "."]);
  git(root, &["commit", "-qm", "base"]);
  dir
}

fn commit_lock(root: &Path) {
  let (written, _, stderr) = size_cap(root, &["--write-lock"]);
  assert!(written, "{stderr}");
  git(root, &["add", "."]);
  git(root, &["commit", "-qm", "lock"]);
}

#[test]
fn a_generated_lock_passes_and_warns_about_every_row() {
  let dir = repository();
  let root = dir.path();
  assert_fails_with(root, &format!("[UNLOCKED_TRACE] {LARGE}: 1048586 bytes"));
  commit_lock(root);
  let lock = fs::read_to_string(root.join(LOCK)).expect("read lock");
  let rows: Vec<&str> = lock.lines().filter(|line| !line.starts_with('#')).collect();
  assert_eq!(rows, [format!("{LARGE} 1048586")]);

  let (passed, stdout, stderr) = size_cap(root, &[]);
  assert!(passed, "{stderr}");
  assert!(stderr.contains(&format!("warning[itf-cache-size-cap]: {LARGE}: ")), "{stderr}");
  assert!(stdout.contains(&format!("::warning file={LOCK},title=ITF cache size cap::1 trace(s)")), "{stdout}");
  assert!(stdout.contains("itf-cache size-cap: ok (2 traces, 1 frozen"), "{stdout}");
}

#[test]
fn a_trace_above_its_limit_fails() {
  let dir = repository();
  let root = dir.path();
  commit_lock(root);
  trace(root, LARGE, CAP + 11);
  assert_fails_with(
    root,
    &format!("[CEILING_EXCEEDED] {LARGE}: 1048587 bytes are above the frozen ceiling of 1048586"),
  );
  trace(root, LARGE, CAP + 9);
  let (passed, _, stderr) = size_cap(root, &[]);
  assert!(passed, "a smaller trace keeps its row: {stderr}");
  trace(root, "itf-cache/traces/demo/new.itf.json", CAP + 1);
  assert_fails_with(root, "[UNLOCKED_TRACE] itf-cache/traces/demo/new.itf.json: 1048577 bytes");
}

#[test]
fn a_row_without_a_trace_above_the_cap_fails() {
  let dir = repository();
  let root = dir.path();
  commit_lock(root);
  trace(root, LARGE, CAP);
  assert_fails_with(root, &format!("[STALE_ROW] {LARGE}: "));
  fs::remove_file(root.join(LARGE)).expect("delete trace");
  assert_fails_with(root, &format!("[STALE_ROW] {LARGE}: "));
  trace(root, LARGE, CAP + 1);
  write(root, LOCK, &format!("{LARGE} {CAP}\n"));
  assert_fails_with(root, &format!("[NEEDLESS_ROW] {LARGE}: the ceiling 1048576 is within the cap"));
}

/// The lockfile agrees with the traces in every case here, so only the base commit shows the
/// growth.
#[test]
fn a_lock_edited_together_with_its_traces_cannot_grow() {
  for locked_base in [false, true] {
    let dir = repository();
    let root = dir.path();
    if locked_base {
      commit_lock(root);
    }
    git(root, &["switch", "-qc", "topic"]);
    trace(root, LARGE, CAP + 11);
    write(root, LOCK, &format!("{LARGE} 1048587\n"));
    assert_fails_with(root, &format!("[CEILING_RAISED] {LARGE}: the ceiling 1048587 is above the 1048586 bytes"));

    trace(root, LARGE, CAP + 10);
    trace(root, SMALL, CAP + 1);
    write(root, LOCK, &format!("{SMALL} 1048577\n{LARGE} 1048586\n"));
    assert_fails_with(root, &format!("[ROW_ADDED] {SMALL}: "));
    let (passed, _, stderr) = size_cap(root, &["--no-base"]);
    assert!(passed, "only the base shows the growth: {stderr}");
  }
}

#[test]
fn malformed_rows_fail() {
  let dir = repository();
  let root = dir.path();
  for row in [
    LARGE.to_owned(),
    format!("{LARGE} many"),
    format!("{LARGE} 01048586"),
    "itf-cache/manifests/demo.json 1048586".to_owned(),
    format!("{LARGE} 1048586\n{LARGE} 1048587"),
    format!("{LARGE} 1048586\n{SMALL} 1048586"),
  ] {
    write(root, LOCK, &format!("# comment\n{row}\n"));
    let (passed, _, stderr) = size_cap(root, &[]);
    assert!(!passed && stderr.contains("[MALFORMED_ROW]"), "{row}: {stderr}");
  }
}

#[test]
fn an_empty_lock_asks_for_its_deletion() {
  let dir = repository();
  let root = dir.path();
  fs::remove_file(root.join(LARGE)).expect("delete trace");
  write(root, LOCK, "# no rows\n");
  let (passed, _, stderr) = size_cap(root, &[]);
  assert!(passed && stderr.contains("warning[empty-itf-cache-size-cap-lock]"), "{stderr}");
}

#[test]
fn a_missing_base_fails_in_ci() {
  let dir = TempDir::new().expect("create temp dir");
  let (passed, _, stderr) = size_cap(dir.path(), &[]);
  assert!(!passed && stderr.contains("no base commit in CI"), "{stderr}");
}
