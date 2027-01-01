// SPDX-License-Identifier: Apache-2.0
//! `syn-check lock-issues` on a sandbox checkout, with a `gh` that answers from files.
#![cfg(unix)]
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{Command, Output},
  sync::atomic::{AtomicUsize, Ordering},
};

/// The committed stand-in for `gh`, which answers from the files in `$MOCK`.
/// A test must not run a file it has just written: a child that another test forks at that moment
/// still holds it open for writing (`ETXTBSY`, #2337).
const STUBS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/lock-issues-stubs");

struct Sandbox(PathBuf);

impl Sandbox {
  fn new(lock: &str) -> Self {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    let root =
      env::temp_dir().join(format!("lock-issues-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
    fs::create_dir_all(root.join("checkout/tools/syn-check")).unwrap();
    fs::create_dir_all(root.join("gh")).unwrap();
    fs::write(root.join("checkout/tools/syn-check/cohesion.lock"), lock).unwrap();
    Self(root)
  }

  fn with_drop_rows(self, lock: &str) -> Self {
    fs::write(self.0.join("checkout/tools/syn-check/drop-isolation.lock"), lock).unwrap();
    self
  }

  fn answer(&self, id: u32, json: &str) {
    fs::write(self.0.join(format!("gh/issue-{id}")), json).unwrap();
  }

  fn fail_first(&self, id: u32, times: u32) {
    fs::write(self.0.join(format!("gh/flaky-{id}")), times.to_string()).unwrap();
  }

  fn calls(&self) -> String {
    fs::read_to_string(self.0.join("gh/calls")).unwrap_or_default()
  }

  fn run(&self, args: &[&str]) -> Output {
    self.run_with_path(&format!("{STUBS}:/usr/bin:/bin"), args)
  }

  fn run_with_path(&self, path: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_syn-check"))
      .arg("lock-issues")
      .args(args)
      .arg(self.0.join("checkout"))
      .env("PATH", path)
      .env("MOCK", self.0.join("gh"))
      .output()
      .unwrap()
  }
}

impl Drop for Sandbox {
  fn drop(&mut self) {
    fs::remove_dir_all(&self.0).unwrap()
  }
}

fn stdout(output: &Output) -> String {
  String::from_utf8(output.stdout.clone()).unwrap()
}

fn stderr(output: &Output) -> String {
  String::from_utf8(output.stderr.clone()).unwrap()
}

fn open(id: u32) -> String {
  format!(r#"{{"number":{id},"state":"OPEN"}}"#)
}

fn closed(id: u32) -> String {
  format!(r#"{{"number":{id},"state":"CLOSED"}}"#)
}

#[test]
fn rows_naming_open_burn_down_issues_pass() {
  let sandbox = Sandbox::new("crates/a/src - 21 #1081\ncrates/b/src fsm 6 #1084\n");
  sandbox.answer(1081, &open(1081));
  sandbox.answer(1084, &open(1084));
  let output = sandbox.run(&[]);
  assert_eq!((output.status.code(), stdout(&output).as_str(), stderr(&output).as_str()), (Some(0), "", ""));
}

#[test]
fn a_row_of_a_closed_issue_fails() {
  let sandbox = Sandbox::new("crates/a/src - 21 #1081\ncrates/b/src fsm 6 #1082\n");
  sandbox.answer(1081, &open(1081));
  sandbox.answer(1082, &closed(1082));
  let output = sandbox.run(&[]);
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    stdout(&output),
    "tools/syn-check/cohesion.lock: row `crates/b/src fsm` names #1082, which is closed; remove the row or name the open burn-down issue that removes it\n"
  );
}

#[test]
fn the_rows_of_the_drop_isolation_lock_may_name_any_open_issue() {
  let rows = "# header\ndrop-isolated-field crates/a/kernel/src/a.rs 1 #4089\ndrop-isolated-field crates/a/kernel/src/b.rs 2 #4089\ndrop-isolated-field crates/b/kernel/src/a.rs 2 #7\ntestkit-assertion-drop crates/b-testkit/bundle/src/a.rs 1 #4091\n";
  let sandbox = Sandbox::new("crates/a/src - 21 #1081\n").with_drop_rows(rows);
  for id in [1081, 4089, 7, 4091] {
    sandbox.answer(id, &open(id));
  }
  let output = sandbox.run(&[]);
  assert_eq!((output.status.code(), stdout(&output).as_str(), stderr(&output).as_str()), (Some(0), "", ""));
  assert_eq!(sandbox.calls(), "1081\n4089\n7\n4091\n", "each issue is asked about once");
  sandbox.answer(7, &closed(7));
  let output = sandbox.run(&[]);
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    stdout(&output),
    "tools/syn-check/drop-isolation.lock: row `drop-isolated-field crates/b/kernel/src/a.rs` names #7, which is closed; remove the row or name the open burn-down issue that removes it\n"
  );
  sandbox.answer(7, &open(7));
  sandbox.answer(4091, &closed(4091));
  let output = sandbox.run(&[]);
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    stdout(&output),
    "tools/syn-check/drop-isolation.lock: row `testkit-assertion-drop crates/b-testkit/bundle/src/a.rs` names #4091, which is closed; remove the row or name the open burn-down issue that removes it\n"
  );
}

#[test]
fn an_unknown_rule_in_the_drop_isolation_lock_fails() {
  let sandbox = Sandbox::new("").with_drop_rows("later-rule crates/a/kernel/src/a.rs 1 #4089\n");
  let output = sandbox.run(&["--offline"]);
  assert_eq!((output.status.code(), stdout(&output).as_str()), (Some(2), ""));
  assert!(stderr(&output).contains("drop-isolation.lock: line 1: expected one row"), "{}", stderr(&output));
}

#[test]
fn a_row_without_an_issue_or_outside_the_burn_down_fails_offline() {
  let sandbox =
    Sandbox::new("crates/a/src - 21\ncrates/b/src - 22 #1078\ncrates/c/src - 23 #1085\ncrates/d/src - 24 #1083\n");
  let output = sandbox.run(&["--offline"]);
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    stdout(&output),
    "tools/syn-check/cohesion.lock: row `crates/a/src -` names no issue; append the burn-down issue #1081 to #1084 that removes it\n\
     tools/syn-check/cohesion.lock: row `crates/b/src -` names #1078, outside the burn-down issues #1081 to #1084\n\
     tools/syn-check/cohesion.lock: row `crates/c/src -` names #1085, outside the burn-down issues #1081 to #1084\n"
  );
  assert_eq!(stderr(&output), "syn-check lock-issues: --offline skipped the closed-issue check\n");
}

#[test]
fn offline_skips_only_the_closed_issue_check() {
  let sandbox = Sandbox::new("crates/a/src - 21 #1082\n");
  sandbox.answer(1082, &closed(1082));
  let offline = sandbox.run(&["--offline"]);
  assert_eq!((offline.status.code(), stdout(&offline).as_str()), (Some(0), ""));
  assert_eq!(stderr(&offline), "syn-check lock-issues: --offline skipped the closed-issue check\n");
  let online = sandbox.run(&[]);
  assert_eq!(online.status.code(), Some(1));
  assert!(stdout(&online).contains("names #1082, which is closed"), "{}", stdout(&online));
}

#[test]
fn issues_outside_the_burn_down_are_not_asked_about() {
  let sandbox = Sandbox::new("crates/a/src - 21 #1078\n");
  let output = sandbox.run(&[]);
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    stdout(&output),
    "tools/syn-check/cohesion.lock: row `crates/a/src -` names #1078, outside the burn-down issues #1081 to #1084\n"
  );
}

fn assert_unreadable(output: &Output, why: &str) {
  assert_eq!((output.status.code(), stdout(output).as_str()), (Some(2), ""));
  assert_eq!(
    stderr(output),
    format!(
      "syn-check: cannot read whether #1083 is closed after 3 attempts ({why}); this is a network or GitHub API \
       failure, not a lock violation; `syn-check lock-issues --offline` skips only that check\n"
    )
  );
}

#[test]
fn an_unreadable_state_fails_closed() {
  let sandbox = Sandbox::new("crates/a/src - 21 #1083\n");
  assert_unreadable(&sandbox.run(&[]), "gh failed: HTTP 404: Not Found");
  assert_eq!(sandbox.calls(), "1083\n1083\n1083\n");
}

#[test]
fn a_read_that_fails_twice_is_retried() {
  let sandbox = Sandbox::new("crates/a/src - 21 #1083\n");
  sandbox.answer(1083, &closed(1083));
  sandbox.fail_first(1083, 2);
  let output = sandbox.run(&[]);
  assert_eq!(output.status.code(), Some(1), "{}", stderr(&output));
  assert!(stdout(&output).contains("names #1083, which is closed"), "{}", stdout(&output));
  assert_eq!(sandbox.calls(), "1083\n1083\n1083\n");
}

#[test]
fn a_read_that_keeps_failing_is_named_a_network_or_api_failure() {
  let sandbox = Sandbox::new("crates/a/src - 21 #1083\n");
  sandbox.answer(1083, &open(1083));
  sandbox.fail_first(1083, 3);
  assert_unreadable(&sandbox.run(&[]), "gh failed: HTTP 502: Bad Gateway");
}

#[test]
fn a_state_for_another_issue_fails_closed() {
  let sandbox = Sandbox::new("crates/a/src - 21 #1083\n");
  sandbox.answer(1083, &open(1084));
  assert_unreadable(&sandbox.run(&[]), r#"gh answered for another issue: {"number":1084,"state":"OPEN"}"#);
}

#[test]
fn a_state_that_is_neither_open_nor_closed_fails_closed() {
  let sandbox = Sandbox::new("crates/a/src - 21 #1083\n");
  sandbox.answer(1083, r#"{"number":1083}"#);
  assert_unreadable(&sandbox.run(&[]), r#"gh answered no OPEN or CLOSED state: {"number":1083}"#);
  sandbox.answer(1083, "not json");
  let output = sandbox.run(&[]);
  assert_eq!(output.status.code(), Some(2));
  assert!(
    stderr(&output)
      .starts_with("syn-check: cannot read whether #1083 is closed after 3 attempts (gh printed no JSON: "),
    "{}",
    stderr(&output)
  );
}

#[test]
fn a_missing_gh_fails_closed() {
  let sandbox = Sandbox::new("crates/a/src - 21 #1083\n");
  let output = sandbox.run_with_path(&sandbox.0.join("checkout").display().to_string(), &[]);
  assert_eq!(output.status.code(), Some(2));
  assert!(
    stderr(&output).starts_with("syn-check: cannot read whether #1083 is closed after 3 attempts (gh did not start: "),
    "{}",
    stderr(&output)
  );
}

#[test]
fn the_repository_lock_names_only_burn_down_issues() {
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .args(["lock-issues", "--offline"])
    .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("../.."))
    .output()
    .unwrap();
  assert_eq!((output.status.code(), stdout(&output).as_str()), (Some(0), ""), "{}", stderr(&output));
}
