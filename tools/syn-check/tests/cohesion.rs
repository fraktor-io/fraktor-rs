// SPDX-License-Identifier: Apache-2.0
//! Replay every Quint state through the production CLI, using a standalone lock file.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::Command,
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;
use syn_check::rule_ids;

const DIR: &str = "crates/sample/src";
const LOCK: &str = "tools/syn-check/cohesion.lock";

fn sandbox() -> PathBuf {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root = env::temp_dir().join(format!("cohesion-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  fs::create_dir(&root).unwrap();
  fs::create_dir_all(root.join("tools/syn-check")).unwrap();
  root
}

fn observe(layout: &Value) -> String {
  let root = sandbox();
  let dir = root.join(DIR);
  fs::create_dir_all(dir.join("nested")).unwrap();
  for file in ["mod.rs", "nested.rs", "nested/child.rs", "actor_test.rs", "actor_tests.rs", "tests.rs"] {
    fs::write(dir.join(file), "").unwrap();
  }
  for n in 0..layout["leaves"].as_u64().unwrap() {
    let prefix = if n < layout["grouped"].as_u64().unwrap() { "fsm_" } else { "" };
    fs::write(dir.join(format!("{prefix}leaf{n}.rs")), "").unwrap();
  }
  let cap = layout["cap"].as_u64().unwrap();
  let locks = if layout["broken"] == true {
    "bad lock".to_string()
  } else if cap == 0 {
    String::new()
  } else {
    format!("{DIR} - {cap}\n")
  };
  fs::write(root.join(LOCK), locks).unwrap();
  let verdict = check(&root);
  fs::remove_dir_all(root).unwrap();
  verdict
}

fn check(root: &Path) -> String {
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(root)
    .args(["--rules", "package-cohesion", "--cohesion-baseline", LOCK, DIR])
    .output()
    .unwrap();
  if output.status.code() == Some(2) {
    let err = String::from_utf8(output.stderr).unwrap();
    assert!(err.contains("invalid or duplicate lock"), "{err}");
    return "error".into();
  }
  let report: Value = serde_json::from_slice(&output.stdout).unwrap();
  assert_eq!(report["summary"]["parse_failures"], 0);
  let violations = report["violations"].as_array().unwrap();
  if violations.is_empty() {
    assert!(output.status.success());
    return "clean".into();
  }
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(violations.len(), 1);
  assert_eq!(violations[0]["path"].as_str().unwrap().replace('\\', "/"), DIR);
  let message = violations[0]["message"].as_str().unwrap();
  for (fragment, verdict) in [
    ("prefix fsm_", "prefix"),
    ("lower lock", "tighten"),
    ("remove stale", "stale"),
    ("exceeds lock", "growth"),
    ("limit 20", "flat"),
  ] {
    if message.contains(fragment) {
      return verdict.into();
    }
  }
  panic!("unexpected diagnostic {message}");
}

fn replay(missed: &str) -> Vec<String> {
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("cohesion_traces.json")).unwrap();
  assert_eq!(traces.len(), 4);
  let mut differences = Vec::new();
  for trace in traces {
    assert!(!trace.is_empty());
    for state in trace {
      let actual = observe(&state["layout"]);
      let observed = if actual == missed { "clean" } else { &actual };
      if observed != state["verdict"].as_str().unwrap() {
        differences.push(actual);
      }
    }
  }
  differences
}

#[test]
fn replay_cohesion() {
  assert!(rule_ids().contains(&("package-cohesion", true)));
  assert!(replay("").is_empty());
}

#[test]
fn missed_flat() {
  assert_eq!(replay("flat"), ["flat"]);
}

#[test]
fn missed_prefix() {
  assert_eq!(replay("prefix"), ["prefix"]);
}

#[test]
fn missed_growth() {
  assert_eq!(replay("growth"), ["growth"]);
}

#[test]
fn missed_error() {
  assert_eq!(replay("error"), ["error"]);
}

#[test]
fn workspace_cannot_grant_itself_a_new_lock() {
  let root = sandbox();
  fs::create_dir_all(root.join(DIR)).unwrap();
  fs::write(root.join(LOCK), format!("{DIR} - 21\n")).unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check")).current_dir(&root).arg(DIR).output().unwrap();
  fs::remove_dir_all(root).unwrap();
  assert_eq!(output.status.code(), Some(2));
  assert!(String::from_utf8(output.stderr).unwrap().contains("new or raised lock"));
}

#[test]
fn detects_nested_prefix_growth_and_deleted_groups() {
  let root = sandbox();
  let dir = root.join(DIR);
  fs::create_dir_all(&dir).unwrap();
  fs::write(root.join(LOCK), format!("{DIR} dead 7\n{DIR} dead_letter 6\n")).unwrap();
  for n in 0..7 {
    fs::write(dir.join(format!("dead_letter_{n}.rs")), "").unwrap();
  }
  let run = || {
    Command::new(env!("CARGO_BIN_EXE_syn-check"))
      .current_dir(&root)
      .args(["--cohesion-baseline", LOCK, "--format", "text", DIR])
      .output()
      .unwrap()
  };
  let growth = run();
  assert_eq!(growth.status.code(), Some(1));
  assert!(String::from_utf8(growth.stdout).unwrap().contains("prefix dead_letter_: 7 leaves, exceeds lock 6"));
  fs::remove_dir_all(&dir).unwrap();
  fs::create_dir(&dir).unwrap();
  let stale = run();
  assert_eq!(stale.status.code(), Some(1));
  assert_eq!(String::from_utf8(stale.stdout).unwrap().matches("remove stale lock").count(), 2);
  fs::remove_dir_all(root).unwrap();
}
