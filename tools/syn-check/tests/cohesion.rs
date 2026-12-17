// SPDX-License-Identifier: Apache-2.0
//! Replay every Quint state through the production CLI, using a standalone lock file.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::Command,
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::{Value, json};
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

fn observe(layout: &Value) -> Value {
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
  let mut locks = String::new();
  for (key, group) in [("cap", "-"), ("prefixCap", "fsm")] {
    let cap = layout[key].as_u64().unwrap();
    if cap > 0 {
      locks.push_str(&format!("{DIR} {group} {cap}\n"));
    }
  }
  if layout["broken"] == true {
    locks = "bad lock".into();
  }
  fs::write(root.join(LOCK), locks).unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&root)
    .args(["--rules", "package-cohesion", "--cohesion-baseline", LOCK, DIR])
    .output()
    .unwrap();
  fs::remove_dir_all(root).unwrap();
  if output.status.code() == Some(2) {
    assert!(String::from_utf8(output.stderr).unwrap().contains("invalid or duplicate lock"));
    return json!({"flat":"error","prefix":"error"});
  }
  let report: Value = serde_json::from_slice(&output.stdout).unwrap();
  assert_eq!(report["summary"]["parse_failures"], 0);
  let violations = report["violations"].as_array().unwrap();
  assert_eq!(output.status.code(), Some(i32::from(!violations.is_empty())));
  let mut result = json!({"flat":"clean","prefix":"clean"});
  for v in violations {
    assert_eq!(v["path"].as_str().unwrap().replace('\\', "/"), DIR);
    let msg = v["message"].as_str().unwrap();
    let key = if msg.starts_with("prefix fsm_") {
      "prefix"
    } else {
      assert!(msg.starts_with("flat:"));
      "flat"
    };
    assert_eq!(result[key], "clean");
    let (_, kind) =
      [("lower lock", "tighten"), ("remove stale", "stale"), ("exceeds lock", "growth"), ("limit ", "overflow")]
        .into_iter()
        .find(|(s, _)| msg.contains(s))
        .unwrap();
    result[key] = json!(kind);
  }
  result
}

// Mutate the input model before constructing files. The CLI observation stays intact.
fn replay(mutate: fn(&mut Value)) -> Option<Value> {
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("cohesion_traces.json")).unwrap();
  assert_eq!(traces.len(), 6);
  for (index, trace) in traces.iter().enumerate() {
    assert!(!trace.is_empty());
    for (step, state) in trace.iter().enumerate() {
      let mut input = state["layout"].clone();
      mutate(&mut input);
      let observed = observe(&input);
      if observed != state["verdict"] {
        return Some(json!([index, step, state["event"], state["layout"], state["verdict"], observed]));
      }
    }
  }
  None
}

#[test]
fn replay_cohesion() {
  assert!(rule_ids().contains(&("package-cohesion", true)));
  assert_eq!(replay(|_| {}), None);
}

fn divergence(trace: usize, step: usize, event: &str, layout: Value, flat: &str, prefix: &str) -> Option<Value> {
  Some(json!([trace,step,event,layout,{"flat":flat,"prefix":prefix},{"flat":"clean","prefix":"clean"}]))
}

#[test]
fn missed_flat() {
  let diff = replay(|d| {
    if d["cap"] == 0 && d["leaves"] == 21 {
      d["leaves"] = json!(20)
    }
  });
  assert_eq!(
    diff,
    divergence(
      4,
      5,
      "grow",
      json!({"cap":0,"prefixCap":0,"leaves":21,"grouped":5,"broken":false}),
      "overflow",
      "clean"
    )
  );
}

#[test]
fn missed_prefix() {
  let diff = replay(|d| {
    if d["prefixCap"] == 0 && d["grouped"] == 6 {
      d["grouped"] = json!(5)
    }
  });
  assert_eq!(
    diff,
    divergence(
      3,
      1,
      "cluster",
      json!({"cap":22,"prefixCap":0,"leaves":22,"grouped":6,"broken":false}),
      "clean",
      "overflow"
    )
  );
}

#[test]
fn missed_growth() {
  let diff = replay(|d| {
    if d["leaves"] == 23 {
      d["cap"] = json!(23)
    }
  });
  assert_eq!(
    diff,
    divergence(1, 1, "grow", json!({"cap":22,"prefixCap":0,"leaves":23,"grouped":5,"broken":false}), "growth", "clean")
  );
}

#[test]
fn missed_error() {
  let diff = replay(|d| d["broken"] = json!(false));
  assert_eq!(
    diff,
    divergence(
      0,
      1,
      "corrupt",
      json!({"cap":22,"prefixCap":0,"leaves":22,"grouped":5,"broken":true}),
      "error",
      "error"
    )
  );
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

#[test]
fn checkout_scopes() {
  let root = sandbox();
  let dir = root.join(DIR);
  fs::create_dir_all(&dir).unwrap();
  for i in 0..11 {
    fs::write(dir.join(format!("leaf{i}.rs")), "").unwrap();
  }
  let run = |paths: &[&str]| {
    Command::new(env!("CARGO_BIN_EXE_syn-check"))
      .current_dir(&root)
      .args(["--rules", "package-cohesion", "--cohesion-baseline", LOCK])
      .args(paths)
      .output()
      .unwrap()
      .status
      .code()
  };
  fs::write(root.join(LOCK), "").unwrap();
  assert_eq!(run(&[DIR, "./crates/sample/src"]), Some(0));
  fs::write(root.join(LOCK), format!("{DIR} dead 7")).unwrap();
  assert_eq!(run(&[root.to_str().unwrap()]), Some(1));
  assert_eq!(run(&["crates/sample/src/leaf0.rs"]), Some(0));
  fs::write(root.join(LOCK), "crates/gone/src - 21").unwrap();
  assert_eq!(run(&["crates/sample"]), Some(1));
  fs::create_dir_all(root.join("examples/examples")).unwrap();
  fs::write(root.join(LOCK), "examples/examples - 21").unwrap();
  assert_eq!(run(&["examples"]), Some(1));
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn external_workspace_uses_only_its_own_locks() {
  let root = sandbox();
  let outside = root.join("outside");
  let target = outside.join("crates/stub-clean");
  fs::create_dir_all(&target).unwrap();
  fs::write(outside.join("Cargo.toml"), "[workspace]\n").unwrap();
  fs::write(target.join("leaf.rs"), "").unwrap();
  let run = |cwd: &PathBuf, path: &PathBuf| {
    Command::new(env!("CARGO_BIN_EXE_syn-check"))
      .current_dir(cwd)
      .args(["--rules", "package-cohesion"])
      .arg(path)
      .output()
      .unwrap()
  };
  let clean = run(&outside, &target);
  assert!(clean.status.success(), "{}", String::from_utf8_lossy(&clean.stdout));
  fs::create_dir_all(root.join("crates/sample")).unwrap();
  let row = include_str!("../cohesion.lock").lines().find(|line| line.starts_with("crates/")).unwrap();
  fs::write(root.join(LOCK), row).unwrap();
  assert!(run(&root, &target).status.success());
  assert!(run(&root, &outside).status.success());
  for i in 0..20 {
    fs::write(target.join(format!("file{i}.rs")), "").unwrap();
  }
  let overflow = run(&root, &target);
  assert_eq!(overflow.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&overflow.stdout).contains("flat: 21 leaves"));
  for scope in [root.join("crates/sample"), root.join("crates"), root.clone()] {
    let stale = run(&outside, &scope);
    assert_eq!(stale.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&stale.stdout).contains("remove stale lock"));
  }
  fs::remove_dir_all(root).unwrap();
}

fn scan_tree(path: &Path) -> Value {
  let output =
    Command::new(env!("CARGO_BIN_EXE_syn-check")).args(["--rules", "package-cohesion"]).arg(path).output().unwrap();
  assert_ne!(output.status.code(), Some(2), "{}", String::from_utf8_lossy(&output.stderr));
  serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn checkout_parent_named_examples_keeps_nested_lock() {
  let root = sandbox();
  let project = root.join("outer/examples/project");
  fs::create_dir_all(project.join("tools/syn-check")).unwrap();
  fs::write(project.join(LOCK), "examples/examples - 21\n").unwrap();
  let dir = project.join("examples/examples");
  fs::create_dir_all(&dir).unwrap();
  for i in 0..21 {
    fs::write(dir.join(format!("leaf{i}.rs")), "").unwrap();
  }
  for scope in [project.join("examples"), dir.clone()] {
    let report = scan_tree(&scope);
    assert_eq!(report["clean"], true, "{report}");
  }
  fs::write(dir.join("extra.rs"), "").unwrap();
  assert_eq!(scan_tree(&dir)["violations"][0]["message"], "flat: 22 leaves, exceeds lock 21");
  fs::remove_dir_all(root).unwrap();
}

#[test]
fn checkout_tree_counts_distinct_directories_separately() {
  let root = sandbox();
  fs::write(root.join(LOCK), "").unwrap();
  let nested = root.join("outside").join(DIR);
  for dir in [root.join(DIR), nested.clone()] {
    fs::create_dir_all(&dir).unwrap();
    for i in 0..11 {
      fs::write(dir.join(format!("leaf{i}.rs")), "").unwrap();
    }
  }
  let report = scan_tree(&root);
  assert_eq!(report["clean"], true, "{report}");
  for i in 11..21 {
    fs::write(nested.join(format!("leaf{i}.rs")), "").unwrap();
  }
  let report = scan_tree(&root);
  assert_eq!(report["summary"]["violations"], 1);
  assert_eq!(report["violations"][0]["path"].as_str().unwrap().replace('\\', "/"), "outside/crates/sample/src");
  fs::remove_dir_all(root).unwrap();
}
