// SPDX-License-Identifier: Apache-2.0
//! Replay every state of `specs/cohesion_head.qnt` through the production CLI.
//!
//! Each state becomes the `src` of a package with the group's members, unrelated fillers, and
//! the head the state names: `foo.rs` alone or next to `foo/`, `mod.rs`, the crate root `lib.rs`,
//! or `tests.rs`. The group is named after the head, so each head kind heads its own group.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::Command,
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::{Value, json};
use syn_check::rule_ids;

const PACKAGE: &str = "crates/sample";
const DIR: &str = "crates/sample/src";

/// How a defective checker would see a state, applied to the files written for it.
#[derive(Clone, Copy, PartialEq)]
enum View {
  Faithful,
  /// A checker that never counts a head.
  HeadsDropped,
  /// A checker that counts a leaf head but not a module root.
  ModuleRootHeadsDropped,
  /// A checker that lets `mod.rs`, a crate root or a test file join a group: one more member.
  NonCandidatesJoin,
  /// A checker that counts a joined module-root head in the flat count: one more filler.
  HeadInFlat,
}

/// The group name and the head file of a head kind.
fn group_and_head(kind: &str) -> (&'static str, Option<&'static str>) {
  match kind {
    | "none" => ("foo", None),
    | "leaf" | "moduleRoot" => ("foo", Some("foo.rs")),
    | "mod" => ("mod", Some("mod.rs")),
    | "crateRoot" => ("lib", Some("lib.rs")),
    | "test" => ("tests", Some("tests.rs")),
    | other => panic!("unknown head kind {other}"),
  }
}

fn sandbox() -> PathBuf {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root =
    env::temp_dir().join(format!("cohesion-head-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  fs::create_dir_all(&root).unwrap();
  root
}

fn write_state(root: &Path, state: &Value, view: View) {
  let dir = root.join(DIR);
  fs::create_dir_all(&dir).unwrap();
  fs::write(root.join(PACKAGE).join("Cargo.toml"), "[package]\nname = \"sample\"\n").unwrap();
  let kind = state["headKind"].as_str().unwrap();
  let members = state["members"].as_u64().unwrap();
  let (group, head) = group_and_head(kind);
  let mut names: Vec<String> = (0..members).map(|i| format!("{group}_m{i}.rs")).collect();
  let mut fillers = state["fillers"].as_u64().unwrap();
  match view {
    | View::NonCandidatesJoin if matches!(kind, "mod" | "crateRoot" | "test") => names.push(format!("{group}_head.rs")),
    | View::HeadInFlat if kind == "moduleRoot" && members > 0 => fillers += 1,
    | _ => {},
  }
  names.extend((0..fillers).map(|i| format!("z{i}.rs")));
  let dropped = match view {
    | View::HeadsDropped => matches!(kind, "leaf" | "moduleRoot"),
    | View::ModuleRootHeadsDropped => kind == "moduleRoot",
    | _ => false,
  };
  if let Some(head) = head.filter(|_| !dropped) {
    names.push(head.to_string());
  }
  if kind == "moduleRoot" {
    fs::create_dir(dir.join("foo")).unwrap();
  }
  for name in names {
    fs::write(dir.join(name), "").unwrap();
  }
}

/// Violations reported for the state's directory under `rows`, as the lock judging the scan.
fn scan(root: &Path, rows: &str) -> Vec<String> {
  fs::write(root.join("own.lock"), rows).unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(root)
    .args(["--rules", "package-cohesion", "--cohesion-baseline", "own.lock", DIR])
    .output()
    .unwrap();
  let report: Value =
    serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&output.stderr)));
  let violations = report["violations"].as_array().unwrap();
  assert_eq!(output.status.code(), Some(i32::from(!violations.is_empty())));
  violations
    .iter()
    .map(|v| {
      assert_eq!(v["path"].as_str().unwrap().replace('\\', "/"), DIR, "{v}");
      v["message"].as_str().unwrap().to_string()
    })
    .collect()
}

/// The verdicts without a lock, and the exact group size. A lock row of 6 reports every other
/// size as stale or grown, so silence about the group means exactly 6.
fn observe(state: &Value, view: View) -> Value {
  let root = sandbox();
  write_state(&root, state, view);
  let (group, _) = group_and_head(state["headKind"].as_str().unwrap());
  let prefix = format!("prefix {group}_: ");
  let mut seen = json!({"verdict": "clean", "headNamed": null, "flatVerdict": "clean"});
  for message in scan(&root, "") {
    if message.starts_with("flat: ") {
      seen["flatVerdict"] = json!("overflow");
      continue;
    }
    let rest = message.strip_prefix(&prefix).unwrap_or_else(|| panic!("{message}"));
    seen["verdict"] = json!("overflow");
    seen["headNamed"] = json!(rest.contains(&format!("and the head {group}.rs")));
  }
  let size = scan(&root, &format!("{DIR} {group} 6\n"))
    .iter()
    .find_map(|message| message.strip_prefix(&prefix)?.split(' ').next()?.parse::<u64>().ok())
    .unwrap_or(6);
  seen["size"] = json!(size);
  fs::remove_dir_all(&root).unwrap();
  seen
}

/// The model's verdicts and group size. On a prefix overflow, whether the message names a joined
/// head.
fn expected(state: &Value) -> Value {
  let joined = state["groupSize"].as_u64() > state["members"].as_u64();
  json!({
    "verdict": state["verdict"],
    "size": state["groupSize"],
    "headNamed": if state["verdict"] == "overflow" { json!(joined) } else { Value::Null },
    "flatVerdict": state["flatVerdict"],
  })
}

/// The first state whose observation differs: trace, step, event, and the fields that differ.
fn replay(view: View) -> Option<(usize, usize, String, Vec<String>)> {
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("cohesion_head_traces.json")).unwrap();
  assert_eq!(traces.len(), 10);
  for (index, trace) in traces.iter().enumerate() {
    assert!(!trace.is_empty());
    for (step, state) in trace.iter().enumerate() {
      let (want, got) = (expected(state), observe(state, view));
      let fields: Vec<String> =
        want.as_object().unwrap().keys().filter(|key| want[key.as_str()] != got[key.as_str()]).cloned().collect();
      if !fields.is_empty() {
        return Some((index, step, state["event"].as_str().unwrap().to_string(), fields));
      }
    }
  }
  None
}

fn named(fields: &[&str]) -> Vec<String> {
  fields.iter().map(|field| field.to_string()).collect()
}

#[test]
fn replay_cohesion_head() {
  assert!(rule_ids().contains(&("package-cohesion", true)));
  assert_eq!(replay(View::Faithful), None);
}

#[test]
fn drops_heads() {
  assert_eq!(replay(View::HeadsDropped), Some((0, 1, "setHead".into(), named(&["size"]))));
}

#[test]
fn drops_module_root_heads() {
  assert_eq!(replay(View::ModuleRootHeadsDropped), Some((1, 1, "setHead".into(), named(&["size"]))));
}

#[test]
fn joins_non_candidate_heads() {
  assert_eq!(replay(View::NonCandidatesJoin), Some((5, 2, "setHead".into(), named(&["headNamed", "size", "verdict"]))));
}

#[test]
fn counts_joined_head_in_flat() {
  assert_eq!(replay(View::HeadInFlat), Some((8, 2, "fill".into(), named(&["flatVerdict"]))));
}
