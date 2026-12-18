// SPDX-License-Identifier: Apache-2.0
//! Replay every state of `specs/cohesion_leaf.qnt` through the production CLI.
//!
//! Each state becomes a package below a sandbox: the package root, its `src`, a module directory
//! `src/inner`, `src/inner/src`, and `not_src` (the model's `other`), each with its ordinary
//! leaves, its crate roots, and the files that carry a crate-root name where Cargo does not treat
//! them as one.
use std::{
  env, fs,
  path::{Path, PathBuf},
  process::Command,
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::{Value, json};
use syn_check::rule_ids;

const PACKAGE: &str = "crates/pkg";
/// Each directory with its crate roots and with the crate-root names that are ordinary leaves
/// there.
const DIRS: [(&str, &str, &[&str], &[&str]); 5] = [
  ("pkg", PACKAGE, &["build.rs"], &["lib.rs", "main.rs"]),
  ("src", "crates/pkg/src", &["lib.rs", "main.rs"], &["build.rs"]),
  ("inner", "crates/pkg/src/inner", &[], &["lib.rs", "main.rs", "build.rs"]),
  ("deep", "crates/pkg/src/inner/src", &[], &["lib.rs", "main.rs", "build.rs"]),
  ("other", "crates/pkg/not_src", &[], &["lib.rs", "main.rs", "build.rs"]),
];

/// How a defective checker would see a state, applied to the files written for it.
#[derive(Clone, Copy, PartialEq)]
enum View {
  Faithful,
  /// A checker that counts crate roots: under a workspace manifest, even one with
  /// `[workspace.package]`, nothing is a crate root.
  NoManifest,
  /// A checker that exempts every file named like a crate root, wherever it sits.
  NameOnly,
}

fn sandbox() -> PathBuf {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root =
    env::temp_dir().join(format!("cohesion-leaf-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  fs::create_dir_all(&root).unwrap();
  root
}

fn write_state(root: &Path, state: &Value, view: View) {
  for (key, dir, exempt, named) in DIRS {
    let path = root.join(dir);
    fs::create_dir_all(&path).unwrap();
    for i in 0..state[key]["plain"].as_u64().unwrap() {
      fs::write(path.join(format!("leaf{i}.rs")), "").unwrap();
    }
    let count = |field: &str| state[key][field].as_u64().unwrap() as usize;
    let named = if view == View::NameOnly { &[][..] } else { &named[..count("named")] };
    for name in exempt[..count("exempt")].iter().chain(named) {
      fs::write(path.join(name), "").unwrap();
    }
  }
  let manifest = if view == View::NoManifest {
    "[workspace]\n[workspace.package]\nedition = \"2024\"\n"
  } else {
    "[package]\nname = \"pkg\"\n"
  };
  fs::write(root.join(PACKAGE).join("Cargo.toml"), manifest).unwrap();
}

fn observe(state: &Value, view: View) -> Value {
  let root = sandbox();
  write_state(&root, state, view);
  fs::write(root.join("own.lock"), "").unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&root)
    .args(["--rules", "package-cohesion", "--cohesion-baseline", "own.lock", PACKAGE])
    .output()
    .unwrap();
  fs::remove_dir_all(&root).unwrap();
  let report: Value =
    serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{}", String::from_utf8_lossy(&output.stderr)));
  let violations = report["violations"].as_array().unwrap();
  assert_eq!(output.status.code(), Some(i32::from(!violations.is_empty())));
  let mut seen = Value::Object(DIRS.iter().map(|(key, ..)| (format!("{key}Verdict"), json!("clean"))).collect());
  for v in violations {
    let path = v["path"].as_str().unwrap().replace('\\', "/");
    let (key, ..) = DIRS.iter().find(|(_, dir, ..)| *dir == path).unwrap_or_else(|| panic!("{v}"));
    let message = v["message"].as_str().unwrap();
    assert!(message.starts_with("flat: ") && message.contains(" leaves, limit 20,"), "{v}");
    seen[format!("{key}Verdict")] = json!("overflow");
  }
  seen
}

fn expected(state: &Value) -> Value {
  Value::Object(
    DIRS.iter().map(|(key, ..)| (format!("{key}Verdict"), state[format!("{key}Verdict")].clone())).collect(),
  )
}

/// The first state whose observation differs: trace, step, event, and the fields that differ.
fn replay(view: View) -> Option<(usize, usize, String, Vec<String>)> {
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("cohesion_leaf_traces.json")).unwrap();
  assert_eq!(traces.len(), 15);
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

#[test]
fn replay_cohesion_leaf() {
  assert!(rule_ids().contains(&("package-cohesion", true)));
  assert_eq!(replay(View::Faithful), None);
}

#[test]
fn counts_crate_roots() {
  assert_eq!(replay(View::NoManifest), Some((0, 0, "init".into(), vec!["pkgVerdict".into(), "srcVerdict".into()])));
}

#[test]
fn exempts_crate_root_names_anywhere() {
  assert_eq!(replay(View::NameOnly), Some((4, 1, "addNamed".into(), vec!["pkgVerdict".into()])));
}
