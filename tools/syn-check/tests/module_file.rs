// SPDX-License-Identifier: Apache-2.0
//! Replays `specs/module_file.qnt` through the CLI (#1808). Each state is a crate whose
//! `#[cfg(test)]` declaration loads `host.rs` by name or by `#[path]`, and `host.rs` declares
//! `mod leaf;` with or without its own `#[path]`. Both candidate leaves hold `use std`; the one the
//! declaration reads is exempt and the other is reported.
use std::{
  env, fs,
  process::Command,
  sync::atomic::{AtomicUsize, Ordering},
};

use serde_json::Value;
use syn_check::rule_ids;

const RULE: &str = "cfg-std-forbid";

/// A model of where `mod leaf;` reads from. The negative controls are broken models.
#[derive(Clone, Copy, PartialEq)]
enum Model {
  Faithful,
  PathLoadedReadsSubdir,
  PathReadsSubdir,
}

impl Model {
  fn reads_own_dir(self, loaded: &str, has_path: bool) -> bool {
    match self {
      | Self::Faithful => has_path || loaded != "byName",
      | Self::PathLoadedReadsSubdir => has_path,
      | Self::PathReadsSubdir => loaded != "byName",
    }
  }
}

/// Whether the CLI exempts the leaf in the host's own directory, after checking that exactly one of
/// the two candidate leaves is exempt.
fn observe(loaded: &str, has_path: bool) -> bool {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root =
    env::temp_dir().join(format!("module-file-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  let src = root.join("crates/pkg/src");
  let host_dir = if loaded == "byName" { "kernel" } else { "kernel/moved" };
  fs::create_dir_all(src.join(host_dir).join("host")).unwrap();
  fs::write(src.join("lib.rs"), "pub mod kernel;\n").unwrap();
  let declaration = if loaded == "byName" { "" } else { "#[path = \"kernel/moved/host.rs\"]\n" };
  fs::write(src.join("kernel.rs"), format!("#[cfg(test)]\n{declaration}mod host;\n")).unwrap();
  let item = if has_path { "#[path = \"leaf.rs\"]\nmod leaf;\n" } else { "mod leaf;\n" };
  fs::write(src.join(host_dir).join("host.rs"), item).unwrap();
  let own = format!("crates/pkg/src/{host_dir}/leaf.rs");
  let sub = format!("crates/pkg/src/{host_dir}/host/leaf.rs");
  for leaf in [&own, &sub] {
    fs::write(root.join(leaf), "use std::time::Duration;\n").unwrap();
  }
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&root)
    .args(["--format", "json", "--rules", RULE, "crates/pkg"])
    .output()
    .unwrap();
  fs::remove_dir_all(&root).unwrap();
  let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{output:?}"));
  assert_eq!(report["summary"]["parse_failures"], 0, "{report}");
  let reported: Vec<String> = report["violations"]
    .as_array()
    .unwrap()
    .iter()
    .map(|finding| finding["path"].as_str().unwrap().replace('\\', "/"))
    .collect();
  assert_eq!(reported.len(), 1, "exactly one candidate leaf is loaded: {reported:?}");
  reported[0] == sub
}

/// Whether the CLI treats a file whose `mod` items are gated as `gated` as test-only. For a
/// crate root the file is `lib.rs`, declared again from `kernel.rs`, and the observed file is
/// `kernel.rs`, which only `lib.rs` declares, so it is test-only exactly when `lib.rs` is.
fn observe_verdict(root: bool, gated: &[bool]) -> bool {
  static NEXT: AtomicUsize = AtomicUsize::new(0);
  let root_dir =
    env::temp_dir().join(format!("module-verdict-{}-{}", std::process::id(), NEXT.fetch_add(1, Ordering::Relaxed)));
  let src = root_dir.join("crates/pkg/src");
  fs::create_dir_all(src.join("kernel/inner")).unwrap();
  fs::write(src.join("lib.rs"), "pub mod kernel;\n").unwrap();
  let (target, mut kernel) = if root {
    ("crates/pkg/src/kernel.rs", "use std::time::Duration;\n".to_string())
  } else {
    fs::write(src.join("kernel/inner/leaf.rs"), "use std::time::Duration;\n").unwrap();
    ("crates/pkg/src/kernel/inner/leaf.rs", String::new())
  };
  let loads = if root { "lib.rs" } else { "kernel/inner/leaf.rs" };
  for (index, gate) in gated.iter().enumerate() {
    let cfg = if *gate { "#[cfg(test)]\n" } else { "" };
    kernel.push_str(&format!("{cfg}#[path = \"{loads}\"]\nmod declared{index};\n"));
  }
  fs::write(src.join("kernel.rs"), kernel).unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_syn-check"))
    .current_dir(&root_dir)
    .args(["--format", "json", "--rules", RULE, "crates/pkg"])
    .output()
    .unwrap();
  fs::remove_dir_all(&root_dir).unwrap();
  let report: Value = serde_json::from_slice(&output.stdout).unwrap_or_else(|_| panic!("{output:?}"));
  let findings = report["violations"].as_array().unwrap();
  assert!(findings.iter().all(|finding| finding["path"].as_str().unwrap().replace('\\', "/") == target), "{report}");
  findings.is_empty()
}

/// The steps where the CLI disagrees with `model`. The faithful model must also agree with the
/// trace, which Quint produced.
fn replay(model: Model) -> Vec<(usize, &'static str)> {
  assert!(rule_ids().contains(&(RULE, true)));
  let traces: Vec<Vec<Value>> = serde_json::from_str(include_str!("module_file_traces.json")).unwrap();
  assert_eq!(traces.iter().map(Vec::len).collect::<Vec<_>>(), vec![5, 6]);
  let mut differences = Vec::new();
  for (step, state) in traces.iter().flatten().enumerate() {
    if state["kind"] == "verdict" {
      let root = state["crateRoot"].as_bool().unwrap();
      let gated: Vec<bool> = state["gated"].as_array().unwrap().iter().map(|gate| gate.as_bool().unwrap()).collect();
      if Value::Bool(observe_verdict(root, &gated)) != state["testOnly"] {
        differences.push((step, "testOnly"));
      }
      continue;
    }
    let loaded = state["loaded"].as_str().unwrap();
    let has_path = state["hasPath"].as_bool().unwrap();
    assert_eq!(Value::Bool(Model::Faithful.reads_own_dir(loaded, has_path)), state["readsOwnDir"], "step {step}");
    if observe(loaded, has_path) != model.reads_own_dir(loaded, has_path) {
      differences.push((step, "readsOwnDir"));
    }
  }
  differences
}

#[test]
fn replay_module_file() {
  assert_eq!(replay(Model::Faithful), vec![]);
}

#[test]
fn catches_path_loaded_file_read_as_named() {
  assert_eq!(replay(Model::PathLoadedReadsSubdir), vec![(2, "readsOwnDir")]);
}

#[test]
fn catches_path_read_from_the_named_directory() {
  assert_eq!(replay(Model::PathReadsSubdir), vec![(1, "readsOwnDir")]);
}
