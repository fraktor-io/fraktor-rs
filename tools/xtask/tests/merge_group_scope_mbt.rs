// SPDX-License-Identifier: Apache-2.0
//! Real-path MBT replay and negative controls for `tools/xtask/specs/merge_group_scope.qnt` (#2070).
use std::{fs, path::Path};

use serde_json::{json, Value};
use workflow_verify::xtask_cli;

#[derive(Debug, PartialEq, Eq)]
struct Divergence {
  step:   usize,
  action: &'static str,
  field:  &'static str,
}

fn fixture_graph(dir: &Path) -> std::path::PathBuf {
  let graph_path = dir.join("graph.json");
  let graph = json!({
    "fraktor-port":   { "dir": "crates/fraktor-port",   "deps": [] },
    "fraktor-kernel": { "dir": "crates/fraktor-kernel", "deps": ["fraktor-port"] },
    "fraktor-actor":  { "dir": "crates/fraktor-actor",  "deps": ["fraktor-kernel"] },
    "fraktor-typed":  { "dir": "crates/fraktor-typed",  "deps": ["fraktor-actor"] }
  });
  fs::write(&graph_path, graph.to_string()).unwrap();
  graph_path
}

fn run_scope(graph_path: &Path, paths: Option<&str>) -> Value {
  let mut cmd = xtask_cli();
  cmd.args(["merge-group-scope", "--graph-json"]).arg(graph_path).arg("--json");
  if let Some(p) = paths {
    cmd.args(["--from-paths", p]);
  }
  let out = cmd.output().unwrap();
  assert!(out.status.success(), "xtask merge-group-scope failed: {}", String::from_utf8_lossy(&out.stderr));
  serde_json::from_slice(&out.stdout).unwrap()
}

fn replay(mutant: Option<(usize, &str)>) -> Result<(), Divergence> {
  let states: Vec<Value> = serde_json::from_str(include_str!("merge_group_scope.json")).unwrap();
  assert_eq!(states.len(), 6);
  let dir = tempfile::tempdir().unwrap();
  let graph = fixture_graph(dir.path());

  let inputs: [(&'static str, Option<&'static str>); 6] = [
    ("leaf_only", Some("crates/fraktor-typed/src/lib.rs")),
    ("kernel_transitive", Some("crates/fraktor-kernel/src/lib.rs")),
    ("port_transitive", Some("crates/fraktor-port/src/lib.rs")),
    ("global_trigger", Some("Cargo.toml,crates/fraktor-actor/src/lib.rs")),
    ("empty_diff", Some("")),
    ("unreadable_diff", None),
  ];

  for (step, (expected, (action, raw_paths))) in states.iter().zip(inputs).enumerate() {
    let effective_paths = match mutant {
      | Some((idx, "ignore_global_trigger")) if idx == step => Some("crates/fraktor-actor/src/lib.rs"),
      | Some((idx, "treat_empty_as_leaf")) if idx == step => Some("crates/fraktor-typed/src/lib.rs"),
      | Some((idx, "treat_unreadable_as_leaf")) if idx == step => Some("crates/fraktor-typed/src/lib.rs"),
      | _ => raw_paths,
    };
    let mut actual = run_scope(&graph, effective_paths);
    if mutant == Some((step, "drop_reverse_dep")) {
      if let Some(arr) = actual["packages"].as_array_mut() {
        arr.retain(|v| v != "fraktor-typed");
      }
    }
    if actual["mode"] != expected["mode"] {
      return Err(Divergence { step, action, field: "mode" });
    }
    let pkgs: Vec<&str> = actual["packages"].as_array().unwrap().iter().filter_map(Value::as_str).collect();
    for (pkg, field) in [
      ("fraktor-port", "port"),
      ("fraktor-kernel", "kernel"),
      ("fraktor-actor", "actor"),
      ("fraktor-typed", "typed"),
    ] {
      let has = pkgs.contains(&pkg);
      if has != expected[field].as_bool().unwrap() {
        return Err(Divergence { step, action, field });
      }
    }
  }
  Ok(())
}

#[test]
fn merge_group_scope_replays() {
  assert_eq!(replay(None), Ok(()));
}

#[test]
fn rejects_merge_group_scope_mutants() {
  assert_eq!(
    replay(Some((1, "drop_reverse_dep"))),
    Err(Divergence { step: 1, action: "kernel_transitive", field: "typed" }),
    "dropping transitive reverse dependent fraktor-typed must diverge on step 1 field typed"
  );
  assert_eq!(
    replay(Some((3, "ignore_global_trigger"))),
    Err(Divergence { step: 3, action: "global_trigger", field: "mode" }),
    "ignoring root Cargo.toml trigger must diverge on step 3 field mode"
  );
  assert_eq!(
    replay(Some((4, "treat_empty_as_leaf"))),
    Err(Divergence { step: 4, action: "empty_diff", field: "mode" }),
    "treating empty diff as selected must diverge on step 4 field mode"
  );
  assert_eq!(
    replay(Some((5, "treat_unreadable_as_leaf"))),
    Err(Divergence { step: 5, action: "unreadable_diff", field: "mode" }),
    "treating unreadable diff as selected must diverge on step 5 field mode"
  );
}
