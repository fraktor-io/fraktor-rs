// SPDX-License-Identifier: Apache-2.0
//! Run the actual registry reader and control checks for every state of the Quint trace.
use std::{fs, path::Path};

use serde_json::{json, Value};
use tempfile::tempdir;
use workflow_verify::xtask_cli;

#[derive(Debug, PartialEq)]
struct Divergence {
  step:     usize,
  action:   String,
  expected: String,
  actual:   String,
}

fn observe(root: &Path, controls: &Value) -> &'static str {
  let positive = json!({"role":"positive", "spec":"x.qnt", "negative_controls":controls});
  fs::write(root.join("mbt-replays/positive.json"), positive.to_string()).unwrap();
  let output = xtask_cli().arg("mbt-negative").arg(root).output().unwrap();
  let err = String::from_utf8(output.stderr).unwrap();
  match output.status.code() {
    | Some(0) if err.is_empty() && output.stdout == b"ok\n" => "ok",
    | Some(1) if err.starts_with("[MISSING_NEGATIVE_CONTROL] mbt-replays/positive.json: ") => {
      "MISSING_NEGATIVE_CONTROL"
    },
    | Some(1) if err.starts_with("[INVALID_NEGATIVE_CONTROL_REF] mbt-replays/positive.json: ") => {
      "INVALID_NEGATIVE_CONTROL_REF"
    },
    | code => panic!("unexpected mbt-negative exit {code:?} for {controls}: {err}"),
  }
}

fn replay(raw: &str) -> Result<(), Divergence> {
  let root = tempdir().unwrap();
  let registry = root.path().join("mbt-replays");
  fs::create_dir(&registry).unwrap();
  for (id, spec) in [("negative", "x.qnt"), ("another", "x.qnt"), ("foreign", "other.qnt")] {
    let entry = json!({"role":"negative", "spec":spec, "source":"control.rs", "test":"rejects"});
    fs::write(registry.join(format!("{id}.json")), entry.to_string()).unwrap();
  }
  fs::write(root.path().join("control.rs"), "fn rejects() { assert_eq!(replay(), Err(3)); }").unwrap();
  let trace: Value = serde_json::from_str(raw).unwrap();
  let states = trace["linksTest"].as_array().unwrap();
  assert_eq!(states.len(), 7);
  for (step, state) in states.iter().enumerate() {
    let expected = state["result"].as_str().unwrap();
    let actual = observe(root.path(), &state["controls"]);
    if actual != expected {
      let action = state["action"].as_str().unwrap().to_owned();
      return Err(Divergence { step, action, expected: expected.to_owned(), actual: actual.to_owned() });
    }
  }
  Ok(())
}

#[test]
fn replays_control_links() {
  assert_eq!(replay(include_str!("mbt_control_links_traces.json")), Ok(()));
}

#[test]
fn rejects_foreign_control() {
  let divergence = Divergence {
    step:     5,
    action:   r#"register(["negative", "foreign"])"#.into(),
    expected: "ok".into(),
    actual:   "INVALID_NEGATIVE_CONTROL_REF".into(),
  };
  assert_eq!(replay(include_str!("mbt_control_links_foreign_traces.json")), Err(divergence));
}

#[test]
fn rejects_empty_controls() {
  let divergence = Divergence {
    step:     2,
    action:   "register([])".into(),
    expected: "ok".into(),
    actual:   "MISSING_NEGATIVE_CONTROL".into(),
  };
  assert_eq!(replay(include_str!("mbt_control_links_empty_traces.json")), Err(divergence));
}
