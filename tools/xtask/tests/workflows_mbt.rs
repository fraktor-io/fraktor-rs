// SPDX-License-Identifier: Apache-2.0

use serde_json::{json, Value};
use workflow_verify::observe;

type Mismatch = (usize, Option<Value>, Option<Value>);

fn replay(workflow: &str, fault: &str) -> Result<(), Mismatch> {
  let traces: Value = serde_json::from_str(include_str!("workflows.json")).unwrap();
  let trace = &traces[workflow];
  let expected = trace["expected"].as_array().unwrap();
  assert!(!expected.is_empty());
  let actual = observe(workflow, &trace["inputs"], fault);
  for index in 0..expected.len().max(actual.len()) {
    if expected.get(index) != actual.get(index) {
      return Err((index, expected.get(index).cloned(), actual.get(index).cloned()));
    }
  }
  Ok(())
}

#[test]
fn release_path_replays() {
  assert_eq!(replay("release_path", ""), Ok(()));
}

#[test]
fn release_path_rejects_republish_confirmed() {
  assert_eq!(
    replay("release_path", "republish_confirmed"),
    Err((3, Some(json!(["right", "Confirmed"])), Some(json!(["left", "Published"]))))
  );
}
