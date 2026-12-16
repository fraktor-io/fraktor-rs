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
fn merge_line_replays() {
  assert_eq!(replay("merge_line", ""), Ok(()));
}

#[test]
fn merge_line_rejects_ignore_hold() {
  assert_eq!(replay("merge_line", "ignore_hold"), Err((9, Some(json!([true, false])), Some(json!([true, true])))));
}

#[test]
fn review_gate_replays() {
  assert_eq!(replay("review_gate", ""), Ok(()));
}

#[test]
fn review_gate_rejects_extend_grace() {
  assert_eq!(
    replay("review_gate", "extend_grace"),
    Err((1, Some(json!(["ready", true])), Some(json!(["wait", false]))))
  );
}

#[test]
fn review_scan_replays() {
  assert_eq!(replay("review_scan", ""), Ok(()));
}

#[test]
fn review_scan_rejects_stale_confirmation() {
  assert_eq!(replay("review_scan", "stale_confirmation"), Err((0, Some(json!(false)), Some(json!(true)))));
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
