// SPDX-License-Identifier: Apache-2.0

use serde_json::Value;
use workflow_verify::observe;

fn replay(workflow: &str, fault: &str) -> Result<(), usize> {
  let traces: Value = serde_json::from_str(include_str!("workflows.json")).unwrap();
  let trace = &traces[workflow];
  let expected = trace["expected"].as_array().unwrap();
  assert!(!expected.is_empty());
  let actual = observe(workflow, &trace["inputs"], fault);
  for (index, observation) in expected.iter().enumerate() {
    if actual.get(index) != Some(observation) {
      eprintln!("{workflow} step {index} expected {observation}, got {:?}", actual.get(index));
      return Err(index);
    }
  }
  if actual.len() != expected.len() {
    return Err(expected.len());
  }
  Ok(())
}

#[test]
fn merge_line_replays() {
  assert_eq!(replay("merge_line", ""), Ok(()));
}

#[test]
fn merge_line_rejects_ignore_hold() {
  assert_eq!(replay("merge_line", "ignore_hold"), Err(9));
}

#[test]
fn review_gate_replays() {
  assert_eq!(replay("review_gate", ""), Ok(()));
}

#[test]
fn review_gate_rejects_extend_grace() {
  assert_eq!(replay("review_gate", "extend_grace"), Err(1));
}

#[test]
fn review_scan_replays() {
  assert_eq!(replay("review_scan", ""), Ok(()));
}

#[test]
fn review_scan_rejects_stale_confirmation() {
  assert_eq!(replay("review_scan", "stale_confirmation"), Err(0));
}

#[test]
fn release_path_replays() {
  assert_eq!(replay("release_path", ""), Ok(()));
}

#[test]
fn release_path_rejects_republish_confirmed() {
  assert_eq!(replay("release_path", "republish_confirmed"), Err(3));
}
