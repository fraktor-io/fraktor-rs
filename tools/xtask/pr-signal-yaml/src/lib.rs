// SPDX-License-Identifier: Apache-2.0
use serde_yaml_ng::Value;
use signal_policy_domain::signal_allowed;
use std::error::Error;

/// Validate workflow-level concurrency for named signals and review events.
pub fn validate(stem: &str, yaml: &[u8]) -> Result<(), Box<dyn Error>> {
  let doc: Value = serde_yaml_ng::from_slice(yaml)?;
  let named = stem.starts_with("pr-") && stem.ends_with("-signal");
  let review = |event: &str| matches!(event, "pull_request_review" | "pull_request_review_comment");
  let triggered = match &doc["on"] {
    | Value::String(event) => review(event),
    | Value::Sequence(events) => events.iter().filter_map(Value::as_str).any(review),
    | Value::Mapping(events) => events.keys().filter_map(Value::as_str).any(review),
    | _ => false,
  };
  let concurrency = &doc["concurrency"];
  let expected = format!("{stem}-${{{{ github.event.pull_request.number }}}}-${{{{ github.run_id }}}}");
  let isolated = concurrency["group"].as_str() == Some(expected.as_str());
  if !signal_allowed(named, triggered, concurrency["cancel-in-progress"].as_bool() != Some(false), isolated) {
    return Err(format!("require cancel-in-progress: false and group: {expected}").into());
  }
  Ok(())
}
