// SPDX-License-Identifier: Apache-2.0

use anyhow::{anyhow, bail, Context, Result};
use itf::value::{Record, Value};
use quint_connect::Config;
use serde::Deserialize;

use super::StepView;

#[cfg(test)]
#[path = "itf_step_test.rs"]
mod tests;

/// Single step decoded from an ITF trace state, matching `quint-connect` extraction semantics.
#[derive(Clone, Debug, PartialEq)]
pub struct ItfStep {
  action_taken: String,
  nondet_picks: Record,
  state: Value,
}

impl ItfStep {
  /// Decodes one ITF state record according to `config` (either built-in `mbt::*` variables or a
  /// custom sum-type `nondet` path).
  ///
  /// # Errors
  ///
  /// Returns an error if required action, nondet-pick, or state fields are missing or malformed.
  pub fn from_record(state: Record, config: &Config) -> Result<Self> {
    if config.nondet.is_empty() {
      extract_from_mbt_vars(state, config.state)
    } else {
      extract_from_sum_type(state, config.nondet, config.state)
    }
  }

  /// Consumes this step and returns the extracted model state value for deserialization.
  #[must_use]
  pub fn into_state(self) -> Value {
    self.state
  }
}

impl StepView for ItfStep {
  fn action_taken(&self) -> &str {
    self.action_taken.as_str()
  }

  fn nondet_pick(&self, name: &str) -> Option<&Value> {
    self.nondet_picks.get(name)
  }
}

fn unwrap_quint_option(value: Value) -> Option<Value> {
  match value {
    | Value::Record(mut rec) => match rec.get("tag") {
      | Some(Value::String(tag)) if tag == "Some" => rec.remove("value"),
      | Some(Value::String(tag)) if tag == "None" => None,
      | _ => Some(Value::Record(rec)),
    },
    | other => Some(other),
  }
}

fn decode_nondet_record(record: Record) -> Record {
  let mut nondets = Record::new();
  for (key, value) in record {
    if let Some(unwrapped) = unwrap_quint_option(value) {
      nondets.insert(key, unwrapped);
    }
  }
  nondets
}

fn extract_from_mbt_vars(mut state: Record, state_path: &[&str]) -> Result<ItfStep> {
  let action_taken = state
    .remove("mbt::actionTaken")
    .ok_or_else(|| anyhow!("missing `mbt::actionTaken` variable in cached ITF trace"))
    .and_then(|value| String::deserialize(value).context("failed to decode `mbt::actionTaken`"))?;

  let nondet_value = state
    .remove("mbt::nondetPicks")
    .ok_or_else(|| anyhow!("missing `mbt::nondetPicks` variable in cached ITF trace"))?;
  let Value::Record(raw_picks) = nondet_value else {
    bail!("expected `mbt::nondetPicks` to be an ITF Record");
  };
  let nondet_picks = decode_nondet_record(raw_picks);
  let state = extract_value_in_path(state, state_path)?;
  Ok(ItfStep { action_taken, nondet_picks, state })
}

fn extract_from_sum_type(mut state: Record, sum_type_path: &[&str], state_path: &[&str]) -> Result<ItfStep> {
  let sum_type = find_record_in_path(&state, sum_type_path)?;
  let Some(Value::String(action_taken)) = sum_type.get("tag") else {
    bail!("expected sum type variant `tag` string at path {sum_type_path:?}");
  };
  let action_taken = action_taken.clone();
  let nondet_picks = match sum_type.get("value") {
    | Some(Value::Tuple(tuple)) if tuple.is_empty() => Record::new(),
    | Some(Value::Record(rec)) => decode_nondet_record(rec.clone()),
    | _ => bail!("expected sum type variant `value` to be a record or empty tuple at path {sum_type_path:?}"),
  };

  drop(state.remove("mbt::actionTaken"));
  drop(state.remove("mbt::nondetPicks"));

  let state = extract_value_in_path(state, state_path)?;
  Ok(ItfStep { action_taken, nondet_picks, state })
}

fn extract_value_in_path(state: Record, path: &[&str]) -> Result<Value> {
  let mut value = Value::Record(state);
  for segment in path {
    let Value::Record(mut rec) = value else {
      bail!("cannot read `{segment}` from non-record value in state path {path:?}");
    };
    value = rec.remove(segment).ok_or_else(|| anyhow!("cannot find `{segment}` in state path {path:?}"))?;
  }
  Ok(value)
}

fn find_record_in_path<'a>(state: &'a Record, path: &[&str]) -> Result<&'a Record> {
  let mut rec = state;
  for segment in path {
    let Some(Value::Record(next)) = rec.get(segment) else {
      bail!("cannot find record at `{segment}` in nondet path {path:?}");
    };
    rec = next;
  }
  Ok(rec)
}
