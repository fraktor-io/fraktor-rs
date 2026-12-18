// SPDX-License-Identifier: Apache-2.0
//! Convert Quint test ITF files into deterministic traces without timestamps.
use std::{env, error::Error, fs};

use serde_json::Value;

// Every integer of the spec fits in u32; ITF writes them as `{"#bigint": "<digits>"}`.
fn plain(value: &mut Value) -> Result<(), Box<dyn Error>> {
  if let Some(digits) = value.get("#bigint").and_then(Value::as_str) {
    *value = digits.parse::<u32>()?.into();
    return Ok(());
  }
  match value {
    | Value::Object(fields) => fields.values_mut().try_for_each(plain),
    | Value::Array(items) => items.iter_mut().try_for_each(plain),
    | _ => Ok(()),
  }
}

fn main() -> Result<(), Box<dyn Error>> {
  let mut traces = Vec::new();
  for path in env::args().skip(1) {
    let mut itf: Value = serde_json::from_slice(&fs::read(path)?)?;
    let states = itf["states"].as_array_mut().ok_or("missing states")?;
    for state in states.iter_mut() {
      state.as_object_mut().ok_or("invalid state")?.remove("#meta");
      plain(state)?;
    }
    traces.push(states.clone());
  }
  if traces.is_empty() {
    return Err("no traces supplied".into());
  }
  println!("{}", serde_json::to_string_pretty(&traces)?);
  Ok(())
}
