// SPDX-License-Identifier: Apache-2.0
//! Convert Quint test ITF files into deterministic traces without timestamps.
use std::{env, error::Error, fs};

use serde_json::Value;

fn main() -> Result<(), Box<dyn Error>> {
  let mut traces = Vec::new();
  for path in env::args().skip(1) {
    let mut itf: Value = serde_json::from_slice(&fs::read(path)?)?;
    let states = itf["states"].as_array_mut().ok_or("missing states")?;
    for state in states.iter_mut() {
      state.as_object_mut().ok_or("invalid state")?.remove("#meta");
      for field in ["cap", "prefixCap", "grouped", "leaves"] {
        let number = &mut state["layout"][field];
        *number = number["#bigint"].as_str().ok_or("invalid number")?.parse::<u32>()?.into();
      }
    }
    traces.push(states.clone());
  }
  if traces.is_empty() {
    return Err("no traces supplied".into());
  }
  println!("{}", serde_json::to_string_pretty(&traces)?);
  Ok(())
}
