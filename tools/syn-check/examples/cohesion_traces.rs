// SPDX-License-Identifier: Apache-2.0
//! Convert Quint test ITF files into deterministic traces without timestamps.
use std::{env, fs};

use serde_json::Value;

fn main() {
  let mut traces = Vec::new();
  for path in env::args().skip(1) {
    let mut itf: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    let states = itf["states"].as_array_mut().unwrap();
    for state in states.iter_mut() {
      state.as_object_mut().unwrap().remove("#meta");
      for field in ["cap", "grouped", "leaves"] {
        let number = &mut state["layout"][field];
        *number = number["#bigint"].as_str().unwrap().parse::<u32>().unwrap().into();
      }
    }
    traces.push(states.clone());
  }
  assert!(!traces.is_empty());
  println!("{}", serde_json::to_string_pretty(&traces).unwrap());
}
