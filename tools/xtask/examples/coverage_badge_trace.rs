// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

use serde_json::{json, Value};

const STEPS: usize = 24;

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let trace = env::temp_dir().join(format!("coverage-badge-{}.itf", id()));
  let status = Command::new("quint")
    .current_dir(root)
    .args([
      "run",
      "specs/coverage_badge.qnt",
      "--step=replay",
      "--invariant=safe",
      &format!("--max-steps={STEPS}"),
      "--max-samples=1",
      "--seed=1",
      "--verbosity=0",
      "--out-itf",
    ])
    .arg(&trace)
    .status()
    .unwrap();
  assert!(status.success());
  let itf: Value = serde_json::from_slice(&fs::read(&trace).unwrap()).unwrap();
  fs::remove_file(trace).unwrap();
  let int = |v: &Value| -> i64 { v["#bigint"].as_str().unwrap().parse().unwrap() };
  let states: Vec<Value> = itf["states"]
    .as_array()
    .unwrap()
    .iter()
    .skip(1)
    .map(|s| {
      json!({
        "kind": s["lastKind"],
        "lf": int(&s["lastLf"]),
        "lh": int(&s["lastLh"]),
        "exit": int(&s["lastExit"]),
        "written": s["lastWritten"],
        "tenths": int(&s["lastTenths"]),
        "color": s["lastColor"]
      })
    })
    .collect();
  assert_eq!(states.len(), STEPS);
  let text = format!("{}\n", serde_json::to_string(&states).unwrap());
  let dest = root.join("tests/coverage_badge.json");
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(dest).unwrap(), text);
  } else {
    fs::write(dest, text).unwrap();
  }
}
