// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

use serde_json::{json, Value};

const STEPS: usize = 22;

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let trace = env::temp_dir().join(format!("gha-expr-{}.itf", id()));
  let status = Command::new("quint")
    .current_dir(root)
    .args([
      "run",
      "specs/gha_expr.qnt",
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
  let states: Vec<Value> = itf["states"]
    .as_array()
    .unwrap()
    .iter()
    .skip(1)
    .map(|s| {
      json!({
        "op": s["lastOp"],
        "left": s["lastLeft"],
        "right": s["lastRight"],
        "result": s["lastResult"],
        "truthy": s["lastTruthy"]
      })
    })
    .collect();
  assert_eq!(states.len(), STEPS);
  let text = format!("{}\n", serde_json::to_string(&states).unwrap());
  let dest = root.join("tests/gha_expr.json");
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(dest).unwrap(), text);
  } else {
    fs::write(dest, text).unwrap();
  }
}
