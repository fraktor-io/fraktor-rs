// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let trace = env::temp_dir().join(format!("claude-review-keys-{}.itf.json", id()));
  let status = Command::new("quint")
    .current_dir(root)
    .args([
      "run",
      "specs/claude_review_keys.qnt",
      "--invariant=safe",
      "--max-steps=13",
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
    .map(|s| json!({"run": s["current"], "order": s["order"], "attempts": s["attempts"], "final": s["final"]}))
    .collect();
  assert_eq!(states.len(), 14);
  let text = format!("{}\n", serde_json::to_string(&states).unwrap());
  let dest = root.join("tests/claude_review_keys.json");
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(dest).unwrap(), text);
  } else {
    fs::write(dest, text).unwrap();
  }
}
