// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

use serde_json::Value;

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let path = env::temp_dir().join(format!("fast-gate-execution-{}.itf.json", id()));
  let status = Command::new("quint")
    .current_dir(root)
    .args(["run", "specs/fast_gate_execution.qnt", "--init=start", "--max-samples=1", "--max-steps=4"])
    .args(["--invariant=safe", "--out-itf"])
    .arg(&path)
    .status()
    .unwrap();
  assert!(status.success());
  let mut trace: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
  fs::remove_file(path).unwrap();
  trace.as_object_mut().unwrap().remove("#meta");
  let file = root.join("tests/fast_gate_execution.json");
  let data = serde_json::to_string(&trace).unwrap() + "\n";
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(file).unwrap(), data)
  } else {
    fs::write(file, data).unwrap()
  }
}
