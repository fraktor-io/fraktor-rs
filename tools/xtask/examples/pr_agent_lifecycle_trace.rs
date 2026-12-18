// SPDX-License-Identifier: Apache-2.0
use serde_json::Value;
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let path = env::temp_dir().join(format!("pr-agent-{}.itf.json", id()));
  let status = Command::new("quint")
    .current_dir(root)
    .args(["run", "specs/pr_agent_lifecycle.qnt", "--max-samples=1", "--max-steps=11", "--invariant=safe", "--out-itf"])
    .arg(&path)
    .status()
    .unwrap();
  assert!(status.success());
  let mut trace: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
  fs::remove_file(path).unwrap();
  trace.as_object_mut().unwrap().remove("#meta");
  let file = root.join("xtask/tests/data/pr_agent_lifecycle.json");
  let data = serde_json::to_string(&trace).unwrap() + "\n";
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(file).unwrap(), data)
  } else {
    fs::write(file, data).unwrap()
  }
}
