// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

use serde_json::Value;

pub(super) fn fixture(spec: &str, rows: usize, project: fn(&Value) -> Value) {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let trace = env::temp_dir().join(format!("{spec}-{}.itf.json", id()));
  let status = Command::new("quint")
    .current_dir(root)
    .arg("run")
    .arg(format!("specs/{spec}.qnt"))
    .arg("--invariant=safe")
    .arg(format!("--max-steps={}", rows - 1))
    .args(["--max-samples=1", "--seed=1", "--verbosity=0", "--out-itf"])
    .arg(&trace)
    .status()
    .unwrap();
  assert!(status.success());
  let itf: Value = serde_json::from_slice(&fs::read(&trace).unwrap()).unwrap();
  fs::remove_file(trace).unwrap();
  let states: Vec<Value> = itf["states"].as_array().unwrap().iter().map(project).collect();
  assert_eq!(states.len(), rows);
  let text = format!("{}\n", serde_json::to_string(&states).unwrap());
  let dest = root.join(format!("tests/{spec}.json"));
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(dest).unwrap(), text);
  } else {
    fs::write(dest, text).unwrap();
  }
}
