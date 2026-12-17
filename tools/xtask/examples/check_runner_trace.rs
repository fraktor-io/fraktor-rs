// SPDX-License-Identifier: Apache-2.0
use serde_json::Value;
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let trace = env::temp_dir().join(format!("runner-{}.itf", id()));
  let status = Command::new("quint")
    .current_dir(root)
    .args([
      "run",
      "specs/check_runner.qnt",
      "--step=replay",
      "--invariant=safe",
      "--max-steps=43",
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
  let states: Vec<_> = itf["states"].as_array().unwrap().iter().map(|s| (&s["notification"], &s["phase"])).collect();
  assert_eq!(states.len(), 44);
  let text = format!("{}\n", serde_json::to_string(&states).unwrap());
  let dest = root.join("tests/check_runner.json");
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(dest).unwrap(), text)
  } else {
    fs::write(dest, text).unwrap()
  }
}
