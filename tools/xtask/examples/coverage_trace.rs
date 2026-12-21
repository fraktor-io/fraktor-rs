// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::BTreeMap,
  env, fs,
  path::Path,
  process::{id, Command},
};

use serde_json::Value;

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let dir = env::temp_dir().join(format!("coverage-trace-{}", id()));
  fs::create_dir(&dir).unwrap();
  let status = Command::new("quint")
    .current_dir(root)
    .args(["run", "specs/coverage_pipeline.qnt", "--max-samples=128", "--n-traces=128", "--max-steps=5"])
    .args(["--seed=0x561", "--invariant=safe", "--out-itf"])
    .arg(dir.join("trace{seq}.itf.json"))
    .status()
    .unwrap();
  assert!(status.success());
  let mut traces = BTreeMap::new();
  for entry in fs::read_dir(&dir).unwrap() {
    let trace: Value = serde_json::from_slice(&fs::read(entry.unwrap().path()).unwrap()).unwrap();
    let states = trace["states"].as_array().unwrap();
    let rows: Vec<_> = states
      .iter()
      .map(|s| format!("[{}, {}, {}, {}]", s["phase"], s["complete"], s["checked"], s["published"]))
      .collect();
    traces.entry(states[0]["fault"].as_str().unwrap().to_owned()).or_insert(rows);
  }
  fs::remove_dir_all(dir).unwrap();
  assert_eq!(traces.len(), 13, "the seed must sample every fault");
  let body: Vec<_> = traces.iter().map(|(fault, rows)| format!("  \"{fault}\": [{}]", rows.join(", "))).collect();
  let data = format!("{{\n{}\n}}\n", body.join(",\n"));
  let file = root.join("xtask/tests/data/coverage.json");
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(file).unwrap(), data)
  } else {
    fs::write(file, data).unwrap()
  }
}
