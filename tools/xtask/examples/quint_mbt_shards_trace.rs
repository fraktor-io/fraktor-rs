// SPDX-License-Identifier: Apache-2.0
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

use serde_json::{json, Value};

const STEPS: usize = 12;

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let trace = env::temp_dir().join(format!("quint-mbt-shards-{}.itf", id()));
  let status = Command::new("quint")
    .current_dir(root)
    .args([
      "run",
      "specs/quint_mbt_shards.qnt",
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
  let states: Vec<Value> = itf["states"].as_array().unwrap().iter().skip(1).map(state).collect();
  assert_eq!(states.len(), STEPS);
  let text = format!("{}\n", serde_json::to_string(&states).unwrap());
  let dest = root.join("tests/quint_mbt_shards.json");
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(dest).unwrap(), text);
  } else {
    fs::write(dest, text).unwrap();
  }
}

fn int(v: &Value) -> i64 {
  v["#bigint"].as_str().unwrap().parse().unwrap()
}

fn state(s: &Value) -> Value {
  let run = &s["lastRun"];
  let regs: Vec<Value> = run["regs"]
    .as_array()
    .unwrap()
    .iter()
    .map(|r| {
      json!({
        "id": int(&r["id"]),
        "manifest": r["manifest"],
        "unit": r["unit"],
        "kind": r["kind"],
        "step": r["step"],
        "name": r["name"]
      })
    })
    .collect();
  let mut picks: Vec<Value> = s["lastPicks"]["#set"]
    .as_array()
    .unwrap()
    .iter()
    .map(|p| json!({ "step": p["step"], "unit": p["unit"], "lib": p["lib"], "name": p["name"] }))
    .collect();
  picks.sort_by_key(|p| p.to_string());
  json!({
    "shard": int(&run["shard"]),
    "shards": int(&run["shards"]),
    "regs": regs,
    "failing": int(&run["failing"]),
    "picks": picks,
    "commands": int(&s["lastCommands"]),
    "ran": int(&s["lastRan"]),
    "exit": int(&s["lastExit"])
  })
}
