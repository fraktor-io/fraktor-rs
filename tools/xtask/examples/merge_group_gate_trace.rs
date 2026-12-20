// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let trace = env::temp_dir().join(format!("merge-group-gate-{}.itf", id()));
  let status = Command::new("quint")
    .current_dir(root)
    .args([
      "run",
      "specs/merge_group_gate.qnt",
      "--step=replay",
      "--invariant=safe",
      "--max-steps=20",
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
        "event": s["lastEvent"],
        "main": s["lastMain"],
        "source": s["lastSource"],
        "delivery": s["delivery"],
        "conclusion": s["lastConclusion"],
        "report": s["lastReport"],
        "ci_quint_runs": s["lastCiQuintRuns"],
        "qv_runs": s["lastQvRuns"],
        "schedule_full": s["lastScheduleFull"],
        "stage2_runs": s["lastStage2Runs"],
        "shards_complete": s["lastShardsComplete"],
        "fraktor_gate": s["lastFraktorGate"],
        "quint_gate": s["lastQuintGate"],
        "lean_gate": s["lastLeanGate"],
        "downstream_record": s["lastDownstreamRecord"],
        "downstream_net": s["lastDownstreamNet"],
        "downstream_readiness": s["lastDownstreamReadiness"]
      })
    })
    .collect();
  assert_eq!(states.len(), 20);
  let text = format!("{}\n", serde_json::to_string(&states).unwrap());
  let dest = root.join("tests/merge_group_gate.json");
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(dest).unwrap(), text);
  } else {
    fs::write(dest, text).unwrap();
  }
}
