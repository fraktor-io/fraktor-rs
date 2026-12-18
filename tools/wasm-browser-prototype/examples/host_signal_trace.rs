// SPDX-License-Identifier: Apache-2.0
//! Writes the replay fixtures of `specs/wasm_host_signal.qnt`: one for the spec's
//! runs and one per mutant, a copy of the spec with one switch flipped and
//! the runs' expectations removed. Pass `--check` to compare instead of write.
//!
//! Runs `quint` from `PATH`, or the command in `QUINT`, which must be the
//! pinned 0.35.0 (`QUINT="npx -y @informalsystems/quint@0.35.0"`).
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

use serde_json::{json, Value};

const RUNS: [&str; 7] = [
  "notifyBeforeWaitIsNotLostTest",
  "timerWakesWaitTest",
  "notifyClearsArmedTimerTest",
  "repeatedPollArmsOnceTest",
  "droppedWaitClearsTimerTest",
  "droppedWaitIsNotWokenTest",
  "unlimitedWaitArmsNothingTest",
];

/// (fixture suffix, switch edit, runs)
const MUTANTS: [(&str, (&str, &str), &str); 4] = [
  ("loses_early_raise", ("val keepsEarlyRaise = true", "val keepsEarlyRaise = false"), "notifyBeforeWaitIsNotLostTest"),
  ("keeps_ended_timer", ("val clearsEndedTimer = true", "val clearsEndedTimer = false"), "notifyClearsArmedTimerTest"),
  (
    "wakes_dropped_wait",
    ("val forgetsDroppedWaker = true", "val forgetsDroppedWaker = false"),
    "droppedWaitIsNotWokenTest",
  ),
  ("arms_twice", ("val armsOnce = true", "val armsOnce = false"), "repeatedPollArmsOnceTest"),
];

fn int(value: &Value) -> i64 {
  value["#bigint"].as_str().unwrap().parse().unwrap()
}

fn project(state: &Value) -> Value {
  let mut armed: Vec<i64> = state["armed"]["#set"].as_array().unwrap().iter().map(int).collect();
  armed.sort_unstable();
  json!({
    "action": state["lastAction"],
    "token": int(&state["callbackToken"]),
    "armed": armed,
    "completed": int(&state["completed"]),
    "wakes": int(&state["wakes"]),
    "ignored": int(&state["ignored"]),
    "waiting": state["waiting"],
  })
}

fn traces(spec: &str, runs: &[&str], dir: &Path) -> String {
  let path = dir.join("wasm_host_signal.qnt");
  fs::write(&path, spec).unwrap();
  let quint = env::var("QUINT").unwrap_or_else(|_| "quint".to_owned());
  let words: Vec<&str> = quint.split_whitespace().collect();
  let mut lines = Vec::new();
  for run in runs {
    let itf = dir.join(format!("{run}.itf.json"));
    let status = Command::new(words[0])
      .args(&words[1..])
      .args(["test", "--main=wasm_host_signal", &format!("--match=^{run}$"), "--out-itf"])
      .arg(&itf)
      .arg(&path)
      .status()
      .unwrap();
    assert!(status.success(), "quint test {run}");
    let trace: Value = serde_json::from_slice(&fs::read(&itf).unwrap()).unwrap();
    let states: Vec<String> =
      trace["states"].as_array().unwrap().iter().map(|state| project(state).to_string()).collect();
    lines.push(format!("{}:[\n  {}]", json!(run), states.join(",\n  ")));
  }
  format!("{{\n{}\n}}\n", lines.join(",\n"))
}

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let dir = env::temp_dir().join(format!("host-signal-trace-{}", id()));
  fs::create_dir(&dir).unwrap();
  let spec = fs::read_to_string(root.join("specs/wasm_host_signal.qnt")).unwrap();
  let without_expects: String =
    spec.lines().filter(|line| !line.trim_start().starts_with(".expect(")).map(|line| format!("{line}\n")).collect();
  let mut files = vec![("tests/host_signal_traces.json".to_owned(), traces(&spec, &RUNS, &dir))];
  for (name, (before, after), run) in MUTANTS {
    assert_eq!(without_expects.matches(before).count(), 1, "mutant {name} must match once");
    let mutant = without_expects.replace(before, after);
    files.push((format!("tests/host_signal_{name}_traces.json"), traces(&mutant, &[run], &dir)));
  }
  fs::remove_dir_all(dir).unwrap();
  let check = env::args().nth(1).as_deref() == Some("--check");
  for (file, data) in files {
    let path = root.join(&file);
    if check {
      assert_eq!(fs::read_to_string(&path).unwrap(), data, "{file} is stale");
    } else {
      fs::write(path, data).unwrap();
    }
  }
}
