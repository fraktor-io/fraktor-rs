// SPDX-License-Identifier: Apache-2.0
//! Writes the replay fixtures of `wasm_host_signal` (under
//! `crates/fraktor-actor-adaptor-wasm`) and `wasm_instance_slot` (under this
//! crate): for each spec, one for its runs and one per mutant, a copy of the
//! spec with one switch flipped and the runs' expectations removed. Pass
//! `--check` to compare instead of write.
//!
//! Runs `quint` from `PATH`, or the command in `QUINT`, which must be the
//! pinned 0.35.0 (`QUINT="npx -y @informalsystems/quint@0.35.0"`).
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

use serde_json::{json, Value};

struct Spec {
  /// Directory relative to `CARGO_MANIFEST_DIR` owning `specs/` and `tests/`.
  dir: &'static str,
  /// The module, also the file name under `<dir>/specs/`.
  main: &'static str,
  /// The fixtures are `<dir>/tests/<prefix>_traces.json` and `<dir>/tests/<prefix>_<mutant>_traces.json`.
  prefix: &'static str,
  runs: &'static [&'static str],
  /// (fixture suffix, switch edit, run)
  mutants: &'static [(&'static str, (&'static str, &'static str), &'static str)],
  /// Keeps the variables the replay reads.
  project: fn(&Value) -> Value,
}

const SPECS: [Spec; 2] = [
  Spec {
    dir: "../../crates/fraktor-actor-adaptor-wasm",
    main: "wasm_host_signal",
    prefix: "host_signal",
    runs: &[
      "notifyBeforeWaitIsNotLostTest",
      "timerWakesWaitTest",
      "notifyClearsArmedTimerTest",
      "repeatedPollArmsOnceTest",
      "droppedWaitClearsTimerTest",
      "droppedWaitIsNotWokenTest",
      "unlimitedWaitArmsNothingTest",
    ],
    mutants: &[
      (
        "loses_early_raise",
        ("val keepsEarlyRaise = true", "val keepsEarlyRaise = false"),
        "notifyBeforeWaitIsNotLostTest",
      ),
      (
        "keeps_ended_timer",
        ("val clearsEndedTimer = true", "val clearsEndedTimer = false"),
        "notifyClearsArmedTimerTest",
      ),
      (
        "wakes_dropped_wait",
        ("val forgetsDroppedWaker = true", "val forgetsDroppedWaker = false"),
        "droppedWaitIsNotWokenTest",
      ),
      ("arms_twice", ("val armsOnce = true", "val armsOnce = false"), "repeatedPollArmsOnceTest"),
    ],
    project: project_host_signal,
  },
  Spec {
    dir: ".",
    main: "wasm_instance_slot",
    prefix: "instance_slot",
    runs: &["stopAndRecreateTest", "refusesBusyAndOldCreatesTest", "staleBeforeAnyCreateTest"],
    mutants: &[
      ("accepts_stale_callback", ("val rejectsStale = true", "val rejectsStale = false"), "stopAndRecreateTest"),
      ("reuses_generation", ("val newerOnly = true", "val newerOnly = false"), "refusesBusyAndOldCreatesTest"),
    ],
    project: project_instance_slot,
  },
];

fn int(value: &Value) -> i64 {
  value["#bigint"].as_str().unwrap().parse().unwrap()
}

fn project_host_signal(state: &Value) -> Value {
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

fn project_instance_slot(state: &Value) -> Value {
  json!({
    "action": state["lastAction"],
    "generation": int(&state["named"]),
    "phase": state["phase"],
    "active": int(&state["active"]),
    "stale": int(&state["stale"]),
    "refused": int(&state["refused"]),
    "terminated": int(&state["terminated"]),
  })
}

fn traces(spec: &Spec, source: &str, runs: &[&str], dir: &Path) -> String {
  let path = dir.join(format!("{}.qnt", spec.main));
  fs::write(&path, source).unwrap();
  let quint = env::var("QUINT").unwrap_or_else(|_| "quint".to_owned());
  let words: Vec<&str> = quint.split_whitespace().collect();
  let mut lines = Vec::new();
  for run in runs {
    let itf = dir.join(format!("{run}.itf.json"));
    let status = Command::new(words[0])
      .args(&words[1..])
      .args(["test", &format!("--main={}", spec.main), &format!("--match=^{run}$"), "--out-itf"])
      .arg(&itf)
      .arg(&path)
      .status()
      .unwrap();
    assert!(status.success(), "quint test {run}");
    let trace: Value = serde_json::from_slice(&fs::read(&itf).unwrap()).unwrap();
    let states: Vec<String> =
      trace["states"].as_array().unwrap().iter().map(|state| (spec.project)(state).to_string()).collect();
    lines.push(format!("{}:[\n  {}]", json!(run), states.join(",\n  ")));
  }
  format!("{{\n{}\n}}\n", lines.join(",\n"))
}

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let dir = env::temp_dir().join(format!("wasm-quint-trace-{}", id()));
  fs::create_dir(&dir).unwrap();
  let mut files = Vec::new();
  for spec in &SPECS {
    let owner = root.join(spec.dir);
    let source = fs::read_to_string(owner.join(format!("specs/{}.qnt", spec.main))).unwrap();
    let without_expects: String = source
      .lines()
      .filter(|line| !line.trim_start().starts_with(".expect("))
      .map(|line| format!("{line}\n"))
      .collect();
    files.push((owner.join(format!("tests/{}_traces.json", spec.prefix)), traces(spec, &source, spec.runs, &dir)));
    for (name, (before, after), run) in spec.mutants {
      assert_eq!(without_expects.matches(before).count(), 1, "mutant {name} must match once");
      let mutant = without_expects.replace(before, after);
      files
        .push((owner.join(format!("tests/{}_{name}_traces.json", spec.prefix)), traces(spec, &mutant, &[run], &dir)));
    }
  }
  fs::remove_dir_all(dir).unwrap();
  let check = env::args().nth(1).as_deref() == Some("--check");
  for (path, data) in files {
    if check {
      assert_eq!(fs::read_to_string(&path).unwrap(), data, "{} is stale", path.display());
    } else {
      fs::write(path, data).unwrap();
    }
  }
}
