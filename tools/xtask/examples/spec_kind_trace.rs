// SPDX-License-Identifier: Apache-2.0
//! Writes tools/xtask/tests/spec_kind_traces.json from specs/spec_kind.qnt: the
//! states of every run, and of the runs each mutant of the model changes.
//! `--check` compares instead of writing.
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

use serde_json::{Map, Value};

const RUNS: [&str; 7] = [
  "cleanTest",
  "inCrateInterfaceTest",
  "examplesInterfaceTest",
  "undeclaredTest",
  "understatedTest",
  "pairTest",
  "pairNamesTest",
];
const FIELDS: [&str; 5] = ["specs", "replays", "merged", "violations", "passes"];

/// Each mutant: its name, the run it is replayed on, and the model text it replaces.
const MUTANTS: [(&str, &str, &str, &str); 7] = [
  (
    "interface_accepts_in_crate",
    "inCrateInterfaceTest",
    "if (r.host == \"in-crate\") \"INTERFACE_REPLAY_IN_CRATE\"",
    "if (false) \"INTERFACE_REPLAY_IN_CRATE\"",
  ),
  (
    "interface_accepts_non_library",
    "examplesInterfaceTest",
    "if (packages(r).subseteq(LIBRARIES)) \"public\"",
    "if (true) \"public\"",
  ),
  ("undeclared_accepted", "undeclaredTest", "PATHS.filter(p => files.get(p) == \"none\")", "PATHS.filter(p => false)"),
  (
    "understated_accepted",
    "understatedTest",
    "else if (Set(\"boundary\", \"impl\").contains(declared) and provesInterface(r)) \"KIND_UNDERSTATED\"",
    "else if (false) \"KIND_UNDERSTATED\"",
  ),
  (
    "pair_accepted",
    "pairTest",
    "if (undistinguished(files, rs, m)) Set({ code: \"PAIR_UNDISTINGUISHED\", path: D })",
    "if (false) Set({ code: \"PAIR_UNDISTINGUISHED\", path: D })",
  ),
  ("contract_invariant_accepted", "pairTest", "if (contractReadsImpl(files, m)) Set(", "if (false) Set("),
  ("contract_invariant_empty_accepted", "pairTest", "if (contractEmpty(files, m)) Set(", "if (false) Set("),
];

/// The states of `runs` in `model`, keeping the report fields only.
fn traces(root: &Path, model: &str, runs: &[&str], name: &str) -> Value {
  let dir = env::temp_dir().join(format!("spec-kind-{}-{name}", id()));
  fs::create_dir_all(&dir).unwrap();
  let spec = dir.join("spec_kind.qnt");
  fs::write(&spec, model).unwrap();
  let output = Command::new(root.join("../../node_modules/.bin/quint"))
    .arg("test")
    .arg(format!("--out-itf={}/{{test}}.itf.json", dir.display()))
    .arg(format!("--match=^({})$", runs.join("|")))
    .arg(&spec)
    .output()
    .unwrap();
  assert!(output.status.code().is_some_and(|code| code <= 1), "{}", String::from_utf8_lossy(&output.stderr));
  let mut out = Map::new();
  for run in runs {
    let itf: Value = serde_json::from_slice(&fs::read(dir.join(format!("{run}.itf.json"))).unwrap()).unwrap();
    let states: Vec<Value> = itf["states"]
      .as_array()
      .unwrap()
      .iter()
      .map(|state| FIELDS.iter().map(|field| (field.to_string(), state[field].clone())).collect())
      .collect();
    out.insert(run.to_string(), Value::Array(states));
  }
  fs::remove_dir_all(dir).unwrap();
  Value::Object(out)
}

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let model = fs::read_to_string(root.join("specs/spec_kind.qnt")).unwrap();
  let mut all = Map::new();
  all.insert("model".to_string(), traces(root, &model, &RUNS, "model"));
  for (name, run, from, to) in MUTANTS {
    assert_eq!(model.matches(from).count(), 1, "{name}: the replaced text must occur once");
    all.insert(name.to_string(), traces(root, &model.replace(from, to), &[run], name));
  }
  let text = serde_json::to_string(&all).unwrap() + "\n";
  let file = root.join("tests/spec_kind_traces.json");
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(file).unwrap(), text)
  } else {
    fs::write(file, text).unwrap()
  }
}
