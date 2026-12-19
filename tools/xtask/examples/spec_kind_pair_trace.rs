// SPDX-License-Identifier: Apache-2.0
//! Writes tools/xtask/tests/spec_kind_pair_traces.json from specs/spec_kind_pair.qnt: the
//! states of every run, and of the runs each mutant of the model changes.
//! `--check` compares instead of writing.
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

use serde_json::{Map, Value};

const RUNS: [&str; 1] = ["pairDeclarationTest"];
const FIELDS: [&str; 3] = ["facts", "violations", "passes"];

/// Each mutant: its name, the run it is replayed on, and the model text it replaces.
const MUTANTS: [(&str, &str, &str, &str); 5] = [
  (
    "undeclared_split_accepted",
    "pairDeclarationTest",
    "if (f.contains(\"contract\") and not(mutual(f))) Set(",
    "if (false) Set(",
  ),
  (
    "one_sided_accepted",
    "pairDeclarationTest",
    "and contractLine(f) == \"x.qnt\" and not(f.contains(\"xDeclares\")))",
    "and false)",
  ),
  ("kinds_accepted", "pairDeclarationTest", "if (mutual(f) and f.contains(\"contractImpl\"))", "if (false)"),
  ("unmatched_accepted", "pairDeclarationTest", "if (f.contains(\"orphan\")) Set(", "if (false) Set("),
  (
    "dangling_accepted",
    "pairDeclarationTest",
    "if (f.contains(\"contract\") and contractLine(f) == \"w.qnt\") Set(",
    "if (false) Set(",
  ),
];

/// The states of `runs` in `model`, keeping the report fields only.
fn traces(root: &Path, model: &str, runs: &[&str], name: &str) -> Value {
  let dir = env::temp_dir().join(format!("spec-kind-pair-{}-{name}", id()));
  fs::create_dir_all(&dir).unwrap();
  let spec = dir.join("spec_kind_pair.qnt");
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
  let model = fs::read_to_string(root.join("specs/spec_kind_pair.qnt")).unwrap();
  let mut all = Map::new();
  all.insert("model".to_string(), traces(root, &model, &RUNS, "model"));
  for (name, run, from, to) in MUTANTS {
    assert_eq!(model.matches(from).count(), 1, "{name}: the replaced text must occur once");
    all.insert(name.to_string(), traces(root, &model.replace(from, to), &[run], name));
  }
  let text = serde_json::to_string(&all).unwrap() + "\n";
  let file = root.join("tests/spec_kind_pair_traces.json");
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(file).unwrap(), text)
  } else {
    fs::write(file, text).unwrap()
  }
}
