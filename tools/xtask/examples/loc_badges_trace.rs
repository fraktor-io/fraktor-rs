// SPDX-License-Identifier: Apache-2.0
//! Writes `tests/loc_badges.json` from one Quint trace of `specs/loc_badges.qnt`.
//! Pass `--check` to compare instead of write.
use serde_json::{json, Map, Value};
use std::{
  env, fs,
  path::Path,
  process::{id, Command},
};

fn int(value: &Value) -> u64 {
  value["#bigint"].as_str().unwrap().parse().unwrap()
}

fn counts(value: &Value) -> Value {
  let pairs =
    value["#map"].as_array().unwrap().iter().map(|pair| (pair[0].as_str().unwrap().to_owned(), json!(int(&pair[1]))));
  Value::Object(pairs.collect::<Map<_, _>>())
}

fn message(rounded: &Value) -> String {
  let (whole, tenth) = (int(&rounded["whole"]), int(&rounded["tenth"]));
  match rounded["scale"].as_str().unwrap() {
    | "one" => whole.to_string(),
    | "thousand" => format!("{whole}k"),
    | _ if tenth == 0 => format!("{whole}M"),
    | _ => format!("{whole}.{tenth}M"),
  }
}

fn main() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR"));
  let dir = env::temp_dir().join(format!("loc-badges-trace-{}", id()));
  fs::create_dir(&dir).unwrap();
  let itf = dir.join("trace.itf.json");
  let status = Command::new("quint")
    .current_dir(root)
    .args(["run", "specs/loc_badges.qnt", "--max-samples=1", "--n-traces=1", "--max-steps=16"])
    .args(["--seed=0x937", "--invariant=safe", "--out-itf"])
    .arg(&itf)
    .status()
    .unwrap();
  assert!(status.success());
  let trace: Value = serde_json::from_slice(&fs::read(&itf).unwrap()).unwrap();
  fs::remove_dir_all(dir).unwrap();
  let states = trace["states"].as_array().unwrap();
  assert_eq!(states.len(), 17, "one initial state and one state per report");
  let rows: Vec<_> = states
    .iter()
    .map(|state| {
      let seen: Vec<_> = state["seen"].as_array().unwrap().iter().map(|f| json!([f["path"], int(&f["code"])])).collect();
      let total = seen.iter().map(|f| f[1].as_u64().unwrap()).sum::<u64>() + 4321;
      let row = json!({
        "seen": seen,
        "total": total,
        "codes": counts(&state["codes"]),
        "files": counts(&state["files"]),
        "badges": {"loc.json": message(&state["badges"]["total"]), "loc-rust.json": message(&state["badges"]["product"])},
      });
      serde_json::to_string(&row).unwrap()
    })
    .collect();
  let data = format!("[\n  {}\n]\n", rows.join(",\n  "));
  let file = root.join("tests/loc_badges.json");
  if env::args().nth(1).as_deref() == Some("--check") {
    assert_eq!(fs::read_to_string(file).unwrap(), data)
  } else {
    fs::write(file, data).unwrap()
  }
}
