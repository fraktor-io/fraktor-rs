// SPDX-License-Identifier: Apache-2.0
//! Replays every state of the `specs/loc_badges.qnt` trace through the real `loc-badges` CLI.
use loc_badges_domain::{abbreviate, Scale};
use serde_json::{json, Map, Value};
use std::{collections::BTreeSet, fs, path::Path, process::Command};

fn write_workspace_for_seen(dir: &Path, seen: &Value) {
  let mut crates = BTreeSet::new();
  for entry in seen.as_array().unwrap() {
    let raw = entry[0].as_str().unwrap();
    let stripped = raw.strip_prefix("./").unwrap_or(raw);
    if let Some(rest) = stripped.strip_prefix("crates/") {
      if let Some((name, _)) = rest.split_once('/') {
        crates.insert(name.to_owned());
      }
    }
  }
  if crates.is_empty() {
    crates.insert("fraktor-actor".to_owned());
  }
  let mut members = Vec::new();
  for name in &crates {
    let rel_dir = format!("crates/{name}");
    let manifest = dir.join(&rel_dir).join("Cargo.toml");
    fs::create_dir_all(manifest.parent().unwrap()).unwrap();
    fs::write(&manifest, format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n")).unwrap();
    let src = dir.join(&rel_dir).join("src");
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join("lib.rs"), "").unwrap();
    members.push(format!("\"{rel_dir}\""));
  }
  fs::write(dir.join("Cargo.toml"), format!("[workspace]\nmembers = [{}]\nresolver = \"2\"\n", members.join(", ")))
    .unwrap();
}

const LABELS: [(&str, &str); 7] = [
  ("Rust product code (badge)", "product"),
  ("Excluded: testkit crates", "testkit"),
  ("Excluded: tests", "test"),
  ("Excluded: examples", "example"),
  ("Excluded: benchmarks", "bench"),
  ("Excluded: tooling", "tooling"),
  ("Excluded: other", "other"),
];

fn trace() -> Vec<Value> {
  serde_json::from_str(include_str!("loc_badges.json")).unwrap()
}

/// Runs the CLI on the tokei report for `seen` and reads back what it printed and wrote.
fn observe(seen: &Value, total: &Value) -> Value {
  let reports: Vec<_> = seen
    .as_array()
    .unwrap()
    .iter()
    .map(|f| json!({"name": f[0], "stats": {"blanks": 0, "code": f[1], "comments": 0, "blobs": {}}}))
    .collect();
  let rust: u64 = seen.as_array().unwrap().iter().map(|f| f[1].as_u64().unwrap()).sum();
  let tokei = json!({
    "Rust": {"blanks": 0, "code": rust, "comments": 0, "reports": reports, "children": {}, "inaccurate": false},
    "Total": {"blanks": 0, "code": total, "comments": 0, "reports": [], "children": {}, "inaccurate": false},
  });
  let dir = tempfile::tempdir().unwrap();
  write_workspace_for_seen(dir.path(), seen);
  let source = dir.path().join("tokei.json");
  fs::write(&source, tokei.to_string()).unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_loc-badges"))
    .current_dir(dir.path())
    .env_remove("GITHUB_STEP_SUMMARY")
    .arg(&source)
    .arg(dir.path())
    .output()
    .unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let (mut codes, mut files) = (Map::new(), Map::new());
  for line in String::from_utf8(output.stdout).unwrap().lines() {
    let cells: Vec<_> = line.split('|').map(str::trim).collect();
    if let Some((_, category)) = LABELS.iter().find(|(label, _)| cells.get(1) == Some(label)) {
      files.insert((*category).to_owned(), json!(cells[2].parse::<u64>().unwrap()));
      codes.insert((*category).to_owned(), json!(cells[3].parse::<u64>().unwrap()));
    }
  }
  let mut badges = Map::new();
  for name in ["loc.json", "loc-rust.json"] {
    let badge: Value = serde_json::from_slice(&fs::read(dir.path().join(name)).unwrap()).unwrap();
    badges.insert(name.to_owned(), badge["message"].clone());
  }
  json!({"badges": badges, "codes": codes, "files": files, "seen": seen, "total": total})
}

fn message(count: &Value) -> String {
  let rounded = abbreviate(count.as_u64().unwrap());
  match rounded.scale {
    | Scale::One => rounded.whole.to_string(),
    | Scale::Thousand => format!("{}k", rounded.whole),
    | Scale::Million if rounded.tenth == 0 => format!("{}M", rounded.whole),
    | Scale::Million => format!("{}.{}M", rounded.whole, rounded.tenth),
  }
}

/// The first state whose observation differs from the model, with every differing field.
fn divergence(rename: (&str, &str)) -> Option<(usize, Vec<String>)> {
  for (step, model) in trace().iter().enumerate() {
    assert_eq!(model["seen"].as_array().unwrap().len(), step, "one report per step");
    assert_eq!(model["badges"]["loc-rust.json"].as_str().unwrap(), message(&model["codes"]["product"]));
    assert_eq!(model["badges"]["loc.json"].as_str().unwrap(), message(&model["total"]));
    let mut seen = model["seen"].clone();
    for file in seen.as_array_mut().unwrap() {
      if file[0] == rename.0 {
        file[0] = json!(rename.1);
      }
    }
    let mut observed = observe(&seen, &model["total"]);
    observed["seen"] = model["seen"].clone();
    let mut fields = Vec::new();
    for (key, value) in model.as_object().unwrap() {
      match value.as_object() {
        | Some(inner) => fields
          .extend(inner.iter().filter(|(k, v)| observed[key][k.as_str()] != **v).map(|(k, _)| format!("{key}.{k}"))),
        | None if observed[key] != *value => fields.push(key.clone()),
        | None => {},
      }
    }
    if !fields.is_empty() {
      return Some((step, fields));
    }
  }
  None
}

#[test]
fn replays_every_quint_step() {
  assert_eq!(trace().len(), 19);
  assert_eq!(divergence(("", "")), None);
}

#[test]
fn relocated_test_helper_diverges_at_its_step() {
  let moved = (
    "./crates/fraktor-actor-kernel/src/kernel/tests/deadline.rs",
    "./crates/fraktor-actor-kernel/src/kernel/deadline.rs",
  );
  let fields = ["codes.product", "codes.test", "files.product", "files.test"].map(String::from).to_vec();
  assert_eq!(divergence(moved), Some((2, fields)));
}

#[test]
fn renamed_testkit_crate_diverges_at_its_step() {
  let renamed = ("./crates/fraktor-stream-testkit/src/lib.rs", "./crates/fraktor-stream-kit/src/lib.rs");
  let fields = ["codes.product", "codes.testkit", "files.product", "files.testkit"].map(String::from).to_vec();
  assert_eq!(divergence(renamed), Some((3, fields)));
}

#[test]
fn unpartitioned_rust_code_is_rejected_at_the_first_report() {
  let model = &trace()[1];
  let tokei = json!({
    "Rust": {"code": 600_001, "reports": [{"name": model["seen"][0][0], "stats": {"code": 600_000}}]},
    "Total": {"code": model["total"]},
  });
  let dir = tempfile::tempdir().unwrap();
  write_workspace_for_seen(dir.path(), &model["seen"]);
  let source = dir.path().join("tokei.json");
  fs::write(&source, tokei.to_string()).unwrap();
  let out = dir.path().join("out");
  fs::create_dir(&out).unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_loc-badges"))
    .current_dir(dir.path())
    .env_remove("GITHUB_STEP_SUMMARY")
    .arg(&source)
    .arg(&out)
    .output()
    .unwrap();
  assert_eq!(output.status.code(), Some(1));
  assert_eq!(
    String::from_utf8(output.stderr).unwrap(),
    "loc-badges: Rust.code is 600001 but its reports sum to 600000\n"
  );
  assert_eq!(fs::read_dir(&out).unwrap().count(), 0);
}
