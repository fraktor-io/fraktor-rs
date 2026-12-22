// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};
use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

fn tokei(total: Value, rust: Value, reports: Value) -> Value {
  json!({
    "Rust": {"blanks": 1, "code": rust, "comments": 2, "reports": reports, "children": {}, "inaccurate": false},
    "Total": {"blanks": 3, "code": total, "comments": 4, "reports": [], "children": {}, "inaccurate": false},
  })
}

fn report(name: &str, code: u64) -> Value {
  json!({"name": name, "stats": {"blanks": 0, "code": code, "comments": 0, "blobs": {}}})
}

fn write_workspace(dir: &Path, crates: &[(&str, &str)]) {
  let mut members = Vec::new();
  for (name, rel_dir) in crates {
    let manifest = dir.join(rel_dir).join("Cargo.toml");
    fs::create_dir_all(manifest.parent().unwrap()).unwrap();
    fs::write(&manifest, format!("[package]\nname = \"{name}\"\nversion = \"0.1.0\"\nedition = \"2021\"\n")).unwrap();
    let src = dir.join(rel_dir).join("src");
    fs::create_dir_all(&src).unwrap();
    fs::write(src.join("lib.rs"), "").unwrap();
    members.push(format!("\"{rel_dir}\""));
  }
  fs::write(dir.join("Cargo.toml"), format!("[workspace]\nmembers = [{}]\nresolver = \"2\"\n", members.join(", ")))
    .unwrap();
}

const DEFAULT_CRATES: [(&str, &str); 4] = [
  ("fraktor-actor", "crates/fraktor-actor"),
  ("fraktor-actor-kernel", "crates/fraktor-actor-kernel"),
  ("fraktor-testkit", "crates/fraktor-testkit"),
  ("a", "crates/a"),
];

fn run_in(dir: &Path, input: &[u8]) -> Output {
  let source = dir.join("tokei.json");
  fs::write(&source, input).unwrap();
  let out = dir.join("out");
  fs::create_dir_all(&out).unwrap();
  Command::new(env!("CARGO_BIN_EXE_loc-badges"))
    .current_dir(dir)
    .env_remove("GITHUB_STEP_SUMMARY")
    .arg(&source)
    .arg(&out)
    .output()
    .unwrap()
}

fn run(dir: &Path, input: &[u8]) -> Output {
  write_workspace(dir, &DEFAULT_CRATES);
  run_in(dir, input)
}

fn rejected(input: &[u8], needle: &str) {
  let dir = tempfile::tempdir().unwrap();
  let output = run(dir.path(), input);
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert_eq!(output.status.code(), Some(1), "{stderr}");
  assert!(stderr.contains(needle), "{needle:?} not in {stderr:?}");
  assert_eq!(fs::read_dir(dir.path().join("out")).unwrap().count(), 0, "a rejected input writes no badge");
}

#[test]
fn writes_total_and_rust_product_badges_byte_for_byte() {
  let reports = json!([
    report("./crates/fraktor-actor/src/lib.rs", 1_000),
    report("./crates/fraktor-actor/src/kernel/tests/deadline.rs", 7),
    report("./crates/fraktor-testkit/src/lib.rs", 11),
  ]);
  let dir = tempfile::tempdir().unwrap();
  let output = run(dir.path(), tokei(json!(1_234_567), json!(1_018), reports).to_string().as_bytes());
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let out = dir.path().join("out");
  let mut names: Vec<_> = fs::read_dir(&out).unwrap().map(|e| e.unwrap().file_name()).collect();
  names.sort();
  assert_eq!(names, ["loc-rust.json", "loc.json"]);
  assert_eq!(
    fs::read_to_string(out.join("loc.json")).unwrap(),
    "{\"color\": \"blue\", \"label\": \"lines of code\", \"message\": \"1.2M\", \"schemaVersion\": 1}\n"
  );
  assert_eq!(
    fs::read_to_string(out.join("loc-rust.json")).unwrap(),
    "{\"color\": \"orange\", \"label\": \"Rust lines of product code\", \"message\": \"1k\", \"schemaVersion\": 1}\n"
  );
  let summary = String::from_utf8(output.stdout).unwrap();
  assert!(summary.contains("| Rust product code (badge) | 1 | 1000 |"), "{summary}");
  assert!(summary.contains("| Excluded: tests | 1 | 7 |"), "{summary}");
  assert!(summary.contains("| Excluded: testkit crates | 1 | 11 |"), "{summary}");
}

/// The summary row that counts `path` when it is the only report.
fn row_of(path: &str) -> String {
  let dir = tempfile::tempdir().unwrap();
  let output = run(dir.path(), tokei(json!(5), json!(5), json!([report(path, 5)])).to_string().as_bytes());
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let summary = String::from_utf8(output.stdout).unwrap();
  let rows: Vec<_> =
    summary.lines().filter(|line| line.ends_with("| 1 | 5 |") && !line.starts_with("| Rust (all files)")).collect();
  assert_eq!(rows.len(), 1, "{summary}");
  rows[0].split('|').nth(1).unwrap().trim().to_owned()
}

#[test]
fn plural_test_modules_and_their_children_are_tests() {
  let kernel = "./crates/fraktor-actor-kernel/src/kernel/actor/actor_system";
  for name in [
    "stage4b_tests.rs",
    "pre_restart_exception_tests.rs",
    "logging_filter_start_tests.rs",
    "stage4b_tests/recreate_test.rs",
    "stage4b_tests/support.rs",
  ] {
    assert_eq!(row_of(&format!("{kernel}/{name}")), "Excluded: tests", "{name}");
  }
  assert_eq!(row_of(&format!("{kernel}/actor_system_tests_support.rs")), "Rust product code (badge)");
}

#[test]
fn rejects_malformed_input_before_writing_any_badge() {
  let ok = |total: Value, rust: Value| tokei(total, rust, json!([report("./crates/a/src/lib.rs", 5)]));
  rejected(b"{not json", "not valid JSON");
  rejected(b"\xff\xfe{}", "not UTF-8");
  rejected(b"[1, 2]", "top level");
  rejected(json!({"Rust": ok(json!(5), json!(5))["Rust"]}).to_string().as_bytes(), "Total");
  rejected(json!({"Total": ok(json!(5), json!(5))["Total"]}).to_string().as_bytes(), "Rust");
  for bad in [json!(true), json!(1.5), json!(12.0), json!("12"), Value::Null, json!(-1)] {
    rejected(ok(bad, json!(5)).to_string().as_bytes(), "Total.code");
  }
  rejected(ok(json!(5), json!(6)).to_string().as_bytes(), "Rust.code is 6 but its reports sum to 5");
  rejected(tokei(json!(5), json!(5), json!([{"name": 3}])).to_string().as_bytes(), "Rust.reports[0]");
}

#[test]
fn rejects_bad_arguments_and_missing_paths() {
  let usage = Command::new(env!("CARGO_BIN_EXE_loc-badges")).output().unwrap();
  assert_eq!(usage.status.code(), Some(2));
  assert!(String::from_utf8_lossy(&usage.stderr).contains("usage"));
  let dir = tempfile::tempdir().unwrap();
  let missing = Command::new(env!("CARGO_BIN_EXE_loc-badges"))
    .arg(dir.path().join("absent.json"))
    .arg(dir.path())
    .output()
    .unwrap();
  assert_eq!(missing.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&missing.stderr).contains("cannot read"));
  let source = dir.path().join("tokei.json");
  write_workspace(dir.path(), &DEFAULT_CRATES);
  fs::write(&source, tokei(json!(1), json!(0), json!([])).to_string()).unwrap();
  let nested = dir.path().join("x/y");
  let created = Command::new(env!("CARGO_BIN_EXE_loc-badges"))
    .current_dir(dir.path())
    .env_remove("GITHUB_STEP_SUMMARY")
    .arg(&source)
    .arg(&nested)
    .output()
    .unwrap();
  assert!(created.status.success(), "{}", String::from_utf8_lossy(&created.stderr));
  assert!(nested.join("loc.json").is_file());
  let file = dir.path().join("not-a-directory");
  fs::write(&file, "x").unwrap();
  let rejected = Command::new(env!("CARGO_BIN_EXE_loc-badges"))
    .current_dir(dir.path())
    .env_remove("GITHUB_STEP_SUMMARY")
    .arg(&source)
    .arg(&file)
    .output()
    .unwrap();
  assert_eq!(rejected.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&rejected.stderr).contains("not a directory"));
}

#[test]
fn writes_summary_to_stdout_and_github_step_summary() {
  let reports = json!([
    report("./crates/fraktor-actor/src/lib.rs", 1_000),
    report("./crates/fraktor-actor/src/kernel/tests/deadline.rs", 7),
  ]);
  let dir = tempfile::tempdir().unwrap();
  write_workspace(dir.path(), &DEFAULT_CRATES);
  let source = dir.path().join("tokei.json");
  fs::write(&source, tokei(json!(1_234_567), json!(1_007), reports).to_string()).unwrap();
  let out = dir.path().join("out");
  let summary_path = dir.path().join("step-summary.md");
  fs::write(&summary_path, "").unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_loc-badges"))
    .current_dir(dir.path())
    .env("GITHUB_STEP_SUMMARY", &summary_path)
    .arg(&source)
    .arg(&out)
    .output()
    .unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let stdout = String::from_utf8(output.stdout).unwrap();
  let step_summary = fs::read_to_string(&summary_path).unwrap();
  assert_eq!(stdout, step_summary);
  assert!(stdout.contains("| Rust product code (badge) | 1 | 1000 |"), "{stdout}");
  assert!(stdout.contains("| Excluded: tests | 1 | 7 |"), "{stdout}");
}

#[test]
fn flat_and_grouped_layouts_produce_identical_badges_and_summary() {
  let flat_dir = tempfile::tempdir().unwrap();
  let flat_reports = json!([
    report("./crates/fraktor-actor/src/lib.rs", 1_000),
    report("./crates/fraktor-actor-kernel/src/kernel/tests/deadline.rs", 7),
    report("./crates/fraktor-testkit/src/lib.rs", 11),
  ]);
  let flat_out = run(flat_dir.path(), tokei(json!(1_234_567), json!(1_018), flat_reports).to_string().as_bytes());
  assert!(flat_out.status.success(), "{}", String::from_utf8_lossy(&flat_out.stderr));

  let grouped_dir = tempfile::tempdir().unwrap();
  write_workspace(
    grouped_dir.path(),
    &[
      ("fraktor-actor", "crates/actor/bundle"),
      ("fraktor-actor-kernel", "crates/actor/kernel"),
      ("fraktor-testkit", "crates/actor/testkit"),
    ],
  );
  let grouped_reports = json!([
    report("./crates/actor/bundle/src/lib.rs", 1_000),
    report("./crates/actor/kernel/src/kernel/tests/deadline.rs", 7),
    report("./crates/actor/testkit/src/lib.rs", 11),
  ]);
  let grouped_out =
    run_in(grouped_dir.path(), tokei(json!(1_234_567), json!(1_018), grouped_reports).to_string().as_bytes());
  assert!(grouped_out.status.success(), "{}", String::from_utf8_lossy(&grouped_out.stderr));
  assert_eq!(flat_out.stdout, grouped_out.stdout);
  assert_eq!(
    fs::read_to_string(flat_dir.path().join("out/loc-rust.json")).unwrap(),
    fs::read_to_string(grouped_dir.path().join("out/loc-rust.json")).unwrap()
  );
}

#[test]
fn fails_closed_on_hidden_crate_zero_crates_and_unmatched_crate_path() {
  // Hidden (unregistered) crate under crates/
  let hidden = tempfile::tempdir().unwrap();
  write_workspace(hidden.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
  let rogue = hidden.path().join("crates/actor/rogue");
  fs::create_dir_all(rogue.join("src")).unwrap();
  fs::write(rogue.join("Cargo.toml"), "[package]\nname = \"fraktor-actor-rogue\"\nversion = \"0.1.0\"\n").unwrap();
  fs::write(rogue.join("src/lib.rs"), "").unwrap();
  let input = tokei(json!(10), json!(10), json!([report("./crates/actor/kernel/src/lib.rs", 10)]));
  let out = run_in(hidden.path(), input.to_string().as_bytes());
  assert_eq!(out.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&out.stderr).contains("crates/actor/rogue/Cargo.toml"));

  // Zero workspace crates under crates/
  let empty = tempfile::tempdir().unwrap();
  write_workspace(empty.path(), &[("ex", "examples")]);
  let out = run_in(empty.path(), tokei(json!(1), json!(0), json!([])).to_string().as_bytes());
  assert_eq!(out.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&out.stderr).contains("no workspace crates found under crates/"));

  // Unmatched path under crates/
  let unmatched = tempfile::tempdir().unwrap();
  write_workspace(unmatched.path(), &[("fraktor-actor-kernel", "crates/actor/kernel")]);
  let bad = tokei(json!(5), json!(5), json!([report("./crates/actor/kernel-domain/src/lib.rs", 5)]));
  let out = run_in(unmatched.path(), bad.to_string().as_bytes());
  assert_eq!(out.status.code(), Some(1));
  assert!(String::from_utf8_lossy(&out.stderr).contains("crates/actor/kernel-domain/src/lib.rs"));
}
