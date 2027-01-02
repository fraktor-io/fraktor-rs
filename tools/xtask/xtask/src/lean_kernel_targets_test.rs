// SPDX-License-Identifier: Apache-2.0
//! Tests of `xtask lean-kernel-targets` on small trees and on this repository (#3844, #2164).

use std::{
  fs,
  path::{Path, PathBuf},
  process::Command,
};

use serde_json::{json, Value};
use tempfile::{tempdir, TempDir};

use super::{inspect, parse_args, BaseChoice, Report, Warning, BASELINE};

const KERNEL: &str = "crates/actor/kernel";
const DOMAIN: &str = "crates/actor/domain";
const DEBT_SOURCE: &str = "crates/actor/kernel/src/kernel/ask_start.rs";
const MOVED_SOURCE: &str = "crates/actor/kernel/src/kernel/pattern/ask_start.rs";
const RUNTIME_SOURCE: &str = "crates/actor/kernel/src/kernel/timer_floor.rs";
const NEW_SOURCE: &str = "crates/actor/kernel/src/kernel/new_value.rs";
const DOMAIN_SOURCE: &str = "crates/actor/domain/src/ask_start.rs";

fn target(rust_paths: &[&str], crate_dir: &str, cargo_args: &[&str]) -> Value {
  let extract = json!({ "crate_dir": crate_dir, "cargo_args": cargo_args });
  json!({ "rust_paths": rust_paths, "lean_paths": [], "axioms_file": null, "extract": extract })
}

fn row(target: &str, sources: &[&str]) -> Value {
  json!({ "target": target, "sources": sources, "issue": "#3844", "reason": "Stated reason." })
}

/// A tree with one target in each list and one outside the kernels.
struct Tree {
  dir:        TempDir,
  exceptions: Vec<Value>,
  debt:       Vec<Value>,
}

impl Tree {
  fn new() -> Self {
    let tree = Self {
      dir:        tempdir().unwrap(),
      exceptions: vec![row("TimerFloor", &[KERNEL, RUNTIME_SOURCE])],
      debt:       vec![row("AskStart", &[KERNEL, DEBT_SOURCE])],
    };
    for source in [DEBT_SOURCE, RUNTIME_SOURCE, NEW_SOURCE, DOMAIN_SOURCE] {
      tree.write(source, &format!("// {source}\n"));
    }
    tree.save_target("AskStart", &target(&[DEBT_SOURCE], KERNEL, &["--lib"]));
    tree.save_target("TimerFloor", &target(&[RUNTIME_SOURCE], KERNEL, &["--lib"]));
    tree.save_target("PoolDrain", &target(&[DOMAIN_SOURCE], DOMAIN, &["--lib"]));
    tree.save_baseline();
    tree
  }

  fn root(&self) -> &Path {
    self.dir.path()
  }

  fn write(&self, path: &str, text: &str) {
    let file = self.root().join(path);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(file, text).unwrap();
  }

  fn remove(&self, path: &str) {
    fs::remove_file(self.root().join(path)).unwrap();
  }

  fn rename(&self, old: &str, new: &str) {
    let new = self.root().join(new);
    fs::create_dir_all(new.parent().unwrap()).unwrap();
    fs::rename(self.root().join(old), new).unwrap();
  }

  fn save_target(&self, name: &str, body: &Value) {
    self.write(&format!("tools/lean/targets/{name}.json"), &body.to_string());
  }

  fn save_baseline(&self) {
    self.write(BASELINE, &json!({ "exceptions": self.exceptions, "migration_debt": self.debt }).to_string());
  }

  fn commit(&self) {
    for args in [&["init", "-q"][..], &["add", "."], &["commit", "-q", "-m", "base"]] {
      let status = Command::new("git")
        .args(["-c", "user.name=Test", "-c", "user.email=test@example.com", "-c", "commit.gpgsign=false"])
        .args(args)
        .current_dir(self.root())
        .status()
        .unwrap();
      assert!(status.success(), "git {args:?}");
    }
  }

  fn report(&self, base: BaseChoice) -> Report {
    inspect(self.root(), &base).unwrap()
  }

  fn faults(&self) -> Vec<String> {
    first_lines(self.report(BaseChoice::Skip).faults)
  }

  fn faults_against_base(&self) -> Vec<String> {
    first_lines(self.report(BaseChoice::Commit("HEAD".to_owned())).faults)
  }

  fn error(&self) -> String {
    inspect(self.root(), &BaseChoice::Skip).unwrap_err()
  }
}

/// The faults without their `fix:` lines.
fn first_lines(faults: Vec<String>) -> Vec<String> {
  faults.iter().map(|fault| fault.split_once("\n  fix: ").expect("a fault says how to fix it").0.to_owned()).collect()
}

fn unapproved(target: &str, source: &str) -> String {
  format!("tools/lean/targets/{target}.json: unapproved kernel source {source}")
}

fn stale(list: &str, target: &str, source: &str) -> String {
  format!("{BASELINE}: {list} row {target} lists {source}, which the target no longer names")
}

fn growth(target: &str, source: &str) -> String {
  format!("{BASELINE}: added migration_debt source {source} of {target}; the list is strictly non-increasing")
}

fn warning(rule: &'static str, target: &str, text: &str) -> Warning {
  Warning { rule, file: format!("tools/lean/targets/{target}.json"), text: text.to_owned() }
}

#[test]
fn this_repository_has_no_fault_and_a_warning_for_each_row_of_the_debt() {
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
  let report = inspect(&root, &BaseChoice::Skip).unwrap();
  assert_eq!(report.faults, [""; 0]);
  let baseline: Value = serde_json::from_str(&fs::read_to_string(root.join(BASELINE)).unwrap()).unwrap();
  let debt = baseline["migration_debt"].as_array().unwrap();
  let listed: Vec<String> =
    debt.iter().map(|row| format!("tools/lean/targets/{}.json", row["target"].as_str().unwrap())).collect();
  let warned: Vec<&String> = report
    .warnings
    .iter()
    .filter(|warning| warning.rule == "lean-kernel-target")
    .map(|warning| &warning.file)
    .collect();
  assert_eq!(warned, listed.iter().collect::<Vec<_>>());
}

#[test]
fn each_row_of_the_debt_warns_and_an_exception_does_not() {
  let mut tree = Tree::new();
  tree.save_target("DnsTtl", &json!({ "rust_paths": [NEW_SOURCE], "lean_paths": [] }));
  tree.debt.push(row("DnsTtl", &[NEW_SOURCE]));
  tree.save_baseline();
  let report = tree.report(BaseChoice::Skip);
  assert_eq!(report.faults, [""; 0]);
  let text = |sources: &str| format!("{sources}: Stated reason. Move to crates/<group>/domain (#3844)");
  assert_eq!(report.warnings, [
    warning("lean-kernel-target", "AskStart", &text(&format!("{KERNEL}, {DEBT_SOURCE}"))),
    warning("lean-kernel-target", "DnsTtl", &text(NEW_SOURCE)),
  ]);
}

#[test]
fn a_new_target_in_the_kernel_fails_for_each_source() {
  let tree = Tree::new();
  tree.save_target("NewValue", &target(&[NEW_SOURCE], KERNEL, &["--lib"]));
  assert_eq!(tree.faults(), [unapproved("NewValue", KERNEL), unapproved("NewValue", NEW_SOURCE)]);
}

#[test]
fn a_new_source_of_a_listed_target_fails() {
  let tree = Tree::new();
  tree.save_target("TimerFloor", &target(&[RUNTIME_SOURCE, NEW_SOURCE], KERNEL, &[]));
  assert_eq!(tree.faults(), [unapproved("TimerFloor", NEW_SOURCE)]);
}

#[test]
fn every_way_to_name_a_kernel_source_is_seen() {
  let tree = Tree::new();
  for (body, source) in [
    (target(&["crates/actor/*"], DOMAIN, &[]), "crates/actor/*"),
    (
      target(&["crates/actor/?ernel/src/kernel/new_value.rs"], DOMAIN, &[]),
      "crates/actor/?ernel/src/kernel/new_value.rs",
    ),
    (target(&["crates/actor/[k]*"], DOMAIN, &[]), "crates/actor/[k]*"),
    (target(&["crates/*/kernel/src/*"], DOMAIN, &[]), "crates/*/kernel/src/*"),
    (target(&["./crates/actor/kernel"], DOMAIN, &[]), "./crates/actor/kernel"),
    (target(&[DOMAIN_SOURCE], "./crates/actor/kernel/", &[]), KERNEL),
    (target(&[DOMAIN_SOURCE], DOMAIN, &["-p", "fraktor-actor-kernel"]), KERNEL),
    (target(&[DOMAIN_SOURCE], DOMAIN, &["--manifest-path", "../kernel/Cargo.toml"]), KERNEL),
  ] {
    tree.save_target("NewValue", &body);
    assert_eq!(tree.faults(), [unapproved("NewValue", source)], "{body}");
  }
}

#[test]
fn sources_outside_the_kernels_need_no_row() {
  let tree = Tree::new();
  let paths =
    ["crates/actor/domain/*", "crates/actor/kernel-notes.md", "crates/x/domain/src/kernel/a.rs", "tools/kernel/*"];
  for extract in [Value::Null, json!({}), json!({ "crate_dir": null, "cargo_args": null })] {
    tree.save_target("NewValue", &json!({ "rust_paths": paths, "lean_paths": [], "extract": extract }));
    assert_eq!(tree.faults(), [""; 0], "{extract}");
  }
}

#[test]
fn an_extract_that_cannot_be_read_is_an_error() {
  let tree = Tree::new();
  for extract in [json!("x"), json!({ "crate_dir": 5 }), json!({ "cargo_args": "--lib" }), json!({ "cargo_args": [5] })]
  {
    tree.save_target("NewValue", &json!({ "rust_paths": [], "lean_paths": [], "extract": extract }));
    let expected = "tools/lean/targets: cannot read targets: tools/lean/targets/NewValue.json: extract must be";
    assert!(tree.error().starts_with(expected), "{extract}: {}", tree.error());
  }
}

#[test]
fn a_row_that_outlives_its_source_fails() {
  let tree = Tree::new();
  tree.save_target("AskStart", &target(&[DOMAIN_SOURCE], DOMAIN, &[]));
  tree.remove("tools/lean/targets/TimerFloor.json");
  assert_eq!(tree.faults(), [
    stale("exceptions", "TimerFloor", KERNEL),
    stale("exceptions", "TimerFloor", RUNTIME_SOURCE),
    stale("migration_debt", "AskStart", KERNEL),
    stale("migration_debt", "AskStart", DEBT_SOURCE),
  ]);
}

#[test]
fn the_last_row_of_the_debt_may_go_and_asks_to_delete_the_list() {
  let mut tree = Tree::new();
  tree.commit();
  tree.save_target("AskStart", &target(&[DOMAIN_SOURCE], DOMAIN, &[]));
  tree.debt.clear();
  tree.save_baseline();
  let report = tree.report(BaseChoice::Commit("HEAD".to_owned()));
  assert_eq!(report.faults, [""; 0]);
  let text = "no migration_debt row is left; delete the list and its rules".to_owned();
  assert_eq!(report.warnings, [Warning { rule: "empty-lean-kernel-debt", file: BASELINE.to_owned(), text }]);
}

#[test]
fn the_debt_may_not_grow() {
  let mut tree = Tree::new();
  tree.commit();
  tree.save_target("AskStart", &target(&[DEBT_SOURCE, NEW_SOURCE], KERNEL, &[]));
  tree.save_target("NewValue", &target(&[NEW_SOURCE], DOMAIN, &[]));
  tree.debt = vec![row("AskStart", &[KERNEL, DEBT_SOURCE, NEW_SOURCE]), row("NewValue", &[NEW_SOURCE])];
  tree.save_baseline();
  assert_eq!(tree.faults_against_base(), [growth("AskStart", NEW_SOURCE), growth("NewValue", NEW_SOURCE)]);
  assert_eq!(tree.faults(), [""; 0], "--no-base skips the comparison");
}

#[test]
fn an_exception_may_not_become_debt() {
  let mut tree = Tree::new();
  tree.commit();
  tree.debt.append(&mut tree.exceptions);
  tree.save_baseline();
  assert_eq!(tree.faults_against_base(), [growth("TimerFloor", KERNEL), growth("TimerFloor", RUNTIME_SOURCE)]);
}

#[test]
fn a_renamed_file_keeps_its_row_but_backs_no_other_target() {
  let mut tree = Tree::new();
  tree.commit();
  tree.rename(DEBT_SOURCE, MOVED_SOURCE);
  tree.save_target("AskStart", &target(&[MOVED_SOURCE], KERNEL, &[]));
  tree.debt = vec![row("AskStart", &[KERNEL, MOVED_SOURCE])];
  tree.save_baseline();
  assert_eq!(tree.faults_against_base(), [""; 0]);

  tree.save_target("NewValue", &target(&[MOVED_SOURCE], DOMAIN, &[]));
  tree.debt.push(row("NewValue", &[MOVED_SOURCE]));
  tree.save_baseline();
  assert_eq!(tree.faults_against_base(), [growth("NewValue", MOVED_SOURCE)]);
}

#[test]
fn a_copy_and_a_rename_with_other_content_are_growth() {
  let mut tree = Tree::new();
  tree.commit();
  tree.save_target("AskStart", &target(&[MOVED_SOURCE], KERNEL, &[]));
  tree.debt = vec![row("AskStart", &[KERNEL, MOVED_SOURCE])];
  tree.save_baseline();
  tree.write(MOVED_SOURCE, &format!("// {DEBT_SOURCE}\n"));
  assert_eq!(tree.faults_against_base(), [growth("AskStart", MOVED_SOURCE)]);

  tree.remove(DEBT_SOURCE);
  assert_eq!(tree.faults_against_base(), [""; 0]);
  tree.write(MOVED_SOURCE, "// changed\n");
  assert_eq!(tree.faults_against_base(), [growth("AskStart", MOVED_SOURCE)]);
}

#[test]
fn a_file_may_change_while_its_crate_moves() {
  let mut tree = Tree::new();
  let manifest = |members: &str| format!("[workspace]\nresolver = \"2\"\nmembers = [\"{members}\"]\n");
  tree.write("Cargo.toml", &manifest("crates/old/kernel"));
  tree.write("crates/old/kernel/Cargo.toml", "[package]\nname = \"fraktor-old-kernel\"\nversion = \"0.1.0\"\n");
  tree.write("crates/old/kernel/src/lib.rs", "// old\n");
  tree.save_target("Moving", &json!({ "rust_paths": ["crates/old/kernel/src/lib.rs"], "lean_paths": [] }));
  tree.debt.push(row("Moving", &["crates/old/kernel/src/lib.rs"]));
  tree.save_baseline();
  tree.commit();

  tree.rename("crates/old/kernel/Cargo.toml", "crates/new/kernel/Cargo.toml");
  tree.remove("crates/old/kernel/src/lib.rs");
  tree.write("crates/new/kernel/src/lib.rs", "// new\n");
  tree.write("Cargo.toml", &manifest("crates/new/kernel"));
  tree.save_target("Moving", &json!({ "rust_paths": ["crates/new/kernel/src/lib.rs"], "lean_paths": [] }));
  tree.debt[1] = row("Moving", &["crates/new/kernel/src/lib.rs"]);
  tree.save_baseline();
  assert_eq!(tree.faults_against_base(), [""; 0]);
}

#[test]
fn a_reviewer_sees_each_new_exception() {
  let mut tree = Tree::new();
  tree.commit();
  tree.save_target("NewValue", &target(&[NEW_SOURCE], DOMAIN, &[]));
  tree.save_target("TimerFloor", &target(&[RUNTIME_SOURCE, NEW_SOURCE], KERNEL, &[]));
  tree.exceptions = vec![row("NewValue", &[NEW_SOURCE]), row("TimerFloor", &[KERNEL, NEW_SOURCE, RUNTIME_SOURCE])];
  tree.save_baseline();
  let report = tree.report(BaseChoice::Commit("HEAD".to_owned()));
  assert_eq!(report.faults, [""; 0]);
  let text = format!("{NEW_SOURCE}: new exception, review its reason: Stated reason. (#3844)");
  assert_eq!(report.warnings[1..], [
    warning("new-lean-kernel-exception", "NewValue", &text),
    warning("new-lean-kernel-exception", "TimerFloor", &text),
  ]);
}

#[test]
fn a_base_without_the_baseline_accepts_the_first_rows() {
  let tree = Tree::new();
  tree.remove(BASELINE);
  tree.commit();
  tree.save_baseline();
  let report = tree.report(BaseChoice::Commit("HEAD".to_owned()));
  assert_eq!(report.faults, [""; 0]);
  assert_eq!(report.warnings.iter().map(|warning| warning.rule).collect::<Vec<_>>(), ["lean-kernel-target"]);
}

#[test]
fn a_base_that_cannot_be_read_is_an_error() {
  let tree = Tree::new();
  tree.commit();
  for base in ["", "no-such-revision"] {
    let error = inspect(tree.root(), &BaseChoice::Commit(base.to_owned())).unwrap_err();
    assert!(
      error.starts_with(&format!("{BASELINE}: cannot read the list: cannot read git base '{base}': ")),
      "{error}"
    );
  }
}

#[test]
fn a_malformed_row_names_its_fault() {
  let mut tree = Tree::new();
  let fault = |key: &str, value: Value| {
    let mut bad = row("AskStart", &[KERNEL, DEBT_SOURCE]);
    bad[key] = value;
    bad
  };
  let keys = "migration_debt[0]: expected the keys ['issue', 'reason', 'sources', 'target']";
  let sources = "migration_debt[0]: sources must be a sorted list of one or more distinct paths";
  for (bad, expected) in [
    (json!("AskStart"), keys),
    (fault("waiver", json!(true)), keys),
    (fault("target", json!("")), "migration_debt[0]: target must be a non-empty string"),
    (fault("reason", json!("  ")), "migration_debt[0]: reason must be a non-empty string"),
    (fault("reason", json!(5)), "migration_debt[0]: reason must be a non-empty string"),
    (fault("issue", json!("3844")), "migration_debt[0]: issue must be \"#<number>\""),
    (fault("sources", json!([DEBT_SOURCE, KERNEL])), sources),
    (fault("sources", json!([KERNEL, KERNEL])), sources),
    (fault("sources", json!([KERNEL, 5])), sources),
    (fault("sources", json!([])), sources),
  ] {
    tree.debt = vec![bad];
    tree.save_baseline();
    assert_eq!(tree.error(), format!("{BASELINE}: cannot read the list: {expected}"));
  }
}

#[test]
fn a_target_has_one_row_in_a_list_and_a_source_one_list() {
  let mut tree = Tree::new();
  for (debt, expected) in [
    (
      vec![row("AskStart", &[KERNEL]), row("AskStart", &[DEBT_SOURCE])],
      "migration_debt targets must be sorted and distinct",
    ),
    (vec![row("TimerFloor", &[KERNEL])], "TimerFloor lists crates/actor/kernel in exceptions and in migration_debt"),
  ] {
    tree.debt = debt;
    tree.save_baseline();
    assert_eq!(tree.error(), format!("{BASELINE}: cannot read the list: {expected}"));
  }
}

#[test]
fn a_malformed_baseline_or_target_file_is_an_error() {
  let tree = Tree::new();
  for text in ["[]", "{", r#"{"exceptions": [], "migration_debt": {}}"#, r#"{"exceptions": []}"#] {
    tree.write(BASELINE, text);
    assert!(tree.error().starts_with(&format!("{BASELINE}: cannot read the list: ")), "{text}: {}", tree.error());
  }
  tree.remove(BASELINE);
  assert!(tree.error().starts_with(&format!("{BASELINE}: cannot read the list: ")), "{}", tree.error());
  tree.write("tools/lean/targets/Broken.json", "{");
  assert!(tree.error().starts_with("tools/lean/targets: cannot read targets: "), "{}", tree.error());
}

#[test]
fn arguments_choose_the_root_and_the_base() {
  let parse = |args: &[&str]| parse_args(&args.iter().map(ToString::to_string).collect::<Vec<_>>());
  let here = PathBuf::from(".");
  let commit = |base: &str| BaseChoice::Commit(base.to_owned());
  assert_eq!(parse(&[]), Some((here.clone(), BaseChoice::Detect)));
  assert_eq!(parse(&["--no-base"]), Some((here.clone(), BaseChoice::Skip)));
  assert_eq!(parse(&["--base", ""]), Some((here, commit(""))));
  assert_eq!(parse(&["--root=x", "--base=y"]), Some((PathBuf::from("x"), commit("y"))));
  assert_eq!(parse(&["--base", "y", "--root", "x"]), Some((PathBuf::from("x"), commit("y"))));
  for args in [&["--root"][..], &["--base"], &["--base", "--no-base"], &["--no-base", "--base", "y"], &["x", "y"], &[
    "--no-base=1",
  ]] {
    assert_eq!(parse(args), None, "{args:?}");
  }
}
