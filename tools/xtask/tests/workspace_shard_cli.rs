// SPDX-License-Identifier: Apache-2.0
#![cfg(unix)]
//! The hand-over from the two shards of `check-tests-workspace` to `check-tests`, in a small
//! workspace: each shard builds its half with the real Cargo and leaves a report and an inventory,
//! and the join of both feeds `scripts/mbt_test_selection.py`. Only nextest is a stand-in.

use std::{
  env, fs,
  path::{Path, PathBuf},
  process::{Command, Output},
};

use serde_json::{json, Map, Value};
use tempfile::TempDir;
use workflow_verify::xtask_cli;

#[path = "merge_group_split/repository.rs"]
mod repository;
#[path = "merge_group_split/workspace.rs"]
mod workspace;

const STUBS: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/check-runner-stubs/workspace-shard");
const SELECTION_CHECK: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../scripts/mbt_test_selection.py");
const PORT_STEP: &str = "cargo test (port contracts with tokio)";
/// Package, kind, target and test of each half.
const HALVES: [&[[&str; 4]]; 2] =
  [&[["plain", "lib", "plain", "unit"], ["wide", "lib", "wide", "unit"], ["wide", "test", "c_first", "c"]], &[
    ["held", "test", "a_only", "a"],
    ["held", "test", "integration", "a"],
    ["plain", "test", "b_first", "b"],
    ["plain", "test", "integration", "b"],
  ]];
const SELECTIONS: [&str; 2] =
  ["--workspace --exclude held --lib --test c_first", "--workspace --test a_only --test b_first --test integration"];

struct Handover {
  root:      TempDir,
  artifacts: TempDir,
}

impl Handover {
  fn new() -> Self {
    let root = workspace::workspace();
    let register = |id: &str, step: &str, package: &str, target: &str, test: &str| {
      let row = json!({
        "spec": "specs/demo.qnt", "job": "check", "step": step, "package": package, "target": target, "test": test
      });
      workspace::write(root.path(), &format!("mbt-replays/{id}.json"), &row.to_string());
    };
    register("first-half", "cargo test", "wide", "c_first", "c");
    register("second-half", "cargo test", "held", "integration", "a");
    register("feature", PORT_STEP, "wide", "needs_x", "x");
    workspace::write(root.path(), "ledger/mbt-targets/demo.json", r#"{"replay": "first-half"}"#);
    repository::commit(root.path(), "first");
    Self { root, artifacts: tempfile::tempdir().unwrap() }
  }

  fn artifact(&self, name: &str) -> PathBuf {
    self.artifacts.path().join(name)
  }

  fn xtask(&self, args: &[&str]) -> Command {
    let search = env::join_paths(
      [PathBuf::from(STUBS)].into_iter().chain(env::split_paths(&env::var_os("PATH").unwrap_or_default())),
    );
    let mut command = xtask_cli();
    command
      .current_dir(self.root.path())
      .args(args)
      .env("PATH", search.unwrap())
      .env("REAL_CARGO", env!("CARGO"))
      .env("RECORD", self.artifact("calls"))
      .env("ANSWERS", self.artifacts.path())
      .env("CARGO_NET_OFFLINE", "true");
    command
  }

  /// The calls since the last time, without the questions for a unit graph.
  fn builds(&self) -> Vec<String> {
    let calls = fs::read_to_string(self.artifact("calls")).unwrap_or_default();
    let _removed = fs::remove_file(self.artifact("calls"));
    calls.lines().filter(|call| !call.contains("--unit-graph")).map(str::to_owned).collect()
  }

  fn shard(&self, number: usize, nextest_status: &str) -> Output {
    self.answer_as_nextest(HALVES[number - 1]);
    self
      .xtask(&[
        "check-run",
        "--workspace-shard",
        &format!("{number}/2"),
        "--shard-report",
        self.artifact(&format!("shard-{number}.json")).to_str().unwrap(),
        "--shard-inventory",
        self.artifact(&format!("cargo-inventory-{number}.json")).to_str().unwrap(),
      ])
      .env("NEXTEST_STATUS", nextest_status)
      .output()
      .unwrap()
  }

  fn answer_as_nextest(&self, half: &[[&str; 4]]) {
    let mut suites = Map::new();
    let mut events = String::new();
    for [package, kind, target, test] in half {
      let case = json!({"kind": "test", "ignored": false, "filter-match": {"status": "matches"}});
      let suite = json!({
        "package-name": package, "kind": kind, "binary-name": target, "status": "listed", "testcases": {*test: case}
      });
      suites.insert(format!("{package}::{target}"), suite);
      for event in ["started", "ok"] {
        let name = format!("{package}::{target}${test}");
        events.push_str(&format!("{}\n", json!({"type": "test", "event": event, "name": name})));
      }
    }
    fs::write(self.artifact("list.json"), json!({"test-count": half.len(), "rust-suites": suites}).to_string())
      .unwrap();
    fs::write(self.artifact("run.jsonl"), events).unwrap();
  }

  /// Both shards, and the list that a feature test step of shard 1 writes.
  fn run_shards(&self) {
    for number in [1, 2] {
      let output = self.shard(number, "0");
      assert!(output.status.success(), "shard {number}: {}", stderr(&output));
    }
    let list = json!({
      "job": "check", "step": PORT_STEP, "command": ["cargo", "test"], "error": null,
      "binaries": [{
        "package": "wide", "manifest": "wide/Cargo.toml", "target": "needs_x", "kinds": ["test"], "listed": true,
        "mode": "normal", "compiled": ["x"], "ignored": [], "selected": ["x"]
      }]
    });
    fs::create_dir(self.artifact("lists")).unwrap();
    fs::write(self.artifact("lists/feature.json"), list.to_string()).unwrap();
  }

  /// The steps `check-inventory`, `check-run` and `MBT replays are selected`, in the order of
  /// `check-tests`. The first one that fails ends the job.
  fn check_tests(&self) -> Result<(), String> {
    let path = |name: &str| self.artifact(name).to_str().unwrap().to_owned();
    let joined = path("cargo-inventory.json");
    let workspace_list = path("lists/workspace.json");
    let _earlier = (fs::remove_file(&joined), fs::remove_file(&workspace_list));
    let inventories =
      ["check-inventory", "--merge-shards", &joined, &path("cargo-inventory-1.json"), &path("cargo-inventory-2.json")];
    let reports = [
      "check-run",
      "--merge-shards",
      "--inventory",
      &joined,
      &workspace_list,
      &path("shard-1.json"),
      &path("shard-2.json"),
    ];
    for args in [&inventories[..], &reports[..]] {
      let output = self.xtask(args).output().unwrap();
      if !output.status.success() {
        return Err(stderr(&output));
      }
    }
    let output = Command::new("python3")
      .arg(SELECTION_CHECK)
      .args(["--root", self.root.path().to_str().unwrap(), "--lists", &path("lists"), "--job", "check"])
      .args(["check", "--scope", "product"])
      .env_remove("GITHUB_STEP_SUMMARY")
      .output()
      .unwrap();
    if output.status.success() {
      Ok(())
    } else {
      Err(stderr(&output))
    }
  }

  fn rejected(&self, expected: &str) {
    let error = self.check_tests().unwrap_err();
    assert!(error.contains(expected), "expected `{expected}`: {error}");
  }

  /// Runs `check-tests` without one artifact, or with an edited one, and puts it back.
  fn with(&self, name: &str, edit: Option<&dyn Fn(&mut Value)>, expected: &str) {
    let path = self.artifact(name);
    let original = fs::read_to_string(&path).unwrap();
    match edit {
      | Some(edit) => {
        let mut value = serde_json::from_str(&original).unwrap();
        edit(&mut value);
        fs::write(&path, value.to_string()).unwrap();
      },
      | None => fs::remove_file(&path).unwrap(),
    }
    self.rejected(expected);
    fs::write(&path, original).unwrap();
  }
}

fn stderr(output: &Output) -> String {
  String::from_utf8(output.stderr.clone()).unwrap()
}

fn read(path: &Path) -> Value {
  serde_json::from_str(&fs::read_to_string(path).unwrap()).unwrap()
}

#[test]
fn each_shard_builds_and_runs_its_own_half() {
  let handover = Handover::new();
  for (number, selection) in (1..).zip(SELECTIONS) {
    let output = handover.shard(number, "0");
    assert!(output.status.success(), "shard {number}: {}", stderr(&output));
    let mut wanted = vec![
      format!("nextest list --locked {selection} --message-format json"),
      format!("test --locked {selection} --no-run --message-format=json"),
      format!(
        "nextest run --locked {selection} --no-fail-fast --retries 0 --no-tests=pass --message-format libtest-json-plus"
      ),
    ];
    if number == 1 {
      wanted.insert(0, "build --workspace --lib --examples --profile test --locked".to_owned());
    }
    assert_eq!(handover.builds(), wanted, "shard {number}");
    let inventory = read(&handover.artifact(&format!("cargo-inventory-{number}.json")));
    assert_eq!(inventory["shard"], number);
    let listed: Vec<_> = inventory["binaries"].as_array().unwrap().iter().collect();
    assert_eq!(listed.len(), HALVES[number - 1].len());
    for [package, kind, target, test] in HALVES[number - 1] {
      assert!(
        listed.iter().any(|binary| {
          binary["package"] == *package
            && binary["kinds"] == json!([kind])
            && binary["target"] == *target
            && binary["selected"] == json!([test])
        }),
        "shard {number} does not list {package} {target}"
      );
    }
  }
}

#[test]
fn a_failed_test_leaves_no_evidence() {
  let handover = Handover::new();
  let output = handover.shard(2, "100");
  assert_eq!(output.status.code(), Some(1));
  assert!(stderr(&output).contains("exited exit status: 100"), "{}", stderr(&output));
  assert!(!handover.artifact("shard-2.json").exists());
  assert!(!handover.artifact("cargo-inventory-2.json").exists());
}

/// The job has two shards, whatever `merge-group-tests` has.
#[test]
fn a_shard_of_another_number_of_shards_is_refused() {
  let handover = Handover::new();
  let output = handover
    .xtask(&["check-run", "--workspace-shard", "3/4", "--shard-report", "report", "--shard-inventory", "inventory"])
    .output()
    .unwrap();
  assert_eq!(output.status.code(), Some(1));
  let refusal = r#"shard "3/4": check-tests-workspace has 2 shards"#;
  assert!(stderr(&output).contains(refusal), "{}", stderr(&output));
  assert_eq!(fs::read_to_string(handover.artifact("calls")).unwrap_or_default(), "");
}

#[test]
fn a_shard_stops_before_its_tests_when_nextest_lists_another_half() {
  let handover = Handover::new();
  handover.answer_as_nextest(HALVES[0]);
  let output = handover
    .xtask(&["check-run", "--workspace-shard", "2/2", "--shard-report", "report", "--shard-inventory", "inventory"])
    .output()
    .unwrap();
  assert_eq!(output.status.code(), Some(1));
  assert!(stderr(&output).contains("unexpected binary"), "{}", stderr(&output));
  assert!(!handover.builds().iter().any(|call| call.starts_with("nextest run")));
}

#[test]
fn check_tests_accepts_both_halves_and_nothing_less() {
  let handover = Handover::new();
  handover.run_shards();
  handover.builds();
  handover.check_tests().unwrap();
  assert_eq!(handover.builds(), [""; 0], "check-tests must not build");
  let workspace = read(&handover.artifact("lists/workspace.json"));
  assert_eq!(workspace["command"], json!(["cargo", "test", "--locked", "--workspace"]));
  assert_eq!(workspace["binaries"].as_array().unwrap().len(), 7);

  let absent = "shard inventories: Absent: 1 absent, 0 unplanned, ";
  handover.with("cargo-inventory-1.json", None, &format!("{absent}3 missing\n  absent: the inventory of shard 1"));
  handover.with("cargo-inventory-2.json", None, &format!("{absent}4 missing\n  absent: the inventory of shard 2"));
  handover.with("shard-1.json", None, "No such file or directory");
  handover.with("shard-2.json", None, "No such file or directory");
  handover.with("lists/feature.json", None, "`cargo test (port contracts with tokio)`");

  let forget = |target: &'static str| {
    move |inventory: &mut Value| {
      inventory["binaries"].as_array_mut().unwrap().retain(|binary| binary["target"] != target);
    }
  };
  handover.with("cargo-inventory-1.json", Some(&forget("c_first")), "missing in shard 1: wide c_first (test)");
  handover.with("cargo-inventory-2.json", Some(&forget("a_only")), "missing in shard 2: held a_only (test)");
  handover.with(
    "cargo-inventory-2.json",
    Some(&|inventory| {
      let only = &mut inventory["binaries"].as_array_mut().unwrap()[0];
      only["target"] = json!("unknown");
    }),
    "unplanned in shard 2: ",
  );
  handover.with(
    "cargo-inventory-2.json",
    Some(&|inventory| inventory["shard"] = json!(1)),
    "cargo-inventory-2.json is the inventory of shard 1",
  );
  handover.with(
    "shard-2.json",
    Some(&|report| {
      report["passed"].as_array_mut().unwrap().pop();
    }),
    "incomplete shard merge: 1 missing passes",
  );
  handover.check_tests().unwrap();

  repository::commit(handover.root.path(), "second");
  handover.rejected("shard inventory revision mismatch");
}
