// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  process::{Command, Output},
};

use serde_json::{json, Value};
use tempfile::tempdir;

fn last_error(output: &Output) -> (Option<i32>, String) {
  let stderr = String::from_utf8_lossy(&output.stderr);
  (output.status.code(), stderr.lines().last().unwrap_or("").to_owned())
}

fn baseline(mbt: &str, filter: &str) -> (Option<i32>, String) {
  let root = tempdir().unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .args(["cargo-mutants", "baseline"])
    .current_dir(root.path())
    .env("CARGO_MUTANTS_MBT", mbt)
    .env("CARGO_MUTANTS_TEST_FILTER", filter)
    .output()
    .unwrap();
  last_error(&output)
}

#[test]
fn baseline_rejects_a_filter_cargo_reads_as_an_option_before_running_tests() {
  assert_eq!(
    baseline("true", "--help"),
    (Some(1), "cargo-mutants baseline: test_filter starts with '-', so Cargo would read it as an option".to_owned())
  );
  assert_eq!(
    baseline("false", "-q"),
    (Some(1), "cargo-mutants baseline: test_filter starts with '-', so Cargo would read it as an option".to_owned())
  );
}

#[test]
fn baseline_rejects_mbt_over_every_ignored_replay() {
  assert_eq!(
    baseline("true", ""),
    (
      Some(1),
      "cargo-mutants baseline: mbt=true needs a test_filter: every ignored replay takes about ten minutes".to_owned()
    )
  );
}

/// What the baseline measured, the job the plan guards, and the waits of the tests it lists.
struct Planned {
  passed:   u64,
  secs:     u64,
  mutants:  u64,
  shards:   u64,
  minutes:  u64,
  factor:   Option<&'static str>,
  /// (selected, wait) of each listed test.
  waits:    &'static [(bool, u64)],
}

const FULL_RUN: Planned = Planned {
  passed:  1657,
  secs:    11,
  mutants: 10713,
  shards:  64,
  minutes: 360,
  factor:  None,
  waits:   &[(true, 60), (false, 600)],
};

fn plan(p: &Planned) -> (Option<i32>, String, String) {
  let root = tempdir().unwrap();
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  fs::write(
    root.path().join(".github/workflows/mutants.yml"),
    format!("jobs:\n  shards:\n    runs-on: ubuntu-latest\n    timeout-minutes: {}\n", p.minutes),
  )
  .unwrap();
  let tests: Vec<Value> = p.waits.iter().map(|(selected, wait)| json!({"selected": selected, "wait": wait})).collect();
  fs::write(root.path().join("tests.json"), Value::Array(tests).to_string()).unwrap();
  let mut command = Command::new(env!("CARGO_BIN_EXE_xtask"));
  command
    .args(["cargo-mutants", "plan"])
    .current_dir(root.path())
    .env_remove("GITHUB_OUTPUT")
    .env_remove("FRAKTOR_TEST_TIME_FACTOR")
    .env("CARGO_MUTANTS_BASELINE_PASSED", p.passed.to_string())
    .env("CARGO_MUTANTS_BASELINE_SECS", p.secs.to_string())
    .env("CARGO_MUTANTS_MUTANTS", p.mutants.to_string())
    .env("CARGO_MUTANTS_SHARDS", p.shards.to_string())
    .env("CARGO_MUTANTS_TESTS", root.path().join("tests.json"))
    .env("CARGO_MUTANTS_BUDGET_JOB", "shards")
    .env("GITHUB_WORKFLOW_REF", "fraktor-io/fraktor-rs/.github/workflows/mutants.yml@refs/heads/branch");
  if let Some(factor) = p.factor {
    command.env("FRAKTOR_TEST_TIME_FACTOR", factor);
  }
  let output = command.output().unwrap();
  let (code, error) = last_error(&output);
  (code, error, String::from_utf8_lossy(&output.stdout).into_owned())
}

fn accepted(timeout: u64) -> (Option<i32>, String, String) {
  (Some(0), String::new(), format!("timeout={timeout}\n"))
}

fn refused(reason: &str) -> (Option<i32>, String, String) {
  (Some(1), format!("cargo-mutants plan: {reason}"), String::new())
}

const OVER_BUDGET: &str =
  "the largest shard cannot finish within the job's limit even if each mutant only reran the baseline tests";

#[test]
fn plan_derives_the_timeout_from_the_baseline_and_the_selected_waits() {
  assert_eq!(plan(&FULL_RUN), accepted(80), "the selected 60s wait plus 20s");
  assert_eq!(plan(&Planned { factor: Some("3"), ..FULL_RUN }), accepted(200), "the 60s wait dilated three times");
  assert_eq!(plan(&Planned { secs: 41, ..FULL_RUN }), accepted(205), "five times a long baseline");
}

#[test]
fn plan_takes_the_floor_from_the_selected_tests_only() {
  let counter_matrix = Planned {
    passed: 30,
    secs: 12,
    mutants: 36,
    shards: 1,
    minutes: 40,
    factor: Some("3"),
    waits: &[(true, 0), (false, 600)],
  };
  assert_eq!(plan(&counter_matrix), accepted(60), "the 600s MBT wait of an unselected test is not charged");
}

#[test]
fn plan_refuses_a_timeout_that_alone_exceeds_the_job_limit() {
  let counter_matrix = Planned {
    passed: 30,
    secs: 12,
    mutants: 36,
    shards: 1,
    minutes: 40,
    factor: Some("3"),
    waits: &[(true, 600)],
  };
  assert_eq!(
    plan(&counter_matrix),
    refused("one mutant's timeout alone exceeds the job's limit"),
    "1820s does not fit the 600s a 40-minute job leaves"
  );
}

#[test]
fn plan_refuses_a_run_whose_largest_shard_cannot_finish() {
  assert_eq!(plan(&Planned { passed: 1840, secs: 600, ..FULL_RUN }), refused(OVER_BUDGET), "600s x 168 mutants");
  assert_eq!(plan(&Planned { secs: 118, ..FULL_RUN }), refused(OVER_BUDGET), "168 mutants x 118s");
  assert_eq!(plan(&Planned { secs: 117, ..FULL_RUN }), accepted(585), "168 mutants x 117s");
  let counter_matrix = Planned { passed: 12, mutants: 40, shards: 1, minutes: 40, ..FULL_RUN };
  assert_eq!(plan(&Planned { secs: 15, ..counter_matrix }), accepted(80), "40 x 15s fits 600s");
  assert_eq!(plan(&Planned { secs: 16, ..counter_matrix }), refused(OVER_BUDGET), "40 x 16s does not");
}

#[test]
fn plan_refuses_no_tests_no_mutants_and_missing_measurements() {
  assert_eq!(plan(&Planned { passed: 0, ..FULL_RUN }), refused("the baseline ran no test, so every mutant would be missed"));
  assert_eq!(plan(&Planned { mutants: 0, ..FULL_RUN }), refused("the files select no mutant"));
}

#[test]
fn plan_reads_the_job_limit_from_the_workflow() {
  let root = tempdir().unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .args(["cargo-mutants", "plan"])
    .current_dir(root.path())
    .env("CARGO_MUTANTS_BASELINE_PASSED", "1")
    .env("CARGO_MUTANTS_BASELINE_SECS", "1")
    .env("CARGO_MUTANTS_MUTANTS", "1")
    .env("CARGO_MUTANTS_SHARDS", "1")
    .env("CARGO_MUTANTS_TESTS", root.path().join("tests.json"))
    .env("CARGO_MUTANTS_BUDGET_JOB", "shards")
    .env("GITHUB_WORKFLOW_REF", "o/r/.github/workflows/mutants.yml@refs/heads/b")
    .output()
    .unwrap();
  fs::write(root.path().join("tests.json"), "[]").unwrap();
  assert_eq!(last_error(&output).0, Some(1), "no tests file and no workflow file");
  fs::create_dir_all(root.path().join(".github/workflows")).unwrap();
  fs::write(root.path().join(".github/workflows/mutants.yml"), "jobs:\n  shards:\n    runs-on: ubuntu-latest\n").unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .args(["cargo-mutants", "plan"])
    .current_dir(root.path())
    .env("CARGO_MUTANTS_BASELINE_PASSED", "1")
    .env("CARGO_MUTANTS_BASELINE_SECS", "1")
    .env("CARGO_MUTANTS_MUTANTS", "1")
    .env("CARGO_MUTANTS_SHARDS", "1")
    .env("CARGO_MUTANTS_TESTS", root.path().join("tests.json"))
    .env("CARGO_MUTANTS_BUDGET_JOB", "shards")
    .env("GITHUB_WORKFLOW_REF", "o/r/.github/workflows/mutants.yml@refs/heads/b")
    .output()
    .unwrap();
  assert_eq!(
    last_error(&output),
    (Some(1), ".github/workflows/mutants.yml: job shards has no whole timeout-minutes".to_owned())
  );
}
