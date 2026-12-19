// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  process::{Command, Output},
  time::{SystemTime, UNIX_EPOCH},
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

/// When the job started, as the plan step reads CARGO_MUTANTS_JOB_STARTED.
#[derive(Clone, Copy)]
enum Started {
  /// This many seconds before the plan runs.
  Ago(u64),
  /// This many seconds after the plan runs.
  Ahead(u64),
  Missing,
}

/// What the baseline measured, the job the plan guards, and the waits of the tests it lists.
#[derive(Clone, Copy)]
struct Planned {
  passed:  u64,
  secs:    u64,
  rebuild: u64,
  mutants: u64,
  shards:  u64,
  minutes: u64,
  started: Started,
  factor:  Option<&'static str>,
  /// (selected, wait) of each listed test.
  waits:   &'static [(bool, u64)],
}

const FULL_RUN: Planned = Planned {
  passed:  1657,
  secs:    11,
  rebuild: 60,
  mutants: 10713,
  shards:  64,
  minutes: 360,
  started: Started::Ago(300),
  factor:  None,
  waits:   &[(true, 60), (false, 600)],
};

/// The mbt=true CounterMatrix run measured on ubuntu-latest: 30 tests in a 29s baseline, 36 mutants,
/// a 9s rebuild, and 135s of the 40-minute job used before the plan.
const COUNTER_MATRIX_MBT: Planned = Planned {
  passed:  30,
  secs:    29,
  rebuild: 9,
  mutants: 36,
  shards:  1,
  minutes: 40,
  started: Started::Ago(135),
  factor:  Some("3"),
  waits:   &[(true, 0), (false, 600)],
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
    .env_remove("CARGO_MUTANTS_JOB_STARTED")
    .env("CARGO_MUTANTS_BASELINE_PASSED", p.passed.to_string())
    .env("CARGO_MUTANTS_BASELINE_SECS", p.secs.to_string())
    .env("CARGO_MUTANTS_BASELINE_REBUILD", p.rebuild.to_string())
    .env("CARGO_MUTANTS_MUTANTS", p.mutants.to_string())
    .env("CARGO_MUTANTS_SHARDS", p.shards.to_string())
    .env("CARGO_MUTANTS_TESTS", root.path().join("tests.json"))
    .env("CARGO_MUTANTS_BUDGET_JOB", "shards")
    .env("GITHUB_WORKFLOW_REF", "fraktor-io/fraktor-rs/.github/workflows/mutants.yml@refs/heads/branch");
  let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs();
  match p.started {
    | Started::Ago(secs) => command.env("CARGO_MUTANTS_JOB_STARTED", (now - secs).to_string()),
    | Started::Ahead(secs) => command.env("CARGO_MUTANTS_JOB_STARTED", (now + secs).to_string()),
    | Started::Missing => &mut command,
  };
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
const UNREADABLE_CLOCK: &str = "the job's start time is missing, in the future, or past the job's limit";

#[test]
fn plan_passes_the_measured_mbt_counter_matrix_run() {
  // 36 x (29s + 9s) = 1368s of the 2400 - 135 - 300 = 1965s the 40-minute job has left.
  assert_eq!(plan(&COUNTER_MATRIX_MBT), accepted(145), "five times the 29s baseline");
  assert_eq!(plan(&Planned { mutants: 51, ..COUNTER_MATRIX_MBT }), accepted(145), "51 x 38s = 1938s still fits");
  assert_eq!(
    plan(&Planned { mutants: 52, ..COUNTER_MATRIX_MBT }),
    refused(OVER_BUDGET),
    "52 x 38s = 1976s would run past 40 minutes"
  );
  assert_eq!(
    plan(&Planned { rebuild: 60, ..COUNTER_MATRIX_MBT }),
    refused(OVER_BUDGET),
    "36 x (29s + 60s) = 3204s: the rebuild counts toward every mutant"
  );
}

#[test]
fn plan_derives_the_timeout_from_the_baseline_and_the_selected_waits() {
  assert_eq!(plan(&FULL_RUN), accepted(80), "the selected 60s wait plus 20s");
  assert_eq!(plan(&Planned { factor: Some("3"), ..FULL_RUN }), accepted(200), "the 60s wait dilated three times");
}

#[test]
fn plan_refuses_a_timeout_that_alone_exceeds_the_time_left() {
  let selected_mbt = Planned { waits: &[(true, 600)], started: Started::Ago(600), ..COUNTER_MATRIX_MBT };
  assert_eq!(
    plan(&selected_mbt),
    refused("one mutant's timeout alone exceeds the job's limit"),
    "1820s does not fit the 2400 - 600 - 300 = 1500s left"
  );
}

#[test]
fn plan_refuses_a_job_start_it_cannot_trust() {
  assert_eq!(plan(&Planned { started: Started::Missing, ..COUNTER_MATRIX_MBT }), refused(UNREADABLE_CLOCK));
  assert_eq!(plan(&Planned { started: Started::Ahead(3_600), ..COUNTER_MATRIX_MBT }), refused(UNREADABLE_CLOCK));
  assert_eq!(plan(&Planned { started: Started::Ago(2_500), ..COUNTER_MATRIX_MBT }), refused(UNREADABLE_CLOCK));
}

#[test]
fn plan_refuses_a_run_whose_largest_shard_cannot_finish() {
  assert_eq!(plan(&Planned { passed: 1840, secs: 600, ..FULL_RUN }), refused(OVER_BUDGET), "168 x 660s");
  assert_eq!(plan(&Planned { secs: 64, ..FULL_RUN }), accepted(320), "168 x (64s + 60s) = 20832s of 21000s left");
  assert_eq!(plan(&Planned { secs: 66, ..FULL_RUN }), refused(OVER_BUDGET), "168 x 126s = 21168s");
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
    .env("CARGO_MUTANTS_BASELINE_REBUILD", "1")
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
    .env("CARGO_MUTANTS_BASELINE_REBUILD", "1")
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
