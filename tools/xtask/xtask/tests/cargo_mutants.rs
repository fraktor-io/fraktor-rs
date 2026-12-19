// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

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

fn plan(env: &[(&str, &str)]) -> (Option<i32>, String, String) {
  let root = tempdir().unwrap();
  let mut command = Command::new(env!("CARGO_BIN_EXE_xtask"));
  command
    .args(["cargo-mutants", "plan"])
    .current_dir(root.path())
    .env_remove("GITHUB_OUTPUT")
    .env_remove("CARGO_MUTANTS_MBT")
    .env_remove("FRAKTOR_TEST_TIME_FACTOR");
  for (key, value) in env {
    command.env(key, value);
  }
  let output = command.output().unwrap();
  let (code, error) = last_error(&output);
  (code, error, String::from_utf8_lossy(&output.stdout).into_owned())
}

fn planned(passed: &str, secs: &str, mutants: &str) -> (Option<i32>, String, String) {
  plan(&[
    ("CARGO_MUTANTS_BASELINE_PASSED", passed),
    ("CARGO_MUTANTS_BASELINE_SECS", secs),
    ("CARGO_MUTANTS_MUTANTS", mutants),
    ("CARGO_MUTANTS_SHARDS", "64"),
    ("CARGO_MUTANTS_JOB_MINUTES", "360"),
  ])
}

#[test]
fn plan_derives_the_timeout_of_a_run_that_fits() {
  assert_eq!(planned("1657", "11", "10713"), (Some(0), String::new(), "timeout=80\n".to_owned()));
  let dilated = [
    ("CARGO_MUTANTS_BASELINE_PASSED", "1657"),
    ("CARGO_MUTANTS_BASELINE_SECS", "25"),
    ("CARGO_MUTANTS_MUTANTS", "10713"),
    ("CARGO_MUTANTS_SHARDS", "64"),
    ("CARGO_MUTANTS_JOB_MINUTES", "360"),
    ("FRAKTOR_TEST_TIME_FACTOR", "3"),
  ];
  assert_eq!(plan(&dilated), (Some(0), String::new(), "timeout=200\n".to_owned()), "the 60s wait at factor 3");
  let mut mbt = dilated.to_vec();
  mbt.push(("CARGO_MUTANTS_MBT", "true"));
  assert_eq!(plan(&mbt), (Some(0), String::new(), "timeout=1820\n".to_owned()), "the 600s MBT wait at factor 3");
}

#[test]
fn plan_refuses_a_run_whose_largest_shard_cannot_finish() {
  let over = "cargo-mutants plan: the largest shard cannot finish within the job's limit even if each mutant only reran \
              the baseline tests";
  assert_eq!(planned("1840", "600", "10713"), (Some(1), over.to_owned(), String::new()), "mbt=true with test_filter=kernel");
  assert_eq!(planned("1657", "118", "10713"), (Some(1), over.to_owned(), String::new()), "168 mutants x 118s");
  assert_eq!(planned("1657", "117", "10713"), (Some(0), String::new(), "timeout=585\n".to_owned()), "168 mutants x 117s");
}

#[test]
fn plan_measures_the_budget_against_the_job_limit() {
  let counter_matrix = |secs: &'static str| {
    plan(&[
      ("CARGO_MUTANTS_BASELINE_PASSED", "12"),
      ("CARGO_MUTANTS_BASELINE_SECS", secs),
      ("CARGO_MUTANTS_MUTANTS", "40"),
      ("CARGO_MUTANTS_SHARDS", "1"),
      ("CARGO_MUTANTS_JOB_MINUTES", "40"),
    ])
  };
  assert_eq!(counter_matrix("15"), (Some(0), String::new(), "timeout=80\n".to_owned()), "40 x 15s fits 10 minutes");
  assert_eq!(
    counter_matrix("16").1,
    "cargo-mutants plan: the largest shard cannot finish within the job's limit even if each mutant only reran the \
     baseline tests",
    "40 x 16s does not fit the 10 minutes a 40-minute job leaves"
  );
}

#[test]
fn plan_refuses_no_tests_no_mutants_and_missing_measurements() {
  assert_eq!(
    planned("0", "3", "10713"),
    (Some(1), "cargo-mutants plan: the baseline ran no test, so every mutant would be missed".to_owned(), String::new())
  );
  assert_eq!(
    planned("1657", "11", "0"),
    (Some(1), "cargo-mutants plan: the files select no mutant".to_owned(), String::new())
  );
  assert_eq!(
    planned("1657", "", "10713"),
    (Some(1), "CARGO_MUTANTS_BASELINE_SECS must be a whole number, got \"\"".to_owned(), String::new())
  );
}

/// The longest `dilated(Duration::from_secs(N))` in the actor-kernel sources, split into the MBT
/// replay files and the rest.
fn longest_dilated_waits() -> (u64, u64) {
  let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../crates/fraktor-actor-kernel/src");
  let mut pending = vec![root];
  let (mut plain, mut mbt) = (0, 0);
  while let Some(dir) = pending.pop() {
    for entry in fs::read_dir(&dir).unwrap() {
      let path = entry.unwrap().path();
      if path.is_dir() {
        pending.push(path);
        continue;
      }
      let name = path.file_name().unwrap().to_string_lossy().into_owned();
      if !name.ends_with(".rs") {
        continue;
      }
      let text = fs::read_to_string(&path).unwrap();
      for piece in text.split("dilated(Duration::from_secs(").skip(1) {
        let digits: String = piece.chars().take_while(|c| c.is_ascii_digit() || *c == '_').filter(|c| *c != '_').collect();
        let secs = digits.parse::<u64>().unwrap();
        let longest = if name.contains("mbt") { &mut mbt } else { &mut plain };
        *longest = (*longest).max(secs);
      }
    }
  }
  (plain, mbt)
}

#[test]
fn minimum_timeout_covers_the_longest_dilated_wait() {
  use workflows_domain::cargo_mutants::{LONGEST_MBT_WAIT_SECS, LONGEST_TEST_WAIT_SECS};
  let (plain, mbt) = longest_dilated_waits();
  assert_eq!(plain, LONGEST_TEST_WAIT_SECS, "update LONGEST_TEST_WAIT_SECS to the longest test wait");
  assert_eq!(mbt, LONGEST_MBT_WAIT_SECS, "update LONGEST_MBT_WAIT_SECS to the longest MBT wait");
}
