// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::Path,
  process::{Command, Output},
};

use serde_json::{json, Value};
use tempfile::tempdir;

/// One shard artifact in the shape cargo-mutants 27.1.0 writes: `mutants.json` lists the
/// shard's mutants, and `outcomes.json` holds one `Mutant` entry per tested mutant.
struct Shard {
  dir: u64,
  index: u64,
  shards: u64,
  exit: u64,
  listed: u64,
  outcomes: Option<Outcomes>,
}

#[derive(Clone, Copy)]
struct Outcomes {
  entries: u64,
  total: u64,
  caught: u64,
  missed: u64,
  timeout: u64,
  unviable: u64,
}

fn tested(caught: u64, missed: u64, timeout: u64, unviable: u64) -> Outcomes {
  let total = caught + missed + timeout + unviable;
  Outcomes { entries: total, total, caught, missed, timeout, unviable }
}

fn shard(index: u64, shards: u64, exit: u64, outcomes: Option<Outcomes>) -> Shard {
  let listed = outcomes.map_or(0, |o| o.entries);
  Shard { dir: index, index, shards, exit, listed, outcomes }
}

fn write(root: &Path, s: &Shard) {
  let dir = root.join("cargo-mutants-shards").join(format!("cargo-mutants-shard-{}", s.dir));
  fs::create_dir_all(dir.join("mutants.out")).unwrap();
  fs::write(dir.join("shard.txt"), format!("{}/{}\n", s.index, s.shards)).unwrap();
  fs::write(dir.join("exit-code.txt"), format!("{}\n", s.exit)).unwrap();
  let mutant = |n: u64| json!({"name": format!("mutant {n}"), "file": "src/lib.rs"});
  let listed: Vec<Value> = (0..s.listed).map(mutant).collect();
  fs::write(dir.join("mutants.out/mutants.json"), Value::Array(listed).to_string()).unwrap();
  if let Some(o) = s.outcomes {
    let entries: Vec<Value> =
      (0..o.entries).map(|n| json!({"scenario": {"Mutant": mutant(n)}, "summary": "CaughtMutant"})).collect();
    let value = json!({
      "outcomes": entries,
      "total_mutants": o.total,
      "caught": o.caught,
      "missed": o.missed,
      "timeout": o.timeout,
      "unviable": o.unviable,
      "success": 0,
      "cargo_mutants_version": "27.1.0",
    });
    fs::write(dir.join("mutants.out/outcomes.json"), value.to_string()).unwrap();
  }
}

fn aggregate_with(root: &Path, baseline: &str, shards_result: Option<&str>, shards: u64) -> Output {
  let mut command = Command::new(env!("CARGO_BIN_EXE_xtask"));
  command
    .args(["cargo-mutants", "aggregate"])
    .env("CARGO_MUTANTS_BASELINE_RESULT", baseline)
    .env_remove("CARGO_MUTANTS_SHARDS_RESULT")
    .env_remove("GITHUB_STEP_SUMMARY")
    .env("CARGO_MUTANTS_SHARDS", shards.to_string())
    .env("CARGO_MUTANTS_SHARDS_DIR", root.join("cargo-mutants-shards"));
  if let Some(result) = shards_result {
    command.env("CARGO_MUTANTS_SHARDS_RESULT", result);
  }
  command.output().unwrap()
}

fn aggregate(root: &Path, shards: u64) -> Output {
  aggregate_with(root, "success", Some("success"), shards)
}

fn last_error(output: &Output) -> (Option<i32>, String) {
  let stderr = String::from_utf8_lossy(&output.stderr);
  (output.status.code(), stderr.lines().last().unwrap_or("").to_owned())
}

fn judged(shards: &[Shard], expected: u64) -> (Option<i32>, String) {
  let root = tempdir().unwrap();
  for s in shards {
    write(root.path(), s);
  }
  last_error(&aggregate(root.path(), expected))
}

fn rejected(message: &str) -> (Option<i32>, String) {
  (Some(1), format!("cargo-mutants aggregate: {message}"))
}

#[test]
fn aggregate_accepts_caught_and_unviable_mutants_across_every_shard() {
  let root = tempdir().unwrap();
  write(root.path(), &shard(0, 2, 0, Some(tested(2, 0, 0, 1))));
  write(root.path(), &shard(1, 2, 0, None));
  let output = aggregate(root.path(), 2);
  assert_eq!(last_error(&output), (Some(0), String::new()));
  let stdout = String::from_utf8_lossy(&output.stdout);
  assert!(stdout.contains("0 | clean | 3 | 2 | 0 | 0 | 1"), "{stdout}");
  assert!(stdout.contains("1 | empty | 0 | 0 | 0 | 0 | 0"), "{stdout}");
}

#[test]
fn aggregate_names_missed_and_timed_out_mutants() {
  assert_eq!(judged(&[shard(0, 1, 2, Some(tested(1, 1, 0, 0)))], 1), rejected("one or more mutants were missed"));
  assert_eq!(judged(&[shard(0, 1, 3, Some(tested(1, 0, 1, 0)))], 1), rejected("one or more mutants timed out"));
  assert_eq!(
    judged(&[shard(0, 1, 3, Some(tested(0, 1, 1, 0)))], 1),
    rejected("one or more mutants timed out"),
    "cargo-mutants exits 3 when a mutant both timed out and another was missed"
  );
}

#[test]
fn aggregate_rejects_an_exit_code_that_disagrees_with_the_outcomes() {
  for exit in [2, 3] {
    assert_eq!(
      judged(&[shard(0, 1, exit, Some(tested(2, 0, 0, 0)))], 1),
      rejected("a shard's exit code disagrees with its outcomes"),
      "exit {exit} with no missed or timed-out mutant"
    );
  }
  assert_eq!(
    judged(&[shard(0, 1, 0, Some(tested(1, 1, 0, 0)))], 1),
    rejected("a shard's exit code disagrees with its outcomes"),
    "exit 0 with a missed mutant"
  );
  assert_eq!(
    judged(&[shard(0, 1, 2, None)], 1),
    rejected("mutant outcomes do not add up"),
    "exit 2 without outcomes.json"
  );
}

#[test]
fn aggregate_checks_each_shard_before_summing() {
  let unrecorded = Shard {
    listed: 1,
    outcomes: Some(Outcomes { entries: 0, total: 0, caught: 0, missed: 0, timeout: 0, unviable: 0 }),
    ..shard(0, 2, 0, None)
  };
  assert_eq!(
    judged(&[unrecorded, shard(1, 2, 0, Some(tested(3, 0, 0, 0)))], 2),
    rejected("mutant outcomes do not add up"),
    "a listed mutant without an outcome"
  );
  let counted = |index, caught| Shard {
    listed: 3,
    outcomes: Some(Outcomes { entries: 3, total: 3, caught, missed: 0, timeout: 0, unviable: 0 }),
    ..shard(index, 2, 0, None)
  };
  let (short, long) = (counted(0, 2), counted(1, 4));
  assert_eq!(judged(&[short, long], 2), rejected("mutant outcomes do not add up"), "one short and one long shard");
  let listed_more = Shard { listed: 4, ..shard(0, 1, 0, Some(tested(3, 0, 0, 0))) };
  assert_eq!(judged(&[listed_more], 1), rejected("mutant outcomes do not add up"), "four listed, three tested");
}

#[test]
fn aggregate_rejects_a_shard_job_that_did_not_succeed() {
  for result in ["failure", "cancelled", "skipped"] {
    let root = tempdir().unwrap();
    write(root.path(), &shard(0, 1, 0, Some(tested(1, 0, 0, 0))));
    assert_eq!(
      last_error(&aggregate_with(root.path(), "success", Some(result), 1)),
      rejected("a shard job did not succeed"),
      "every artifact arrived but the shards job ended {result}"
    );
  }
  let root = tempdir().unwrap();
  write(root.path(), &shard(0, 1, 0, Some(tested(1, 0, 0, 0))));
  assert_eq!(
    last_error(&aggregate_with(root.path(), "success", None, 1)),
    (Some(1), "CARGO_MUTANTS_SHARDS_RESULT: environment variable not found".to_owned())
  );
  assert_eq!(
    last_error(&aggregate_with(root.path(), "success", Some("neutral"), 1)),
    (Some(1), "CARGO_MUTANTS_SHARDS_RESULT must be a job result, got \"neutral\"".to_owned())
  );
}

#[test]
fn aggregate_rejects_baseline_missing_shard_and_failed_shard() {
  let root = tempdir().unwrap();
  assert_eq!(
    last_error(&aggregate_with(root.path(), "failure", Some("skipped"), 2)),
    rejected("baseline failed"),
    "a failed baseline skips the shards, so no artifact arrives"
  );
  write(root.path(), &shard(0, 2, 0, Some(tested(1, 0, 0, 0))));
  assert_eq!(last_error(&aggregate(root.path(), 2)), rejected("a shard artifact is missing"));
  write(root.path(), &shard(1, 2, 1, None));
  assert_eq!(last_error(&aggregate(root.path(), 2)), rejected("a shard failed"));
}

#[test]
fn aggregate_rejects_no_mutants() {
  assert_eq!(judged(&[shard(0, 1, 0, None)], 1), rejected("no mutants were tested"));
}

#[test]
fn aggregate_rejects_unexpected_shard_count_and_duplicate_shards() {
  let other_count = Shard { dir: 1, ..shard(1, 1, 0, Some(tested(1, 0, 0, 0))) };
  assert_eq!(judged(&[shard(0, 1, 0, Some(tested(1, 0, 0, 0))), other_count], 1), rejected("unexpected shard count"));
  let duplicate = Shard { dir: 1, ..shard(0, 1, 0, Some(tested(1, 0, 0, 0))) };
  assert_eq!(judged(&[shard(0, 1, 0, Some(tested(1, 0, 0, 0))), duplicate], 1), rejected("unexpected shard count"));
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

#[test]
fn shard_rejects_a_missing_timeout() {
  let root = tempdir().unwrap();
  let output = Command::new(env!("CARGO_BIN_EXE_xtask"))
    .args(["cargo-mutants", "shard"])
    .current_dir(root.path())
    .env("CARGO_MUTANTS_SHARD", "0/64")
    .env("CARGO_MUTANTS_OUTPUT", root.path().join("out"))
    .env("CARGO_MUTANTS_TIMEOUT", "")
    .output()
    .unwrap();
  assert_eq!(
    last_error(&output),
    (Some(1), "CARGO_MUTANTS_TIMEOUT must be a positive number of seconds, got \"\"".to_owned())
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
    ("FRAKTOR_TEST_TIME_FACTOR", "3"),
  ];
  assert_eq!(plan(&dilated), (Some(0), String::new(), "timeout=200\n".to_owned()), "the 60s wait at factor 3");
  let mut mbt = dilated.to_vec();
  mbt.push(("CARGO_MUTANTS_MBT", "true"));
  assert_eq!(plan(&mbt), (Some(0), String::new(), "timeout=1820\n".to_owned()), "the 600s MBT wait at factor 3");
}

#[test]
fn plan_refuses_a_run_whose_largest_shard_cannot_finish() {
  let over = "cargo-mutants plan: the largest shard needs more than 330 minutes even if each mutant only reran the \
              baseline tests";
  assert_eq!(planned("1840", "600", "10713"), (Some(1), over.to_owned(), String::new()), "mbt=true with test_filter=kernel");
  assert_eq!(planned("1657", "118", "10713"), (Some(1), over.to_owned(), String::new()), "168 mutants x 118s");
  assert_eq!(planned("1657", "117", "10713"), (Some(0), String::new(), "timeout=585\n".to_owned()), "168 mutants x 117s");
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

#[test]
fn aggregate_rejects_shards_whose_every_mutant_was_unviable() {
  assert_eq!(
    judged(&[shard(0, 2, 0, Some(tested(0, 0, 0, 3))), shard(1, 2, 0, Some(tested(0, 0, 0, 2)))], 2),
    rejected("no mutants were tested")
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
