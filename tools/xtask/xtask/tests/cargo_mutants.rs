// SPDX-License-Identifier: Apache-2.0
use std::{
  fs,
  path::{Path, PathBuf},
  process::{Command, Output},
};

use serde_json::json;
use tempfile::tempdir;

fn write_shard_at(
  root: &Path,
  directory: u64,
  shard: u64,
  shards: u64,
  exit: i64,
  mutant: Option<(u64, u64, u64, u64, u64)>,
) -> PathBuf {
  let dir = root.join(format!("cargo-mutants-shard-{directory}"));
  fs::create_dir_all(dir.join("mutants.out")).unwrap();
  fs::write(dir.join("shard.txt"), format!("{shard}/{shards}\n")).unwrap();
  fs::write(dir.join("exit-code.txt"), format!("{exit}\n")).unwrap();
  match mutant {
    | Some((total, caught, missed, timeout, unviable)) => {
      let value = json!({
        "outcomes": [],
        "total_mutants": total,
        "caught": caught,
        "missed": missed,
        "timeout": timeout,
        "unviable": unviable,
        "success": 0,
      });
      fs::write(dir.join("mutants.out/outcomes.json"), value.to_string()).unwrap();
    },
    | None => fs::write(dir.join("mutants.out/mutants.json"), "[]").unwrap(),
  }
  dir
}

fn write_shard(
  root: &Path,
  shard: u64,
  shards: u64,
  exit: i64,
  mutant: Option<(u64, u64, u64, u64, u64)>,
) -> PathBuf {
  write_shard_at(root, shard, shard, shards, exit, mutant)
}

fn aggregate(root: &Path, baseline: &str, shards: u64) -> Output {
  Command::new(env!("CARGO_BIN_EXE_xtask"))
    .args(["cargo-mutants", "aggregate"])
    .env("CARGO_MUTANTS_BASELINE_RESULT", baseline)
    .env("CARGO_MUTANTS_SHARDS", shards.to_string())
    .env("CARGO_MUTANTS_SHARDS_DIR", root.join("cargo-mutants-shards"))
    .output()
    .unwrap()
}

fn failure(output: &Output) -> (Option<i32>, String) {
  let stderr = String::from_utf8_lossy(&output.stderr);
  (output.status.code(), stderr.lines().next().unwrap_or("").to_owned())
}

#[test]
fn aggregate_accepts_caught_and_unviable_mutants_across_every_shard() {
  let root = tempdir().unwrap();
  let shards = root.path().join("cargo-mutants-shards");
  write_shard(&shards, 0, 2, 0, Some((3, 2, 0, 0, 1)));
  write_shard(&shards, 1, 2, 0, None);
  let output = aggregate(root.path(), "success", 2);
  assert_eq!(failure(&output), (Some(0), String::new()));
  let stdout = String::from_utf8_lossy(&output.stdout);
  assert!(stdout.contains("all | 3 | 2 | 0 | 0 | 1"), "{stdout}");
}

#[test]
fn aggregate_rejects_missed_and_timed_out_mutants() {
  for (counts, exit, expected) in [
    ((2, 1, 1, 0, 0), 2, "cargo-mutants aggregate: one or more mutants were missed"),
    ((2, 1, 0, 1, 0), 3, "cargo-mutants aggregate: one or more mutants timed out"),
  ] {
    let root = tempdir().unwrap();
    let shards = root.path().join("cargo-mutants-shards");
    write_shard(&shards, 0, 1, exit, Some(counts));
    assert_eq!(failure(&aggregate(root.path(), "success", 1)), (Some(1), expected.to_owned()));
  }
}

#[test]
fn aggregate_rejects_baseline_missing_shard_and_failed_shard() {
  let root = tempdir().unwrap();
  let shards = root.path().join("cargo-mutants-shards");
  write_shard(&shards, 0, 2, 0, Some((1, 1, 0, 0, 0)));
  assert_eq!(
    failure(&aggregate(root.path(), "failure", 2)),
    (Some(1), "cargo-mutants aggregate: baseline failed".to_owned())
  );
  assert_eq!(
    failure(&aggregate(root.path(), "success", 2)),
    (Some(1), "cargo-mutants aggregate: a shard artifact is missing".to_owned())
  );
  fs::create_dir_all(shards.join("cargo-mutants-shard-1/mutants.out")).unwrap();
  fs::write(shards.join("cargo-mutants-shard-1/shard.txt"), "1/2\n").unwrap();
  fs::write(shards.join("cargo-mutants-shard-1/exit-code.txt"), "101\n").unwrap();
  assert_eq!(
    failure(&aggregate(root.path(), "success", 2)),
    (Some(1), "cargo-mutants aggregate: a shard failed".to_owned())
  );
}

#[test]
fn aggregate_rejects_no_mutants_and_unaccounted_outcomes() {
  let root = tempdir().unwrap();
  let shards = root.path().join("cargo-mutants-shards");
  write_shard(&shards, 0, 1, 0, None);
  assert_eq!(
    failure(&aggregate(root.path(), "success", 1)),
    (Some(1), "cargo-mutants aggregate: no mutants were tested".to_owned())
  );
  fs::remove_dir_all(&shards).unwrap();
  write_shard(&shards, 0, 1, 0, Some((4, 2, 0, 0, 1)));
  assert_eq!(
    failure(&aggregate(root.path(), "success", 1)),
    (Some(1), "cargo-mutants aggregate: mutant outcomes do not add up".to_owned())
  );
}

#[test]
fn aggregate_rejects_unexpected_shard_count_and_duplicate_shards() {
  let root = tempdir().unwrap();
  let shards = root.path().join("cargo-mutants-shards");
  write_shard(&shards, 0, 1, 0, Some((1, 1, 0, 0, 0)));
  write_shard_at(&shards, 1, 1, 1, 0, Some((1, 1, 0, 0, 0)));
  assert_eq!(
    failure(&aggregate(root.path(), "success", 1)),
    (Some(1), "cargo-mutants aggregate: unexpected shard count".to_owned())
  );
  fs::remove_dir_all(&shards).unwrap();
  write_shard(&shards, 0, 1, 0, Some((1, 1, 0, 0, 0)));
  write_shard_at(&shards, 1, 0, 1, 0, Some((1, 1, 0, 0, 0)));
  assert_eq!(
    failure(&aggregate(root.path(), "success", 1)),
    (Some(1), "cargo-mutants aggregate: unexpected shard count".to_owned())
  );
}
