// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::Path,
  process::Command,
};

use serde_json::Value;

use super::{
  listing::tests_of_shard,
  shard_from,
  suites::{Shards, Suite, SHARDS, SUITES},
  unit_owners, JOB,
};

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../..");

/// The `quint` rows of `mbt-replays/`.
fn replays() -> Vec<Value> {
  let files = fs::read_dir(Path::new(ROOT).join("mbt-replays")).unwrap().map(|entry| entry.unwrap().path());
  let rows = files.filter(|path| path.extension().is_some_and(|extension| extension == "json"));
  let rows = rows.map(|path| serde_json::from_str::<Value>(&fs::read_to_string(path).unwrap()).unwrap());
  rows.filter(|row| row["job"] == JOB).collect()
}

fn names(suite: &Suite, flag: &str, value: &str) -> bool {
  suite.args.windows(2).any(|pair| pair == [flag, value])
}

fn builds(suite: &Suite, replay: &Value) -> bool {
  let target = replay["target"].as_str().unwrap();
  let (unit, library) = match replay["package"].as_str() {
    | Some(package) => (names(suite, "-p", package), package.replace('-', "_")),
    | None => (names(suite, "--manifest-path", replay["manifest"].as_str().unwrap()), "kernel_source_tests".to_owned()),
  };
  let target = names(suite, "--test", target) || suite.args.contains(&"--lib") && target == library;
  let filter = suite.filter.is_none_or(|filter| replay["test"].as_str().unwrap().contains(filter));
  replay["step"] == suite.step && unit && target && filter
}

/// The replays that not exactly one suite runs.
fn misplaced(suites: &[Suite], replays: &[Value]) -> Vec<String> {
  let once = |replay: &&Value| suites.iter().filter(|suite| builds(suite, replay)).count() != 1;
  replays.iter().filter(once).map(|replay| replay["test"].to_string()).collect()
}

#[test]
fn one_suite_runs_each_registered_replay() {
  let replays = replays();
  assert!(!replays.is_empty());
  assert_eq!(misplaced(SUITES, &replays), Vec::<String>::new());
}

#[test]
fn a_dropped_or_repeated_suite_is_noticed() {
  let replays = replays();
  for (index, suite) in SUITES.iter().enumerate() {
    let mut suites = SUITES.to_vec();
    suites.remove(index);
    assert!(!misplaced(&suites, &replays).is_empty(), "nothing misses {:?}", suite.command());
    suites.extend([*suite, *suite]);
    assert!(!misplaced(&suites, &replays).is_empty(), "nothing notices {:?} twice", suite.command());
  }
}

/// `scripts/mbt_test_selection.py check` knows one owner for a package.
#[test]
fn the_suites_of_a_package_run_on_one_shard() {
  let mut owners = BTreeMap::<&str, BTreeSet<usize>>::new();
  for (package, owner) in unit_owners() {
    assert!((1..=SHARDS).contains(&owner), "{package} runs on shard {owner}");
    owners.entry(package).or_default().insert(owner);
  }
  let split: Vec<_> = owners.iter().filter(|(_, shards)| shards.len() != 1).collect();
  assert!(split.is_empty(), "{split:?}");
  let owned = SUITES.iter().filter(|suite| suite.shards != Shards::Each).count();
  assert_eq!(unit_owners().count(), owned, "a suite on one shard names no package");
}

#[test]
fn the_matrix_has_a_job_for_each_shard() {
  let script = "import sys; sys.path.insert(0, 'scripts'); import ci_quint_parts\n\
                print([(job['shard'], job['shards']) for job in ci_quint_parts.matrix_of(['mbt'])])";
  let output = Command::new("python3").current_dir(ROOT).args(["-c", script]).output().unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let jobs: Vec<_> = (1..=SHARDS).map(|shard| (shard, SHARDS)).collect();
  assert_eq!(String::from_utf8(output.stdout).unwrap().trim(), format!("{jobs:?}"));
}

#[test]
fn the_shards_run_each_kernel_test_once() {
  let pool: Vec<String> = (0..20).map(|number| format!("test-{number:02}")).collect();
  let mut all: Vec<_> = (1..=SHARDS).flat_map(|shard| tests_of_shard(&pool, shard)).collect();
  all.sort();
  assert_eq!(all, pool);
  assert_eq!(tests_of_shard(&pool, 2), ["test-01", "test-07", "test-13", "test-19"]);
}

#[test]
fn only_a_shard_of_the_matrix_is_accepted() {
  assert_eq!(shard_from("6", "6"), Ok(6));
  for (shard, shards) in [("", ""), ("0", "6"), ("7", "6"), ("1", "3"), ("01", "6")] {
    let error = shard_from(shard, shards).unwrap_err();
    assert!(error.contains(&format!("(got '{shard}' and '{shards}')")), "{error}");
  }
}
