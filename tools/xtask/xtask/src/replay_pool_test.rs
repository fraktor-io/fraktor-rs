// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::Path,
  process::Command,
};

use check_domain::replay_shards::{Group, Shard, Shards, CACHED_SHARDS, SHARDS};
use serde_json::Value;

use super::{
  cached_shard,
  listing::tests_of_shard,
  shard_from,
  suites::{unit_owners, Suite, SUITES},
  JOB,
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

/// `scripts/mbt_test_selection.py check` knows one owner for a crate.
#[test]
fn the_suites_of_a_crate_run_on_one_shard() {
  let alone = SUITES.iter().filter(|suite| suite.shards != Shards::Each).count();
  for (job, count) in [(Shard::Live(1), alone), (Shard::Cached(1), SUITES.len())] {
    let mut owners = BTreeMap::<&str, BTreeSet<usize>>::new();
    for (unit, owner) in unit_owners(job) {
      assert!((1..=job.numbers()[1]).contains(&owner), "{unit} runs on shard {owner}");
      owners.entry(unit).or_default().insert(owner);
    }
    let split: Vec<_> = owners.iter().filter(|(_, shards)| shards.len() != 1).collect();
    assert!(split.is_empty(), "{split:?}");
    assert_eq!(unit_owners(job).count(), count, "a suite of {job:?} has no owner");
  }
}

/// The rows of `replays` that a suite of the shard runs, by their position.
fn runs_on(shard: Shard, replays: &[Value]) -> BTreeSet<usize> {
  let run = |replay: &Value| SUITES.iter().any(|suite| shard.runs(suite.shards, suite.group) && builds(suite, replay));
  replays.iter().enumerate().filter(|(_, replay)| run(replay)).map(|(at, _)| at).collect()
}

#[test]
fn the_cached_shards_together_run_each_registered_replay_once() {
  let replays = replays();
  assert_eq!(CACHED_SHARDS, 4);
  let mut runs = Vec::new();
  for number in 1..=CACHED_SHARDS {
    let shard = runs_on(Shard::Cached(number), &replays);
    assert!(!shard.is_empty(), "shard {number} runs no replay");
    runs.extend(shard);
  }
  runs.sort_unstable();
  assert_eq!(runs, (0..replays.len()).collect::<Vec<_>>());
  for suite in SUITES {
    let shards = (1..=CACHED_SHARDS).filter(|number| Shard::Cached(*number).runs(suite.shards, suite.group)).count();
    assert_eq!(shards, 1, "{:?}", suite.command());
  }
}

/// `owned_by_shard` of `scripts/mbt_test_sharding.py` and of `mbt-trace-evidence`: a shard checks
/// the replays of the crates it owns, and shard 1 also those of a crate without an owner. So every
/// replay is checked, and a shard that checks one it does not run fails.
#[test]
fn each_registered_replay_is_checked_on_the_cached_shard_that_runs_it() {
  let owners: BTreeMap<_, _> = unit_owners(Shard::Cached(1)).collect();
  let replays = replays();
  for number in 1..=CACHED_SHARDS {
    let owned = |replay: &Value| {
      let unit = replay["package"].as_str().or(replay["manifest"].as_str()).unwrap();
      owners.get(unit).copied().unwrap_or(1) == number
    };
    let checked: BTreeSet<_> =
      replays.iter().enumerate().filter(|(_, replay)| owned(replay)).map(|(at, _)| at).collect();
    assert_eq!(runs_on(Shard::Cached(number), &replays), checked, "shard {number}");
  }
}

/// A crate lies at `crates/<group>/<role>`, and the suites of `crates/<group>-typed`,
/// `crates/<group>-testkit` and `crates/<group>-query` run with those of `<group>`, whose crates
/// they build too. The actor crates take too long for one shard, so their adaptors and typed crates
/// have a group each. The suites with a manifest of their own choose a group, and the examples,
/// which lie outside `crates/`, run with the edge crates.
#[test]
fn a_suite_names_the_group_of_its_crate() {
  let mut groups = BTreeMap::from([("fraktor-examples".to_owned(), "edge".to_owned())]);
  for group in fs::read_dir(Path::new(ROOT).join("crates")).unwrap().map(|entry| entry.unwrap().path()) {
    for role in fs::read_dir(&group).into_iter().flatten().map(|entry| entry.unwrap().path()) {
      let Ok(manifest) = fs::read_to_string(role.join("Cargo.toml")) else { continue };
      let table: toml::Table = manifest.parse().unwrap();
      let package = table["package"]["name"].as_str().unwrap().to_owned();
      let [directory, role] = [&group, &role].map(|path| path.file_name().unwrap().to_str().unwrap());
      let module = directory.strip_suffix("-testkit").or(directory.strip_suffix("-query")).unwrap_or(directory);
      let name = match (module, role.starts_with("adaptor-")) {
        | ("actor", true) => "actoradaptor",
        | ("actor-typed" | "actor-testkit-typed", _) => "actortyped",
        | _ => module.strip_suffix("-typed").unwrap_or(module),
      };
      groups.insert(package, name.to_owned());
    }
  }
  let own = |suite: &&Suite| !suite.args.contains(&"--manifest-path");
  for suite in SUITES.iter().filter(own) {
    assert_eq!(format!("{:?}", suite.group).to_lowercase(), groups[suite.unit()], "{}", suite.unit());
  }
  let kernel = SUITES.iter().find(|suite| suite.unit() == "tools/kernel-source-tests/Cargo.toml").unwrap();
  assert_eq!(kernel.group, Group::KernelSource);
}

#[test]
fn the_matrix_has_a_job_for_each_shard() {
  let script = "import sys; sys.path.insert(0, 'scripts'); import ci_quint_parts\n\
                print([(job['shard'], job['shards']) for job in ci_quint_parts.matrix_of(['mbt'])])";
  let output = Command::new("python3").current_dir(ROOT).args(["-c", script]).output().unwrap();
  assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
  let jobs: Vec<_> = (1..=SHARDS).map(|shard| (shard, SHARDS)).collect();
  assert_eq!(String::from_utf8(output.stdout).unwrap().trim(), format!("{jobs:?}"));
  let ci = fs::read(Path::new(ROOT).join(".github/workflows/ci.yml")).unwrap();
  let ci: Value = pr_signal_yaml::parse(&ci).unwrap();
  let cached: Vec<_> = (1..=CACHED_SHARDS).collect();
  assert_eq!(ci["jobs"]["itf-mbt"]["strategy"]["matrix"], serde_json::json!({ "shard": cached }));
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
  for (number, label) in [(1, "1/4"), (2, "2/4"), (3, "3/4"), (4, "4/4")] {
    assert_eq!(cached_shard(label).ok(), Some(Shard::Cached(number)));
  }
  for label in ["", "1", "0/4", "5/4", "01/4", "1/2", "1/6", "1/4 "] {
    let error = cached_shard(label).err().unwrap().message;
    assert_eq!(error, format!("--shard must name one of the 4 shards as K/N (got '{label}')"));
  }
}
