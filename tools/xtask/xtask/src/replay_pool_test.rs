// SPDX-License-Identifier: Apache-2.0
use std::{
  collections::{BTreeMap, BTreeSet},
  fs,
  path::Path,
  process::Command,
};

use check_domain::{
  matrix_plan::{automatic, heaviest, total, MatrixSize, BUDGET},
  replay_shards::{Group, Shard, Shards, SHARDS},
};
use serde_json::Value;

use super::{
  cached_shard, items,
  listing::tests_of_shard,
  plan::Plan,
  shard_from,
  suites::{all_suites, Suite},
  JOB,
};

const ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../../..");

/// Every shard of `itf-mbt` for a number of shards.
fn cached(size: MatrixSize) -> Vec<Plan> {
  (1..=size.number() as usize).map(|number| Plan::cached(number, size, Path::new(ROOT)).unwrap()).collect()
}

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
  let suites: Vec<Suite> = all_suites().copied().collect();
  assert!(!replays.is_empty());
  assert_eq!(misplaced(&suites, &replays), Vec::<String>::new());
}

#[test]
fn a_dropped_or_repeated_suite_is_noticed() {
  let replays = replays();
  let all: Vec<Suite> = all_suites().copied().collect();
  for (index, suite) in all.iter().enumerate() {
    let mut suites = all.clone();
    suites.remove(index);
    assert!(!misplaced(&suites, &replays).is_empty(), "nothing misses {:?}", suite.command());
    suites.extend([*suite, *suite]);
    assert!(!misplaced(&suites, &replays).is_empty(), "nothing notices {:?} twice", suite.command());
  }
}

/// `scripts/mbt_test_selection.py check` knows one owner for a crate.
#[test]
fn the_suites_of_a_crate_run_on_one_shard() {
  let alone = all_suites().filter(|suite| suite.shards != Shards::Each).count();
  let total_suites = all_suites().count();
  let live = Plan::live(Shard { number: 1, shards: SHARDS });
  let mut jobs = vec![(live, alone)];
  jobs.extend(MatrixSize::ALL.map(|size| (cached(size).remove(0), total_suites)));
  for (job, count) in jobs {
    let mut owners = BTreeMap::<&str, BTreeSet<usize>>::new();
    for (unit, owner) in job.unit_owners() {
      assert!((1..=job.shard.shards).contains(&owner), "{unit} runs on shard {owner}");
      owners.entry(unit).or_default().insert(owner);
    }
    let split: Vec<_> = owners.iter().filter(|(_, shards)| shards.len() != 1).collect();
    assert!(split.is_empty(), "{split:?}");
    assert_eq!(job.unit_owners().count(), count, "a suite of {} has no owner", job.label());
  }
}

/// The rows of `replays` that a suite of the shard runs, by their position.
fn runs_on(plan: &Plan, replays: &[Value]) -> BTreeSet<usize> {
  let run = |replay: &Value| all_suites().any(|suite| plan.runs(suite) && builds(suite, replay));
  replays.iter().enumerate().filter(|(_, replay)| run(replay)).map(|(at, _)| at).collect()
}

#[test]
fn the_cached_shards_together_run_each_registered_replay_once() {
  let replays = replays();
  for size in MatrixSize::ALL {
    let plans = cached(size);
    let mut runs: Vec<_> = plans.iter().flat_map(|plan| runs_on(plan, &replays)).collect();
    runs.sort_unstable();
    assert_eq!(runs, (0..replays.len()).collect::<Vec<_>>(), "{size:?}");
    for suite in all_suites() {
      let shards = plans.iter().filter(|plan| plan.runs(suite)).count();
      assert_eq!(shards, 1, "{size:?}: {:?}", suite.command());
    }
    // More shards than groups leave some without a suite. They pass and check nothing.
    let busy = plans.iter().filter(|plan| !runs_on(plan, &replays).is_empty()).count();
    assert_eq!(busy, plans.len().min(Group::ALL.len()), "{size:?}");
  }
}

/// The heaviest shard decides how long the job takes. No split of the groups ends before the
/// heaviest of them, and the plan of today reaches that. The other shards end within the budget.
#[test]
fn the_planned_shards_end_with_the_heaviest_group() {
  let items = items(Path::new(ROOT)).unwrap();
  let size = automatic(&items, BUDGET);
  let plans = cached(size);
  let load = |plan: &Plan| {
    let owns = |group: &Group| all_suites().any(|suite| suite.group == *group && plan.runs(suite));
    Group::ALL.iter().zip(&items).filter(|(group, _)| owns(group)).map(|(_, item)| item.weight).sum::<u64>()
  };
  let loads: Vec<_> = plans.iter().map(load).collect();
  assert_eq!(size, MatrixSize::Eight, "{loads:?}");
  assert_eq!(loads.iter().sum::<u64>(), total(&items));
  assert_eq!(loads.iter().max(), Some(&heaviest(&items)), "{loads:?}");
  assert!(loads.iter().all(|load| *load <= BUDGET), "{loads:?}");
}

/// `owned_by_shard` of `scripts/mbt_test_sharding.py` and of `mbt-trace-evidence`: a shard checks
/// the replays of the crates it owns, and shard 1 also those of a crate without an owner. So every
/// replay is checked, and a shard that checks one it does not run fails.
#[test]
fn each_registered_replay_is_checked_on_the_cached_shard_that_runs_it() {
  let replays = replays();
  for size in MatrixSize::ALL {
    for plan in cached(size) {
      let owners: BTreeMap<_, _> = plan.unit_owners().collect();
      let owned = |replay: &Value| {
        let unit = replay["package"].as_str().or(replay["manifest"].as_str()).unwrap();
        owners.get(unit).copied().unwrap_or(1) == plan.shard.number
      };
      let checked: BTreeSet<_> =
        replays.iter().enumerate().filter(|(_, replay)| owned(replay)).map(|(at, _)| at).collect();
      assert_eq!(runs_on(&plan, &replays), checked, "shard {}", plan.label());
    }
  }
}

/// A crate lies at `crates/<group>/<role>`, and the suites of `crates/<group>-typed`,
/// `crates/<group>-testkit` and `crates/<group>-query` run with those of `<group>`, whose crates
/// they build too. The actor crates take too long for one shard, so their adaptors and typed crates
/// have a group each, and the coordination crates run with the actor crates. The crates on top of the
/// stream kernel have a group of their own too. The suites with a manifest of their own choose a
/// group. Of the packages outside `crates/`, the examples run with the edge crates, and
/// `tools/fraktor-testkit-stream-kernel-host` runs with the users of the stream kernel.
#[test]
fn a_suite_names_the_group_of_its_crate() {
  let mut groups = BTreeMap::from(
    [("fraktor-examples", "edge"), ("fraktor-testkit-stream-kernel-host", "streamusers")]
      .map(|(package, group)| (package.to_owned(), group.to_owned())),
  );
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
        | ("coordination", _) => "actor",
        | ("stream", _) if directory == "stream-testkit" => "streamusers",
        | ("stream-typed", _) => "streamusers",
        | _ => module.strip_suffix("-typed").unwrap_or(module),
      };
      groups.insert(package, name.to_owned());
    }
  }
  let own = |suite: &&Suite| !suite.args.contains(&"--manifest-path");
  for suite in all_suites().filter(own) {
    assert_eq!(format!("{:?}", suite.group).to_lowercase(), groups[suite.unit()], "{}", suite.unit());
  }
  let kernel = all_suites().find(|suite| suite.unit() == "tools/kernel-source-tests/Cargo.toml").unwrap();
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
  let root = Path::new(ROOT);
  for size in MatrixSize::ALL {
    for number in 1..=size.number() as usize {
      let label = format!("{number}/{}", size.number());
      let plan = cached_shard(&label, root).ok().unwrap();
      assert_eq!((plan.shard, plan.label()), (Shard { number, shards: size.number() as usize }, label));
    }
  }
  for label in ["", "1", "0/4", "5/4", "01/4", "1/3", "1/6", "17/16", "1/32", "1/4 "] {
    let error = cached_shard(label, root).err().unwrap().message;
    assert_eq!(error, format!("shard {label:?} is not K/N with N one of 1, 2, 4, 8, 16 and K from 1 to N"));
  }
}
