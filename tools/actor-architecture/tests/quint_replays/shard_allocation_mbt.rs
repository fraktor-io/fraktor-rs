// SPDX-License-Identifier: Apache-2.0
//! `shard_allocation_contract.qnt` on the real strategies.

use std::{cmp::Ordering, collections::BTreeSet};

use anyhow::{bail, Result};
use fraktor_cluster_sharding_kernel_domain::allocation::{
  DeprecatedLeastShardAllocationStrategy, HostStatus, LeastShardAllocationStrategy, RebalanceMember, RegionEntry,
  VersionOrder,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config, Driver, State, Step,
};
use serde::Deserialize;

use crate::{
  divergence::{answer_at, Log},
  values::{pick, Int},
};

const SPEC: &str = "../../crates/cluster-sharding/kernel-domain/specs/interface/shard_allocation_contract.qnt";
const MAIN: &str = "shard_allocation_contract";
const SEED: &str = "0x884";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 9] = [
  ("leastShardsTest", 9),
  ("secondPhaseTest", 6),
  ("limitsTest", 11),
  ("suitabilityTest", 10),
  ("wrappingVersionTest", 11),
  ("inconsistentOrderTest", 7),
  ("badTimesTest", 16),
  ("deprecatedThresholdTest", 10),
  ("deprecatedLimitTest", 11),
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Status {
  Joining,
  WeaklyUp,
  Up,
  Leaving,
  Exiting,
  Down,
  Removed,
  PreparingForShutdown,
  ReadyForShutdown,
}

impl From<Status> for HostStatus {
  fn from(status: Status) -> Self {
    match status {
      | Status::Joining => Self::Joining,
      | Status::WeaklyUp => Self::WeaklyUp,
      | Status::Up => Self::Up,
      | Status::Leaving => Self::Leaving,
      | Status::Exiting => Self::Exiting,
      | Status::Down => Self::Down,
      | Status::Removed => Self::Removed,
      | Status::PreparingForShutdown => Self::PreparingForShutdown,
      | Status::ReadyForShutdown => Self::ReadyForShutdown,
    }
  }
}

/// One number of a version. Its comparison is the sign of a difference that wraps at 32 bits (`Version.scala:153-159`).
struct Version(i32);

impl VersionOrder for Version {
  fn compare_version(&self, other: &Self) -> Ordering {
    self.0.wrapping_sub(other.0).cmp(&0)
  }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Region {
  status: Status,
  version: i32,
  shards: Vec<i64>,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Other {
  status: Status,
  same_data_center: bool,
  unreachable: bool,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  Nothing,
  Chosen { value: Int },
  Moved { value: BTreeSet<Int> },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct View {
  regions: Vec<Region>,
  other: Other,
  in_progress: BTreeSet<i64>,
  answer: Answer,
}

/// The facts of the cluster are the driver's, the answers are the crate's.
struct Allocation {
  facts: View,
  log: Log<View>,
}

impl Allocation {
  fn new(log: Log<View>) -> Self {
    let region = Region { status: Status::Up, version: 1, shards: Vec::new() };
    let facts = View {
      regions: vec![region; 3],
      other: Other { status: Status::Up, same_data_center: true, unreachable: false },
      in_progress: BTreeSet::new(),
      answer: Answer::Nothing,
    };
    Self { facts, log }
  }

  fn view(&self) -> View {
    self.facts.clone()
  }

  fn entries(&self) -> Vec<RegionEntry<usize, Version, &[i64]>> {
    let regions = self.facts.regions.iter().enumerate();
    regions
      .map(|(place, region)| RegionEntry::new(place, region.status.into(), Version(region.version), &region.shards[..]))
      .collect()
  }

  fn members(&self) -> Vec<RebalanceMember> {
    let Other { status, same_data_center, unreachable } = self.facts.other;
    let hosts = self.facts.regions.iter().map(|region| RebalanceMember::new(region.status.into(), true, false));
    hosts.chain([RebalanceMember::new(status.into(), same_data_center, unreachable)]).collect()
  }

  fn in_progress(&self) -> Vec<i64> {
    self.facts.in_progress.iter().copied().collect()
  }

  fn call(&mut self, step: &dyn StepView) -> Result<()> {
    let answer = std::mem::replace(&mut self.facts.answer, Answer::Nothing);
    match step.action_taken() {
      | "Init" => *self = Self::new(self.log.clone()),
      | "ChangeRegion" => {
        let region = &mut self.facts.regions[pick::<usize>(step, "region")?];
        region.status = pick(step, "status")?;
        region.version = pick(step, "version")?;
      },
      | "ChangeOther" => {
        self.facts.other = Other {
          status: pick(step, "status")?,
          same_data_center: pick(step, "sameDataCenter")?,
          unreachable: pick(step, "unreachable")?,
        };
      },
      | "AddShard" => self.facts.regions[pick::<usize>(step, "region")?].shards.push(pick(step, "shard")?),
      | "StartMoves" => {
        if let Answer::Moved { value } = answer {
          self.facts.in_progress.extend(value.iter().map(|shard| shard.0));
        }
      },
      | "FinishMoves" => {
        let moving = std::mem::take(&mut self.facts.in_progress);
        self.facts.regions.iter_mut().for_each(|region| region.shards.retain(|shard| !moving.contains(shard)));
      },
      | "Allocate" | "MutantAllocateToOldVersion" | "MutantAllocateToLeaving" => {
        let entries = self.entries();
        let Some(best) = RegionEntry::most_suitable(&entries) else { bail!("no region takes the shard") };
        self.facts.answer = Answer::Chosen { value: Int(i64::try_from(*best.region())?) };
      },
      | "Rebalance"
      | "MutantRebalanceDuringUpdate"
      | "MutantRebalanceAgainstUnreachable"
      | "MutantRebalanceTwice"
      | "MutantRebalanceWithoutLimit" => {
        let relative = f64::from(pick::<i32>(step, "percent")?) / 100.0;
        let strategy = LeastShardAllocationStrategy::new(pick(step, "absolute")?, relative);
        let moved = strategy.rebalance(&self.entries(), &self.members(), &self.in_progress());
        self.facts.answer = moved_once(&moved);
      },
      | "RebalanceDeprecated" | "MutantDeprecatedAtThreshold" => {
        let strategy =
          DeprecatedLeastShardAllocationStrategy::new(pick(step, "threshold")?, pick(step, "maxSimultaneous")?);
        let moved = strategy.rebalance(&self.entries(), &self.members(), &self.in_progress());
        self.facts.answer = moved_once(&moved);
      },
      | other => bail!("unknown action `{other}`"),
    }
    Ok(())
  }
}

fn moved_once(moved: &[i64]) -> Answer {
  let value: BTreeSet<Int> = moved.iter().copied().map(Int).collect();
  assert_eq!(value.len(), moved.len(), "a round names every shard once");
  Answer::Moved { value }
}

fn moved<const N: usize>(shards: [i64; N]) -> Answer {
  moved_once(&shards)
}

fn chosen(region: i64) -> Answer {
  Answer::Chosen { value: Int(region) }
}

impl ReplayDriver for Allocation {
  type State = View;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result<()> {
    self.call(step)?;
    self.log.borrow_mut().push((step.action_taken().to_owned(), self.view()));
    Ok(())
  }

  fn observe_state(&self) -> Result<View> {
    Ok(self.view())
  }
}

impl State<Allocation> for View {
  fn from_driver(driver: &Allocation) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for Allocation {
  type State = View;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    ReplayDriver::step(self, step)
  }
}

fn run_config(run: &str) -> TestRunner<TestConfig> {
  TestRunner {
    test_name: run.to_string(),
    gen_config: TestConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      test: run.to_string(),
      max_samples: Some(1),
      seed: SEED.to_string(),
    },
  }
}

fn walks_config() -> TestRunner<RunConfig> {
  TestRunner {
    test_name: "random walks".to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: Some("start".to_string()),
      step: Some("step".to_string()),
      max_samples: Some(40),
      max_steps: Some(16),
      seed: SEED.to_string(),
    },
  }
}

fn rounds_config() -> TestRunner<RunConfig> {
  TestRunner {
    test_name: "random rounds".to_string(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MAIN.to_string()),
      init: Some("start".to_string()),
      step: Some("stepOfRounds".to_string()),
      max_samples: Some(40),
      max_steps: Some(16),
      seed: SEED.to_string(),
    },
  }
}

fn replay_run(run: &str, driver: Allocation) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &run_config(run), driver),
    | ReplayMode::Live => run_test(driver, run_config(run)),
  }
}

fn replay_walks(driver: Allocation) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &walks_config(), driver),
    | ReplayMode::Live => run_test(driver, walks_config()),
  }
}

fn replay_rounds(driver: Allocation) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &rounds_config(), driver),
    | ReplayMode::Live => run_test(driver, rounds_config()),
  }
}

/// What the crate has where the model breaks its rule after `before` calls.
fn departs(run: &str, before: usize, mutant: &str) -> View {
  let log = Log::default();
  answer_at(replay_run(run, Allocation::new(log.clone())), &log, before, mutant)
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn strategies_follow_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let log = Log::default();
    replay_run(run, Allocation::new(log.clone())).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.borrow().len(), states, "{run} must replay from its first state to its last");
  }
  let log = Log::default();
  replay_walks(Allocation::new(log.clone())).unwrap_or_else(|err| panic!("random walks: {err:#}"));
  replay_rounds(Allocation::new(log.clone())).unwrap_or_else(|err| panic!("random rounds: {err:#}"));
  let calls = log.borrow();
  let actions: BTreeSet<&str> = calls.iter().map(|(action, _)| action.as_str()).collect();
  let every = [
    "AddShard",
    "Allocate",
    "ChangeOther",
    "ChangeRegion",
    "FinishMoves",
    "Init",
    "Rebalance",
    "RebalanceDeprecated",
    "StartMoves",
  ];
  assert_eq!(actions, BTreeSet::from(every), "the walks must take every action");
  for strategy in ["Rebalance", "RebalanceDeprecated"] {
    let rounds = calls.iter().filter(|(action, view)| action == strategy && view.answer != moved([])).count();
    assert!(rounds >= 10, "the walks must see rounds of {strategy} that move shards, got {rounds}");
  }
  for region in 0..3 {
    assert!(calls.iter().any(|(_, view)| view.answer == chosen(region)), "a shard must go to region {region}");
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_shard_for_an_old_version_diverges() {
  assert_eq!(departs("mutantAllocateToOldVersionTest", 2, "MutantAllocateToOldVersion").answer, chosen(1));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_shard_for_a_leaving_member_diverges() {
  assert_eq!(departs("mutantAllocateToLeavingTest", 2, "MutantAllocateToLeaving").answer, chosen(1));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_round_during_a_rolling_update_diverges() {
  assert_eq!(departs("mutantRebalanceDuringUpdateTest", 4, "MutantRebalanceDuringUpdate").answer, moved([]));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_round_against_an_unreachable_member_diverges() {
  let view = departs("mutantRebalanceAgainstUnreachableTest", 4, "MutantRebalanceAgainstUnreachable");
  assert_eq!(view.answer, moved([]));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_second_round_before_the_first_one_ended_diverges() {
  assert_eq!(departs("mutantRebalanceTwiceTest", 5, "MutantRebalanceTwice").answer, moved([]));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_round_over_its_limit_diverges() {
  assert_eq!(departs("mutantRebalanceWithoutLimitTest", 4, "MutantRebalanceWithoutLimit").answer, moved([1]));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_deprecated_round_at_its_threshold_diverges() {
  assert_eq!(departs("mutantDeprecatedAtThresholdTest", 3, "MutantDeprecatedAtThreshold").answer, moved([]));
}
