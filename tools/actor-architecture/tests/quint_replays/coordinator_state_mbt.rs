// SPDX-License-Identifier: Apache-2.0
//! `coordinator_state_contract.qnt` on the real state of the coordinator.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::{bail, Result};
use fraktor_cluster_sharding_kernel_domain::coordinator::{
  CoordinatorDomainEvent as Event, CoordinatorState, CoordinatorStateError as Error,
};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config, Driver, State, Step,
};
use serde::Deserialize;

use crate::{
  divergence::{answer_at, Log},
  values::pick,
};

const SPEC: &str = "../../crates/cluster-sharding/kernel-domain/specs/interface/coordinator_state_contract.qnt";
const MAIN: &str = "coordinator_state_contract";
const SEED: &str = "0x884";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 4] =
  [("homesTest", 8), ("failoverTest", 11), ("deallocationTest", 7), ("refusedEventsTest", 13)];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Reason {
  RegionKnown,
  ProxyKnown,
  RegionUnknown,
  ProxyUnknown,
  ShardAllocated,
  ShardUnallocated,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  Applied,
  Refused { value: Reason },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct View {
  shards: BTreeMap<i64, i64>,
  regions: BTreeMap<i64, Vec<i64>>,
  region_proxies: BTreeSet<i64>,
  unallocated_shards: BTreeSet<i64>,
  remember_entities: bool,
  answer: Answer,
}

struct Coordinator {
  state: CoordinatorState<i64, i64>,
  answer: Answer,
  log: Log<View>,
}

impl Coordinator {
  fn new(log: Log<View>) -> Self {
    Self { state: CoordinatorState::new(), answer: Answer::Applied, log }
  }

  fn call(&mut self, step: &dyn StepView) -> Result<()> {
    let event = match step.action_taken() {
      | "Init" => {
        *self = Self::new(self.log.clone());
        return Ok(());
      },
      | "WithRememberEntities" => {
        self.state = self.state.clone().with_remember_entities(pick(step, "remember")?);
        self.answer = Answer::Applied;
        return Ok(());
      },
      | "RegionRegistered" => Event::ShardRegionRegistered(pick(step, "region")?),
      | "ProxyRegistered" => Event::ShardRegionProxyRegistered(pick(step, "proxy")?),
      | "RegionTerminated" | "MutantHomeOutlivesItsRegion" | "MutantForgetsRememberedShards" => {
        Event::ShardRegionTerminated(pick(step, "region")?)
      },
      | "ProxyTerminated" => Event::ShardRegionProxyTerminated(pick(step, "proxy")?),
      | "HomeAllocated" | "MutantUnknownRegionIsHome" | "MutantTwoHomes" => {
        Event::ShardHomeAllocated { shard: pick(step, "shard")?, region: pick(step, "region")? }
      },
      | "HomeDeallocated" | "MutantWaitsWithoutRemembering" => Event::ShardHomeDeallocated(pick(step, "shard")?),
      | "Initialized" => Event::ShardCoordinatorInitialized,
      | other => bail!("unknown action `{other}`"),
    };
    let refused = |value| Answer::Refused { value };
    self.answer = match self.state.updated(event) {
      | Ok(()) => Answer::Applied,
      | Err(Error::RegionAlreadyRegistered(_)) => refused(Reason::RegionKnown),
      | Err(Error::RegionProxyAlreadyRegistered(_)) => refused(Reason::ProxyKnown),
      | Err(Error::RegionNotRegistered(_)) => refused(Reason::RegionUnknown),
      | Err(Error::RegionProxyNotRegistered(_)) => refused(Reason::ProxyUnknown),
      | Err(Error::ShardAlreadyAllocated(_)) => refused(Reason::ShardAllocated),
      | Err(Error::ShardNotAllocated(_)) => refused(Reason::ShardUnallocated),
    };
    Ok(())
  }

  fn view(&self) -> View {
    let state = &self.state;
    let shards: BTreeMap<i64, i64> = state.shards().map(|(shard, region)| (*shard, *region)).collect();
    assert_eq!(shards.len(), state.shards().count(), "no shard has two homes");
    for (shard, region) in &shards {
      assert_eq!(state.shard_home(shard), Some(region), "both ways to the home of a shard agree");
    }
    let regions: BTreeMap<i64, Vec<i64>> =
      state.regions().iter().map(|entry| (*entry.region(), entry.shards().to_vec())).collect();
    assert_eq!(regions.len(), state.regions().len(), "every region is registered once");
    let known: BTreeSet<i64> = state.all_shards().copied().collect();
    assert_eq!(known.len(), state.all_shards().count(), "every known shard appears once");
    assert_eq!(state.is_empty(), regions.is_empty() && state.region_proxies().is_empty());
    View {
      shards,
      regions,
      region_proxies: state.region_proxies().iter().copied().collect(),
      unallocated_shards: state.unallocated_shards().iter().copied().collect(),
      remember_entities: state.remember_entities(),
      answer: self.answer,
    }
  }
}

impl ReplayDriver for Coordinator {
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

impl State<Coordinator> for View {
  fn from_driver(driver: &Coordinator) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for Coordinator {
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
      init: Some("init".to_string()),
      step: Some("step".to_string()),
      max_samples: Some(40),
      max_steps: Some(16),
      seed: SEED.to_string(),
    },
  }
}

fn replay_run(run: &str, driver: Coordinator) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &run_config(run), driver),
    | ReplayMode::Live => run_test(driver, run_config(run)),
  }
}

fn replay_walks(driver: Coordinator) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &walks_config(), driver),
    | ReplayMode::Live => run_test(driver, walks_config()),
  }
}

/// What the crate has where the model breaks its rule after `before` calls.
fn departs(run: &str, before: usize, mutant: &str) -> View {
  let log = Log::default();
  answer_at(replay_run(run, Coordinator::new(log.clone())), &log, before, mutant)
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn coordinators_follow_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let log = Log::default();
    replay_run(run, Coordinator::new(log.clone())).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.borrow().len(), states, "{run} must replay from its first state to its last");
  }
  let log = Log::default();
  replay_walks(Coordinator::new(log.clone())).unwrap_or_else(|err| panic!("random walks: {err:#}"));
  let calls = log.borrow();
  let actions: BTreeSet<&str> = calls.iter().map(|(action, _)| action.as_str()).collect();
  let every = [
    "HomeAllocated",
    "HomeDeallocated",
    "Init",
    "Initialized",
    "ProxyRegistered",
    "ProxyTerminated",
    "RegionRegistered",
    "RegionTerminated",
    "WithRememberEntities",
  ];
  assert_eq!(actions, BTreeSet::from(every), "the walks must take every action");
  for value in [
    Reason::RegionKnown,
    Reason::ProxyKnown,
    Reason::RegionUnknown,
    Reason::ProxyUnknown,
    Reason::ShardAllocated,
    Reason::ShardUnallocated,
  ] {
    let refused = Answer::Refused { value };
    assert!(calls.iter().any(|(_, view)| view.answer == refused), "the walks must see {refused:?}");
  }
  assert!(calls.iter().any(|(_, view)| !view.unallocated_shards.is_empty()), "a shard must wait for a home");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_home_that_has_not_registered_diverges() {
  let view = departs("mutantUnknownRegionIsHomeTest", 1, "MutantUnknownRegionIsHome");
  assert_eq!((view.answer, view.shards), (Answer::Refused { value: Reason::RegionUnknown }, BTreeMap::new()));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_shard_with_two_homes_diverges() {
  let view = departs("mutantTwoHomesTest", 4, "MutantTwoHomes");
  assert_eq!(
    (view.answer, view.shards),
    (Answer::Refused { value: Reason::ShardAllocated }, BTreeMap::from([(11, 1)]))
  );
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_home_that_outlives_its_region_diverges() {
  let view = departs("mutantHomeOutlivesItsRegionTest", 3, "MutantHomeOutlivesItsRegion");
  assert_eq!((view.answer, view.shards), (Answer::Applied, BTreeMap::new()));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_termination_that_forgets_remembered_shards_diverges() {
  let view = departs("mutantForgetsRememberedShardsTest", 4, "MutantForgetsRememberedShards");
  assert_eq!((view.answer, view.unallocated_shards), (Answer::Applied, BTreeSet::from([11])));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_shard_that_waits_without_remembered_entities_diverges() {
  let view = departs("mutantWaitsWithoutRememberingTest", 3, "MutantWaitsWithoutRemembering");
  assert_eq!((view.answer, view.unallocated_shards), (Answer::Applied, BTreeSet::new()));
}
