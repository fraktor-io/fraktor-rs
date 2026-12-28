// SPDX-License-Identifier: Apache-2.0
//! `majority_size_contract.qnt` on the real calculation.

use std::collections::BTreeSet;

use anyhow::{anyhow, bail, Result};
use fraktor_distributed_data_kernel_domain::majority_size;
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

const SPEC: &str = "../../crates/distributed-data/kernel-domain/specs/interface/majority_size_contract.qnt";
const MAIN: &str = "majority_size_contract";
const SEED: &str = "0x884";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 4] =
  [("minCapTest", 6), ("additionalTest", 5), ("additionalAndMinCapTest", 4), ("wrapTest", 6)];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Request {
  nodes:      Int,
  min_cap:    Int,
  additional: Int,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct View {
  request: Request,
  size:    Int,
}

impl View {
  /// What the crate answers to `request`.
  fn answered(request: Request) -> Result<Self> {
    let Request { nodes: Int(nodes), min_cap: Int(min_cap), additional: Int(additional) } = request;
    let size = majority_size(nodes.try_into()?, min_cap.try_into()?, additional.try_into()?);
    Ok(Self { request, size: Int(size.into()) })
  }
}

struct Majorities {
  answer: Option<View>,
  log:    Log<View>,
}

impl Majorities {
  const fn new(log: Log<View>) -> Self {
    Self { answer: None, log }
  }

  fn call(&self, step: &dyn StepView) -> Result<Option<View>> {
    let request = match step.action_taken() {
      | "Init" => Request { nodes: Int(0), min_cap: Int(0), additional: Int(0) },
      | "Calculate"
      | "MutantHalfIsEnough"
      | "MutantCapExceedsNodes"
      | "MutantAdditionalIsLost"
      | "MutantSumIsClamped" => Request {
        nodes:      pick(step, "nodes")?,
        min_cap:    pick(step, "minCap")?,
        additional: pick(step, "additional")?,
      },
      | other => bail!("unknown action `{other}`"),
    };
    View::answered(request).map(Some)
  }
}

impl ReplayDriver for Majorities {
  type State = View;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result<()> {
    self.answer = self.call(step)?;
    self.log.borrow_mut().push((step.action_taken().to_owned(), self.observe_state()?));
    Ok(())
  }

  fn observe_state(&self) -> Result<View> {
    self.answer.ok_or_else(|| anyhow!("no answer yet"))
  }
}

impl State<Majorities> for View {
  fn from_driver(driver: &Majorities) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for Majorities {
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
    test_name:  run.to_string(),
    gen_config: TestConfig {
      spec:        SPEC.to_string(),
      main:        Some(MAIN.to_string()),
      test:        run.to_string(),
      max_samples: Some(1),
      seed:        SEED.to_string(),
    },
  }
}

fn walk_config() -> TestRunner<RunConfig> {
  TestRunner {
    test_name:  "random walks".to_string(),
    gen_config: RunConfig {
      spec:        SPEC.to_string(),
      main:        Some(MAIN.to_string()),
      init:        Some("init".to_string()),
      step:        Some("step".to_string()),
      max_samples: Some(40),
      max_steps:   Some(16),
      seed:        SEED.to_string(),
    },
  }
}

fn replay_run(run: &str, driver: Majorities) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &run_config(run), driver),
    | ReplayMode::Live => run_test(driver, run_config(run)),
  }
}

fn replay_walks(driver: Majorities) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &walk_config(), driver),
    | ReplayMode::Live => run_test(driver, walk_config()),
  }
}

/// The state of the crate where the model breaks its rule after `before` calls.
fn departs(run: &str, before: usize, mutant: &str) -> View {
  let log = Log::default();
  answer_at(replay_run(run, Majorities::new(log.clone())), &log, before, mutant)
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn majorities_follow_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let log = Log::default();
    replay_run(run, Majorities::new(log.clone())).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.borrow().len(), states, "{run} must replay from its first state to its last");
  }
  let log = Log::default();
  replay_walks(Majorities::new(log.clone())).unwrap_or_else(|err| panic!("random walks: {err:#}"));
  let calls = log.borrow();
  let actions: BTreeSet<&str> = calls.iter().map(|(action, _)| action.as_str()).collect();
  assert_eq!(actions, BTreeSet::from(["Calculate", "Init"]), "the walks must take every action");
  let all_nodes = calls.iter().any(|(_, state)| state.size == state.request.nodes && state.size > Int(1));
  assert!(all_nodes, "the walks must see an answer that is all nodes");
  let wrapped = calls.iter().any(|(_, state)| state.request.additional == Int(i32::MAX.into()) && state.size < Int(1));
  assert!(wrapped, "the walks must see a sum that wraps");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn half_of_the_nodes_as_a_majority_diverges() {
  let size = departs("mutantHalfIsEnoughTest", 1, "MutantHalfIsEnough").size;
  assert_eq!(size, Int(3), "3 of 4 nodes are a majority");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_cap_above_the_number_of_nodes_diverges() {
  let size = departs("mutantCapExceedsNodesTest", 1, "MutantCapExceedsNodes").size;
  assert_eq!(size, Int(3), "there are 3 nodes");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_majority_without_the_additional_nodes_diverges() {
  let size = departs("mutantAdditionalIsLostTest", 1, "MutantAdditionalIsLost").size;
  assert_eq!(size, Int(4), "3 of 5 nodes and 1 more");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_sum_that_stops_at_the_highest_number_diverges() {
  let size = departs("mutantSumIsClampedTest", 1, "MutantSumIsClamped").size;
  assert_eq!(size, Int(5), "the sum must wrap, which leaves the cap");
}
