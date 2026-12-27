// SPDX-License-Identifier: Apache-2.0
//! `entity_state_table_contract.qnt` on real entity states.

use std::collections::BTreeSet;

use anyhow::{bail, Result};
use fraktor_cluster_sharding_domain::entity::{AckTargets, EntityState};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config, Driver, State, Step,
};
use serde::Deserialize;

use crate::{
  divergence::{pick, view_at, Log},
  integer::Integer,
};

const SPEC: &str = "../../crates/cluster-sharding/domain/specs/interface/entity_state_table_contract.qnt";
const MAIN: &str = "entity_state_table_contract";
const SEED: &str = "0x884";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 5] = [
  ("alreadyRememberedTest", 6),
  ("fullyRemovedTest", 6),
  ("withoutRememberedEntitiesTest", 7),
  ("twoCallersWaitTest", 5),
  ("forbiddenChangeTest", 5),
];

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Entity {
  NoState,
  RememberedButNotCreated,
  RememberingStart { value: BTreeSet<Integer> },
  RememberingStop,
  Active { value: Integer },
  Passivating { value: Integer },
  WaitingForRestart,
}

impl From<Entity> for EntityState<Integer> {
  fn from(entity: Entity) -> Self {
    match entity {
      | Entity::NoState => Self::NoState,
      | Entity::RememberedButNotCreated => Self::RememberedButNotCreated,
      | Entity::RememberingStart { value } => Self::RememberingStart(AckTargets::of(value.into_iter().next())),
      | Entity::RememberingStop => Self::RememberingStop,
      | Entity::Active { value } => Self::Active(value),
      | Entity::Passivating { value } => Self::Passivating(value),
      | Entity::WaitingForRestart => Self::WaitingForRestart,
    }
  }
}

impl From<&EntityState<Integer>> for Entity {
  fn from(entity: &EntityState<Integer>) -> Self {
    match entity {
      | EntityState::NoState => Self::NoState,
      | EntityState::RememberedButNotCreated => Self::RememberedButNotCreated,
      | EntityState::RememberingStart(targets) => {
        let value: BTreeSet<Integer> = targets.as_slice().iter().copied().collect();
        assert_eq!(value.len(), targets.as_slice().len(), "every caller waits once");
        Self::RememberingStart { value }
      },
      | EntityState::RememberingStop => Self::RememberingStop,
      | EntityState::Active(value) => Self::Active { value: *value },
      | EntityState::Passivating(value) => Self::Passivating { value: *value },
      | EntityState::WaitingForRestart => Self::WaitingForRestart,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  Created,
  Changed,
  Forbidden,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  entity: Entity,
  remembers: bool,
  before: Entity,
  answer: Answer,
}

struct ShardEntity {
  entity: EntityState<Integer>,
  remembers: bool,
  before: EntityState<Integer>,
  answer: Answer,
  log: Log<View>,
}

impl ShardEntity {
  fn new(log: Log<View>) -> Self {
    Self { entity: EntityState::NoState, remembers: true, before: EntityState::NoState, answer: Answer::Created, log }
  }

  fn call(&mut self, step: &dyn StepView) -> Result<()> {
    match step.action_taken() {
      | "Init" => *self = Self::new(self.log.clone()),
      | "Create" => *self = Self { remembers: pick(step, "remembers")?, ..Self::new(self.log.clone()) },
      | "Change"
      | "MutantActiveBeforeTheStoreKnows"
      | "MutantForgetsWhoWaits"
      | "MutantRevivesDuringStop"
      | "MutantRemovedWithoutStop" => {
        let target: Entity = pick(step, "target")?;
        self.before = self.entity.clone();
        // A shard that does not fail goes on with the state that it asked for (`Shard.scala:187-190`).
        (self.entity, self.answer) = match self.entity.clone().transition(target.into(), self.remembers) {
          | Ok(entity) => (entity, Answer::Changed),
          | Err(error) => {
            assert_eq!(Entity::from(&error.from), Entity::from(&self.before), "the error names the state");
            (error.requested, Answer::Forbidden)
          },
        };
      },
      | other => bail!("unknown action `{other}`"),
    }
    Ok(())
  }

  fn view(&self) -> View {
    View {
      entity: (&self.entity).into(),
      remembers: self.remembers,
      before: (&self.before).into(),
      answer: self.answer,
    }
  }
}

impl ReplayDriver for ShardEntity {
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

impl State<ShardEntity> for View {
  fn from_driver(driver: &ShardEntity) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for ShardEntity {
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

fn replay_run(run: &str, driver: ShardEntity) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &run_config(run), driver),
    | ReplayMode::Live => run_test(driver, run_config(run)),
  }
}

fn replay_walks(driver: ShardEntity) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &walks_config(), driver),
    | ReplayMode::Live => run_test(driver, walks_config()),
  }
}

/// What the crate has where the model breaks its rule after `before` calls.
fn departs(run: &str, before: usize, mutant: &str) -> View {
  let log = Log::default();
  view_at(replay_run(run, ShardEntity::new(log.clone())), &log, before, mutant)
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn entities_follow_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let log = Log::default();
    replay_run(run, ShardEntity::new(log.clone())).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.borrow().len(), states, "{run} must replay from its first state to its last");
  }
  let log = Log::default();
  replay_walks(ShardEntity::new(log.clone())).unwrap_or_else(|err| panic!("random walks: {err:#}"));
  let calls = log.borrow();
  let actions: BTreeSet<&str> = calls.iter().map(|(action, _)| action.as_str()).collect();
  let every = ["Change", "Create", "Init"];
  assert_eq!(actions, BTreeSet::from(every), "the walks must take every action");
  let answers = |answer: Answer| calls.iter().filter(|(_, view)| view.answer == answer).count();
  assert!(answers(Answer::Changed) > 0 && answers(Answer::Forbidden) > 0, "the walks must see both answers");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn an_entity_that_runs_before_the_store_knows_it_diverges() {
  let view = departs("mutantActiveBeforeTheStoreKnowsTest", 1, "MutantActiveBeforeTheStoreKnows");
  assert_eq!((view.answer, view.before), (Answer::Forbidden, Entity::NoState));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_second_start_that_forgets_the_first_caller_diverges() {
  let view = departs("mutantForgetsWhoWaitsTest", 2, "MutantForgetsWhoWaits");
  assert_eq!(view.entity, Entity::RememberingStart { value: BTreeSet::from([Integer(1), Integer(2)]) });
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn an_entity_that_revives_during_its_stop_diverges() {
  let view = departs("mutantRevivesDuringStopTest", 3, "MutantRevivesDuringStop");
  assert_eq!((view.answer, view.before), (Answer::Forbidden, Entity::RememberingStop));
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_remembered_entity_that_disappears_without_a_stop_diverges() {
  let view = departs("mutantRemovedWithoutStopTest", 4, "MutantRemovedWithoutStop");
  assert_eq!((view.answer, view.before), (Answer::Forbidden, Entity::Passivating { value: Integer(1) }));
}
