// SPDX-License-Identifier: Apache-2.0
//! `lww_register_contract.qnt` on real registers.

use std::{cell::Cell, collections::BTreeSet};

use anyhow::{bail, Result};
use fraktor_distributed_data_kernel_domain::lww_register::{DefaultClock, LwwRegister, LwwRegisterClock, ReverseClock};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config, Driver, State, Step,
};
use serde::Deserialize;

use crate::{
  divergence::{answer_at, Log},
  values::{pick, Int, Side},
};

const SPEC: &str = "../../crates/distributed-data/kernel-domain/specs/interface/lww_register_contract.qnt";
const MAIN: &str = "lww_register_contract";
const SEED: &str = "0x884";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 6] = [
  ("laterWriteTest", 5),
  ("leastNodeTest", 3),
  ("defaultClockTest", 5),
  ("firstWriteTest", 6),
  ("wrapTest", 5),
  ("sameWriteTwiceTest", 4),
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct RegisterView {
  node:      Int,
  value:     Int,
  timestamp: Int,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct WrittenAfter {
  was: Int,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
struct Merged {
  mine:    RegisterView,
  theirs:  RegisterView,
  changed: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  Created,
  Written { value: WrittenAfter },
  Merged { value: Merged },
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct View {
  left:   RegisterView,
  right:  RegisterView,
  answer: Answer,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Clock {
  #[serde(rename = "FixedClock")]
  Fixed { value: Int },
  #[serde(rename = "DefaultClock")]
  Default { value: Int },
  #[serde(rename = "ReverseClock")]
  Reverse { value: Int },
}

/// A clock of the model that remembers which timestamp the register gave it.
struct Watched {
  clock: Clock,
  given: Cell<Option<i64>>,
}

impl Watched {
  fn answer(self) -> Result<Answer> {
    match self.given.get() {
      | Some(was) => Ok(Answer::Written { value: WrittenAfter { was: Int(was) } }),
      | None => bail!("the register did not ask its clock"),
    }
  }
}

impl LwwRegisterClock<i64> for Watched {
  fn next_timestamp(&self, current: i64, value: &i64) -> i64 {
    assert_eq!(self.given.replace(Some(current)), None, "a write asks its clock once");
    match self.clock {
      | Clock::Fixed { value: Int(timestamp) } => timestamp,
      | Clock::Default { value: Int(now) } => DefaultClock::at(now).next_timestamp(current, value),
      | Clock::Reverse { value: Int(now) } => ReverseClock::at(now).next_timestamp(current, value),
    }
  }
}

fn view(register: &LwwRegister<i64, i64>) -> RegisterView {
  RegisterView {
    node:      Int(*register.updated_by()),
    value:     Int(*register.value()),
    timestamp: Int(register.timestamp()),
  }
}

struct Registers {
  left:   LwwRegister<i64, i64>,
  right:  LwwRegister<i64, i64>,
  answer: Answer,
  log:    Log<View>,
}

impl Registers {
  fn new(log: Log<View>) -> Self {
    Self {
      left: LwwRegister::from_parts(1, 1, 100),
      right: LwwRegister::from_parts(2, 2, 100),
      answer: Answer::Created,
      log,
    }
  }

  fn call(&mut self, step: &dyn StepView) -> Result<Answer> {
    if step.action_taken() == "Init" {
      *self = Self::new(self.log.clone());
      return Ok(Answer::Created);
    }
    let (mine, other) = match pick(step, "side")? {
      | Side::Left => (&mut self.left, &self.right),
      | Side::Right => (&mut self.right, &self.left),
    };
    match step.action_taken() {
      | "Merge" | "MutantHigherNodeWins" | "MutantEarlierWriteWins" | "MutantTieTakesTheirs" => {
        let (was, theirs) = (view(mine), view(other));
        let changed = mine.merge(other.clone());
        Ok(Answer::Merged { value: Merged { mine: was, theirs, changed } })
      },
      | action @ ("Create" | "Write" | "MutantClockIgnoresRegister") => {
        let (Int(node), Int(value)) = (pick(step, "node")?, pick(step, "value")?);
        let clock = Watched { clock: pick(step, "clock")?, given: Cell::new(None) };
        *mine = if action == "Create" {
          LwwRegister::new(node, value, &clock)
        } else {
          mine.clone().with_value(node, value, &clock)
        };
        clock.answer()
      },
      | other => bail!("unknown action `{other}`"),
    }
  }
}

impl ReplayDriver for Registers {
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
    Ok(View { left: view(&self.left), right: view(&self.right), answer: self.answer })
  }
}

const fn register(node: i64, value: i64, timestamp: i64) -> RegisterView {
  RegisterView { node: Int(node), value: Int(value), timestamp: Int(timestamp) }
}

impl State<Registers> for View {
  fn from_driver(driver: &Registers) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for Registers {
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

fn replay_run(run: &str, driver: Registers) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &run_config(run), driver),
    | ReplayMode::Live => run_test(driver, run_config(run)),
  }
}

fn replay_walks(driver: Registers) -> Result<()> {
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &walk_config(), driver),
    | ReplayMode::Live => run_test(driver, walk_config()),
  }
}

/// The state of the crate where the model breaks its rule after `before` calls.
fn departs(run: &str, before: usize, mutant: &str) -> View {
  let log = Log::default();
  answer_at(replay_run(run, Registers::new(log.clone())), &log, before, mutant)
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn registers_follow_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let log = Log::default();
    replay_run(run, Registers::new(log.clone())).unwrap_or_else(|err| panic!("{run}: {err:#}"));
    assert_eq!(log.borrow().len(), states, "{run} must replay from its first state to its last");
  }
  let log = Log::default();
  replay_walks(Registers::new(log.clone())).unwrap_or_else(|err| panic!("random walks: {err:#}"));
  let calls = log.borrow();
  let actions: BTreeSet<&str> = calls.iter().map(|(action, _)| action.as_str()).collect();
  assert_eq!(actions, BTreeSet::from(["Create", "Init", "Merge", "Write"]), "the walks must take every action");
  for expected in [true, false] {
    let seen =
      calls.iter().any(|(_, state)| matches!(state.answer, Answer::Merged { value } if value.changed == expected));
    assert!(seen, "the walks must see a merge that answers {expected}");
  }
  for edge in [i64::MIN, i64::MAX] {
    let seen = calls.iter().any(|(action, state)| {
      action == "Write" && matches!(state.answer, Answer::Written { value } if value.was == Int(edge))
    });
    assert!(seen, "the walks must write after {edge}");
  }
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_tie_that_the_higher_node_wins_diverges() {
  let left = departs("mutantHigherNodeWinsTest", 1, "MutantHigherNodeWins").left;
  assert_eq!(left, register(1, 1, 100), "node 1 must win the tie");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_merge_that_keeps_the_earlier_write_diverges() {
  let left = departs("mutantEarlierWriteWinsTest", 2, "MutantEarlierWriteWins").left;
  assert_eq!(left, register(1, 1, 101), "the write at 101 must stay");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_merge_that_takes_the_other_value_of_a_tie_diverges() {
  let left = departs("mutantTieTakesTheirsTest", 2, "MutantTieTakesTheirs").left;
  assert_eq!(left, register(1, 1, 100), "value 1 must stay");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_clock_that_ignores_the_register_diverges() {
  let left = departs("mutantClockIgnoresRegisterTest", 1, "MutantClockIgnoresRegister").left;
  assert_eq!(left, register(1, 2, 101), "the timestamp must rise from 100 to 101");
}
