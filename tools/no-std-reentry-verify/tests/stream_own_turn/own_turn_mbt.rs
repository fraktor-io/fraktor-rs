// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! `actor_graph_interpreter_own_turn_boundary.qnt` on the actor of a real island.
//!
//! The mailbox tells how many events wait in it, and the stages of the island tell what ran in which turn.

use std::{cell::RefCell, collections::BTreeSet, rc::Rc};

use anyhow::{anyhow, bail, Result};
use fraktor_stream_kernel::kernel::materializer::StreamMaterializer;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config as TestRunner, RunConfig, TestConfig},
  Config, Driver, State, Step,
};
use serde::{de::DeserializeOwned, Deserialize};

use crate::hosted_island::{Event, HostedIsland, NamedBy};

const SPEC: &str = "../../crates/stream/kernel/specs/boundary/actor_graph_interpreter_own_turn_boundary.qnt";
const MAIN: &str = "actor_graph_interpreter_own_turn_boundary";
const SEED: &str = "0x3966";
/// The runs, with the number of their states.
const RUNS: [(&str, usize); 5] = [
  ("boundaryNamesTheOwnTurnTest", 7),
  ("hostNamesTheOwnTurnTest", 7),
  ("nobodyNamesTheOwnTurnTest", 7),
  ("otherContextIsMailedTest", 6),
  ("ownContextBetweenTurnsIsMailedTest", 6),
];

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Naming {
  #[serde(rename = "ByHost")]
  Host,
  #[serde(rename = "ByBoundary")]
  Boundary,
  #[serde(rename = "ByNobody")]
  Nobody,
}

impl From<Naming> for NamedBy {
  fn from(naming: Naming) -> Self {
    match naming {
      | Naming::Host => Self::Host,
      | Naming::Boundary => Self::Boundary,
      | Naming::Nobody => Self::Nobody,
    }
  }
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Caller {
  OwnContext,
  OtherContext,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Sent {
  Input,
  Shell,
}

impl From<Sent> for Event {
  fn from(sent: Sent) -> Self {
    match sent {
      | Sent::Input => Self::Input,
      | Sent::Shell => Self::Shell,
    }
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
struct Counts {
  inputs: usize,
  shells: usize,
}

impl Counts {
  fn note(&mut self, ran: &[Event]) {
    for event in ran {
      match event {
        | Event::Input => self.inputs += 1,
        | Event::Shell => self.shells += 1,
      }
    }
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  in_turn: Counts,
  by_message: Counts,
}

#[derive(Deserialize)]
struct Model {
  mailed: Counts,
  seen: Seen,
}

/// What the island shows from outside.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(from = "Model")]
struct Shown {
  /// The messages that wait in the mailbox.
  mailed: usize,
  /// What ran in the turns that the test opened.
  in_turn: Counts,
  /// What ran in the turn of its own message.
  by_message: Counts,
}

impl From<Model> for Shown {
  fn from(Model { mailed, seen }: Model) -> Self {
    Self { mailed: mailed.inputs + mailed.shells, in_turn: seen.in_turn, by_message: seen.by_message }
  }
}

/// What the replay did, in order, with what the island showed after it.
type Log = Rc<RefCell<Vec<(String, Shown)>>>;

struct Island {
  named_by: NamedBy,
  hosted: HostedIsland,
  is_open: bool,
  shown: Shown,
  log: Log,
}

fn pick<T: DeserializeOwned>(step: &dyn StepView, name: &str) -> Result<T> {
  let value = step.nondet_pick(name).ok_or_else(|| anyhow!("no argument `{name}`"))?;
  Ok(T::deserialize(value.clone())?)
}

impl Island {
  fn start(named_by: NamedBy, log: Log) -> Self {
    let hosted = HostedIsland::start(StreamMaterializer::defaults(), named_by);
    Self { named_by, hosted, is_open: false, shown: Shown::default(), log }
  }

  /// Sends an event as the model does, and names the situation.
  fn send(&self, step: &dyn StepView) -> Result<String> {
    let (caller, event) = (pick(step, "caller")?, pick::<Sent>(step, "event")?);
    match caller {
      | Caller::OwnContext => self.hosted.send_from_own_context(event.into()),
      | Caller::OtherContext => self.hosted.send_from_another_context(event.into()),
    }
    let turn = if self.is_open { "open turn" } else { "no turn" };
    Ok(format!("{}: {event:?} of {caller:?}, {turn}, {:?}", step.action_taken(), self.named_by))
  }
}

impl ReplayDriver for Island {
  type State = Shown;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> Result<()> {
    let mut done = step.action_taken().to_owned();
    match step.action_taken() {
      | "Init" => *self = Self::start(pick::<Naming>(step, "naming")?.into(), Rc::clone(&self.log)),
      | "OpenTurn" => {
        self.hosted.open_turn();
        self.is_open = true;
      },
      | "CloseTurn" => {
        self.shown.in_turn.note(&self.hosted.close_turn());
        self.is_open = false;
      },
      | "RunMailed" => {
        while let Some(ran) = self.hosted.run_turn() {
          self.shown.by_message.note(&ran);
        }
      },
      | "Send"
      | "MutantBoundaryNameIsIgnored"
      | "MutantUnnamedCallerCountsAsOwn"
      | "MutantOtherContextEntersTurn"
      | "MutantTurnStaysOpen" => done = self.send(step)?,
      | other => bail!("unknown action `{other}`"),
    }
    self.shown.mailed = self.hosted.mailed();
    self.log.borrow_mut().push((done, self.shown));
    Ok(())
  }

  fn observe_state(&self) -> Result<Shown> {
    Ok(self.shown)
  }
}

impl State<Island> for Shown {
  fn from_driver(driver: &Island) -> Result<Self> {
    driver.observe_state()
  }
}

impl Driver for Island {
  type State = Shown;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    ReplayDriver::step(self, step)
  }
}

fn replay_run(run: &str, log: &Log) -> Result<()> {
  let config = TestRunner {
    test_name: run.to_owned(),
    gen_config: TestConfig {
      spec: SPEC.to_owned(),
      main: Some(MAIN.to_owned()),
      test: run.to_owned(),
      max_samples: Some(1),
      seed: SEED.to_owned(),
    },
  };
  let island = Island::start(NamedBy::Nobody, Rc::clone(log));
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, island),
    | ReplayMode::Live => run_test(island, config),
  }
}

fn replay_walks(log: &Log) -> Result<()> {
  let config = TestRunner {
    test_name: "random walks".to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_owned(),
      main: Some(MAIN.to_owned()),
      init: Some("init".to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(60),
      max_steps: Some(16),
      seed: SEED.to_owned(),
    },
  };
  let island = Island::start(NamedBy::Nobody, Rc::clone(log));
  match ReplayMode::from_env()? {
    | ReplayMode::Cache => ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, island),
    | ReplayMode::Live => run_test(island, config),
  }
}

/// Every event that a caller can send: each kind, from each context, in and between turns, under each naming.
fn every_send() -> BTreeSet<String> {
  let mut sends = BTreeSet::new();
  for event in [Sent::Input, Sent::Shell] {
    for caller in [Caller::OwnContext, Caller::OtherContext] {
      for turn in ["open turn", "no turn"] {
        for named_by in [NamedBy::Host, NamedBy::Boundary, NamedBy::Nobody] {
          sends.insert(format!("Send: {event:?} of {caller:?}, {turn}, {named_by:?}"));
        }
      }
    }
  }
  sends
}

/// Replays `run`, whose last step breaks a rule of the model. The replay must stop at that step, which `sends` names,
/// because the island has `mailed` messages where the model has another number.
fn assert_departs(run: &str, sends: &str, mailed: usize) {
  let log = Log::default();
  let error = replay_run(run, &log).expect_err("the island must not follow the broken model");
  let text = format!("{error:#}");
  assert!(text.to_ascii_lowercase().contains("state invariant failed"), "{run}: {text}");
  let steps = log.borrow();
  let (last, before) = steps.split_last().expect("the replay has begun");
  assert_eq!(*last, (sends.to_owned(), Shown { mailed, ..Shown::default() }), "{run}");
  assert!(before.iter().all(|(action, _)| !action.starts_with("Mutant")), "{run}: {before:?}");
}

#[test]
#[ignore = "quint-connect dual-mode MBT (runs via xtask replay-pool)"]
fn an_island_follows_every_run_and_random_walks() {
  for (run, states) in RUNS {
    let log = Log::default();
    replay_run(run, &log).unwrap_or_else(|error| panic!("{run}: {error:#}"));
    assert_eq!(log.borrow().len(), states, "{run} must replay from its first state to its last");
  }
  let log = Log::default();
  replay_walks(&log).unwrap_or_else(|error| panic!("random walks: {error:#}"));
  let taken: BTreeSet<String> = log.borrow().iter().map(|(action, _)| action.clone()).collect();
  let missing: Vec<String> = every_send().difference(&taken).cloned().collect();
  assert_eq!(missing, Vec::<String>::new(), "the walks must send every event in every situation");
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_boundary_name_that_is_ignored_diverges() {
  let input = "MutantBoundaryNameIsIgnored: Input of OwnContext, open turn, Boundary";
  assert_departs("mutantBoundaryNameIsIgnoredForInputTest", input, 0);
  let shell = "MutantBoundaryNameIsIgnored: Shell of OwnContext, open turn, Boundary";
  assert_departs("mutantBoundaryNameIsIgnoredForShellTest", shell, 0);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn an_unnamed_caller_that_counts_as_the_own_turn_diverges() {
  let sends = "MutantUnnamedCallerCountsAsOwn: Input of OtherContext, open turn, Nobody";
  assert_departs("mutantUnnamedCallerCountsAsOwnTest", sends, 1);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn another_context_that_enters_the_turn_diverges() {
  let sends = "MutantOtherContextEntersTurn: Shell of OtherContext, open turn, Boundary";
  assert_departs("mutantOtherContextEntersTurnTest", sends, 1);
}

#[test]
#[ignore = "quint-connect dual-mode MBT negative control (runs via xtask replay-pool)"]
fn a_turn_that_stays_open_diverges() {
  let sends = "MutantTurnStaysOpen: Input of OwnContext, no turn, Boundary";
  assert_departs("mutantTurnStaysOpenTest", sends, 1);
}
