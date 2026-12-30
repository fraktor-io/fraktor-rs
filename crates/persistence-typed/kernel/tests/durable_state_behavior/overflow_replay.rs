// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Fills the user stash of one aggregate through the traces of its overflow contract.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError, Weak};

use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  behavior::{Behaviors, SupervisorStrategy},
  eventstream::{Dropped, EventStream},
};
use fraktor_persistence_kernel::extension::PersistenceSetup;
use fraktor_persistence_typed_domain::effector::TypedStashOverflowStrategy;
use fraktor_persistence_typed_kernel::{
  durable_state::{DurableStateBehavior, Effect},
  state::StateSourcedEffectorConfig,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver as ItfReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as ReplayResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  effector::{Host, PATIENCE},
  mbt_support_test::{assert_rejects_mutants, replay_mbt, Mutant, ReplayDriver},
  state_sourced_effector::{AsText, HeldStore, InStore, Total},
};

const SPEC: &str = "specs/interface/durable_state_user_stash_overflow_contract.qnt";
/// `CAPACITY` of the contract.
const CAPACITY: u64 = 2;
/// The runs of the contract, each with its number of states.
const RUNS: [(&str, usize); 4] = [("fullTest", 4), ("dropTest", 8), ("failTest", 4), ("failAfterReleaseTest", 8)];

#[derive(Clone)]
enum Command {
  /// The token shows how long the aggregate keeps the command.
  Handle(u64, #[expect(dead_code, reason = "The notes count its owners through a weak reference")] Arc<()>),
  OpenGate,
  ShutGate,
}

/// The fields of the contract that the outside can see.
#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Seen {
  alive: bool,
  gate_open: bool,
  sent: u64,
  held: u64,
  dropped: u64,
  handled: u64,
}

#[derive(Default)]
struct Notes {
  /// The tokens of the numbered commands, the first one of command 1.
  tokens: Vec<Weak<()>>,
  gate_open: bool,
  /// How many commands were published as dropped.
  drops: usize,
  handled: Vec<u64>,
}

type Log = Arc<Mutex<Notes>>;

fn lock(log: &Mutex<Notes>) -> MutexGuard<'_, Notes> {
  log.lock().unwrap_or_else(PoisonError::into_inner)
}

fn digits(numbers: impl IntoIterator<Item = u64>) -> u64 {
  numbers.into_iter().fold(0, |row, number| row * 10 + number)
}

fn on_command(log: &Log, command: &Command) -> Effect<Total> {
  let mut notes = lock(log);
  match command {
    | Command::Handle(number, _) if notes.gate_open => {
      notes.handled.push(*number);
      Effect::none().into()
    },
    | Command::Handle(..) => Effect::stash().into(),
    | Command::OpenGate => {
      notes.gate_open = true;
      Effect::unstash_all()
    },
    | Command::ShutGate => {
      notes.gate_open = false;
      Effect::none().into()
    },
  }
}

fn observe_drops(host: &Host, log: &Log) {
  let log = log.clone();
  let on_dropped = host.spawn(
    Behaviors::receive_message(move |dropped: Dropped| {
      if dropped.reason() == "Stash buffer is full" {
        lock(&log).drops += 1;
      }
      Behaviors::same()
    }),
    "drops",
  );
  host.system().event_stream().tell(EventStream::subscribe(on_dropped));
  host.settle();
}

/// One aggregate that has recovered. The first step of a trace starts it.
struct Aggregate {
  host: Host,
  log: Log,
  actor: Option<ActorRef<Command>>,
}

impl Aggregate {
  fn new() -> Self {
    let (host, log) = (Host::driven(PersistenceSetup::new()), Log::default());
    observe_drops(&host, &log);
    Self { host, log, actor: None }
  }

  /// A failed write would restart the aggregate. A full stash is no failure of the store.
  fn start(&mut self, strategy: TypedStashOverflowStrategy) {
    let (store, log) = (HeldStore::default(), self.log.clone());
    let config = StateSourcedEffectorConfig::new("full", || Total::new(0), AsText).in_store("test.state", &store);
    let behavior =
      DurableStateBehavior::from_config(config, move |_: &Total, command: &Command, _| on_command(&log, command))
        .on_persist_failure(SupervisorStrategy::restart_with_backoff(PATIENCE, PATIENCE, 0.0))
        .with_stash_capacity(CAPACITY.try_into().expect("not zero"))
        .with_stash_overflow_strategy(strategy);
    self.actor = Some(self.host.spawn(behavior.into_behavior(), "aggregate"));
    self.host.settle();
    store.answer();
  }

  fn actor(&self) -> &ActorRef<Command> {
    self.actor.as_ref().expect("a trace starts the aggregate first")
  }

  fn arrive(&self) {
    let token = Arc::new(());
    let number = {
      let mut notes = lock(&self.log);
      notes.tokens.push(Arc::downgrade(&token));
      notes.tokens.len() as u64
    };
    self.actor().tell(Command::Handle(number, token));
  }
}

impl ItfReplayDriver for Aggregate {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    match step.action_taken() {
      | "StartDrop" => self.start(TypedStashOverflowStrategy::Drop),
      | "StartFail" => self.start(TypedStashOverflowStrategy::Fail),
      | "Arrive" => self.arrive(),
      | "OpenGate" => self.actor().tell(Command::OpenGate),
      | "ShutGate" => self.actor().tell(Command::ShutGate),
      | "Rest" => {},
      | action => panic!("unknown action {action}"),
    }
    self.host.settle();
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Seen> {
    let alive = !self.host.is_terminated(self.actor());
    let notes = lock(&self.log);
    let sent = notes.tokens.len() as u64;
    let (kept, gone): (Vec<_>, Vec<_>) =
      (1..=sent).partition(|number| notes.tokens[*number as usize - 1].strong_count() > 0);
    let unhandled = gone.into_iter().filter(|number| !notes.handled.contains(number));
    Ok(Seen {
      alive,
      gate_open: notes.gate_open,
      sent,
      held: digits(kept),
      dropped: digits(unhandled.take(notes.drops)),
      handled: digits(notes.handled.iter().copied()),
    })
  }
}

impl Driver for Aggregate {
  type State = Seen;

  fn config() -> Config {
    <Self as ItfReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ItfReplayDriver::step(self, step)
  }
}

impl ReplayDriver for Aggregate {}

impl State<Aggregate> for Seen {
  fn from_driver(driver: &Aggregate) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn a_full_stash_follows_the_contract() {
  replay_mbt(SPEC, &RUNS, Aggregate::new);
}

#[test]
#[ignore = "requires Quint or the registered trace cache"]
fn the_aggregate_rejects_broken_overflows() {
  let mutants = [
    Mutant {
      name: "BugRetainedCommand",
      run: "dropTest",
      edits: &[(
        "dropped: joined(s.dropped, s.sent) }",
        "dropped: joined(s.dropped, s.sent), held: joined(s.held, s.sent) }",
      )],
      violates: ("theStashKeepsItsCapacity", "arrive"),
      diverges: "dropTest step 3 Arrive.held: expected 123, got 12",
    },
    Mutant {
      name: "BugIgnoredFailure",
      run: "failTest",
      edits: &[("| Fail => { ...s, alive: false, held: 0 }", "| Fail => s")],
      violates: ("aFailureEndsTheAggregate", "arrive"),
      diverges: "failTest step 3 Arrive.alive: expected true, got false",
    },
    Mutant {
      name: "BugStoppedByADrop",
      run: "fullTest",
      edits: &[("dropped: joined(s.dropped, s.sent) }", "dropped: joined(s.dropped, s.sent), alive: false, held: 0 }")],
      violates: ("aDropKeepsTheAggregate", "arrive"),
      diverges: "fullTest step 3 Arrive.alive: expected false, got true",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Aggregate::new);
}
