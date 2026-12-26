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

//! Replays `specs/interface/async_input_events_contract.qnt` on a hosted `ActorGraphInterpreter`
//! with two shells, and on a real stream whose sink takes elements and callbacks (#3012).

use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  boundary_stages::{command, Command, MARK},
  hosted_boundary::HostedBoundary,
  hosted_island::HostedIsland,
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
};

const SPEC: &str = "specs/interface/async_input_events_contract.qnt";
const EVENT_LIMIT: u32 = 3;
const WIDE_LIMIT: u32 = 1000;
const A: usize = 0;
const B: usize = 1;

const RUNS: &[(&str, usize)] = &[("keepsPlaceTest", 7), ("fullLimitTest", 7), ("ownShellTest", 6)];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "SharedLimitMutant",
    run: "ownShellTest",
    edits: &[("val budget = EVENT_LIMIT", "val budget = if (s.limit == 0) EVENT_LIMIT else s.limit")],
    violates: ("fullLimit", "takeTurn"),
    diverges: "ownShellTest step 5 TakeTurn.limit: expected 0, got 1",
  },
  Mutant {
    name: "OtherShellRunsInTheTurnMutant",
    run: "ownShellTest",
    edits: &[(
      "ran: { a: 0, b: 0 }.withNumber(shell, callbacks + events)",
      "ran: s.left.withNumber(shell, callbacks + events)",
    )],
    violates: ("ownShellOnly", "takeTurn"),
    diverges: "ownShellTest step 4 TakeTurn.ran: expected {\"a\":2,\"b\":1}, got {\"a\":0,\"b\":1}",
  },
  Mutant {
    name: "CallbackOvertakesElementMutant",
    run: "keepsPlaceTest",
    edits: &[("val queued = state.waiting.append(Callback)", "val queued = [Callback].concat(state.waiting)")],
    violates: ("keepsPlace", "sendCallback"),
    diverges: "keepsPlaceTest step 5 TakeArrival.seen: expected [{\"tag\":\"Callback\"},{\"tag\":\"Callback\"}], \
               got [{\"tag\":\"Callback\"},{\"tag\":\"Element\"}]",
  },
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Shell {
  ShellA,
  ShellB,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "tag")]
enum Arrival {
  Element,
  Callback,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, Serialize)]
struct PerShell {
  a: usize,
  b: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
struct Events {
  left: PerShell,
  ran: PerShell,
  limit: u32,
  seen: Vec<Arrival>,
}

struct Harness {
  shells: HostedIsland,
  boundary: HostedBoundary,
  ran: PerShell,
}

impl Harness {
  fn new() -> Self {
    Self {
      shells: HostedIsland::start(EVENT_LIMIT, 2, 1),
      boundary: HostedBoundary::start(WIDE_LIMIT, true),
      ran: PerShell::default(),
    }
  }

  fn take_turn(&mut self) {
    let ran = self.shells.take_turn();
    let count = |shell| ran.iter().filter(|worker| **worker == shell).count();
    self.ran = PerShell { a: count(A), b: count(B) };
  }

  fn take_arrival(&self) {
    assert!(self.boundary.sink.step(), "a message waits for the sink");
  }

  fn observe(&self) -> Events {
    let shared = self.boundary.shared.lock().unwrap();
    let arrival = |got: &u32| if *got == MARK { Arrival::Callback } else { Arrival::Element };
    Events {
      left: PerShell { a: self.shells.events_left(A), b: self.shells.events_left(B) },
      ran: self.ran,
      limit: self.shells.turn().current_limit,
      seen: shared.delivered.iter().map(arrival).collect(),
    }
  }
}

#[derive(Default)]
struct EventsDriver(Option<Harness>);

impl ReplayDriver for EventsDriver {
  type State = Events;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let harness = self.0.get_or_insert_with(Harness::new);
    match step.action_taken() {
      | "Init" => {},
      | "Send" => {
        let shell = match pick(step, "shell") {
          | Shell::ShellA => A,
          | Shell::ShellB => B,
        };
        harness.shells.send(&[shell], 1, pick(step, "events"));
      },
      | "TakeTurn" => harness.take_turn(),
      | "EmitElement" => harness.boundary.emit(1),
      | "SendCallback" => command(&harness.boundary.shared, Command::Mark),
      | "TakeArrival" => harness.take_arrival(),
      | other => panic!("unexpected action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.0.as_ref().expect("Init comes first").observe())
  }
}

impl State<EventsDriver> for Events {
  fn from_driver(driver: &EventsDriver) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Driver for EventsDriver {
  type State = Events;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

#[test]
fn a_callback_runs_behind_the_messages_that_were_sent_before_it() {
  let mut harness = Harness::new();
  harness.boundary.emit(1);
  command(&harness.boundary.shared, Command::Mark);
  harness.boundary.emit(1);
  harness.take_arrival();
  assert_eq!(harness.observe().seen, [Arrival::Element], "the callback waits for a turn of its own");
  harness.take_arrival();
  harness.take_arrival();
  assert_eq!(harness.observe().seen, [Arrival::Element, Arrival::Callback, Arrival::Element]);
}

#[test]
fn every_callback_has_the_whole_event_limit() {
  let mut harness = Harness::new();
  for _ in 0..3 {
    harness.shells.send(&[A], 1, 0);
  }
  for turn in 1..=3 {
    harness.take_turn();
    let Events { ran, limit, .. } = harness.observe();
    assert_eq!((ran.a, limit), (1, EVENT_LIMIT - 1), "turn {turn} runs one callback and starts with the whole limit");
  }
}

#[test]
fn a_callback_runs_the_shell_of_its_stage_alone() {
  let mut harness = Harness::new();
  harness.shells.send(&[A], 1, 4);
  harness.shells.send(&[B], 1, 0);
  harness.take_turn();
  assert_eq!((harness.ran, harness.observe().left.a), (PerShell { a: 3, b: 0 }, 2));
  harness.take_turn();
  assert_eq!((harness.ran, harness.observe().left.a), (PerShell { a: 0, b: 1 }, 2), "the rest of A waits");
  harness.take_turn();
  assert_eq!((harness.ran, harness.observe().left.a), (PerShell { a: 2, b: 0 }, 0));
}

/// `Resume` takes only what the actor sent to itself (`ActorGraphInterpreter.scala:1052-1054`).
#[test]
fn a_resume_does_not_run_a_shell_that_waits_for_its_own_message() {
  let mut harness = Harness::new();
  harness.shells.send(&[B], 5, 0);
  harness.shells.send(&[A], 1, 4);
  harness.take_turn();
  assert_eq!(harness.ran, PerShell { a: 0, b: 3 }, "two callbacks of B wait for a Resume");
  harness.take_turn();
  assert_eq!((harness.ran, harness.observe().left.a), (PerShell { a: 3, b: 0 }, 2), "the rest of A is mailed");
  harness.take_turn();
  assert_eq!((harness.ran, harness.observe().left.a), (PerShell { a: 0, b: 2 }, 2), "the Resume runs B alone");
  harness.take_turn();
  assert_eq!((harness.ran, harness.observe().left.a), (PerShell { a: 2, b: 0 }, 0));
}

#[test]
#[ignore = "MBT replay: requires quint CLI"]
fn async_input_events_replays_all_runs() {
  replay_mbt(SPEC, RUNS, EventsDriver::default);
}

#[test]
#[ignore = "MBT negative control: requires quint CLI"]
fn async_input_events_rejects_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, EventsDriver::default);
}
