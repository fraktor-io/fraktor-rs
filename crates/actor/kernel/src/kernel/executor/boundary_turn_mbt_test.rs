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

//! 1:1 model-based tests replaying `specs/boundary_turn.qnt` against a real
//! [`Executor`](super::Executor) with a pool (#2628).
//!
//! Each of the model's two threads is a real thread that calls
//! `Executor::run_one`. It stops wherever that call reaches code from outside
//! the system: the boundary, the executor of the pool, a subscriber of the
//! event stream and the `Drop` of a message. The places of the model are these
//! stops, so each action lets one thread go on to its next stop:
//!
//! | action | what the replay does |
//! |---|---|
//! | `post` | puts an envelope with the next number for `/system` on the boundary, as a caller's own transport does |
//! | `beginRead(t)` | thread `t` calls `run_one`, and stops in `ShardBoundary::poll` or waits for its turn |
//! | `poll(t)` | the boundary looks for an envelope and stops again if it has one |
//! | `putInList(t)` | `poll` returns the envelope, and `t` stops in the executor, or in the `Drop` of the message |
//! | `offer(t, accepts)` | the executor answers each ticket it is offered, and `t` stops in the subscriber or leaves `run_one` |
//! | `finish(t)` | the subscriber or the `Drop` returns, and `t` leaves `run_one` |
//! | `deliver` | the test thread runs the first ticket of the pool |
//! | `end` | the test thread closes the system with `finish_termination` |
//!
//! After each action the state is read from the system: the turn from
//! `boundary_poll_owner`, the numbers from the boundary, the envelope a thread
//! was handed, the list and the messages that were handled, the tickets from
//! the pool, and the refusals from the subscriber.
//!
//! The replay drives the system from two threads of its own on purpose, as the
//! turn is what such threads wait for. The pool runs its tickets on the test
//! thread, because no ticket reads the boundary of a running system.

use alloc::{format, string::String, vec::Vec};
use std::io;

use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, TestConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;

use super::boundary_turn_test::{Place, Readers};
use crate::kernel::tests::{assert_all_rejected, pick_bool, pick_i64, rejected_as_named, run_mbt_with_step};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/boundary_turn_impl.qnt";
const SEED: &str = "0x2628";

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BoundaryTurnState {
  open: bool,
  posted: i64,
  taken: i64,
  list: Vec<i64>,
  delivered: i64,
  turn: i64,
  place1: String,
  place2: String,
  carried1: i64,
  carried2: i64,
  tickets: i64,
  owed: i64,
  reports: i64,
  late_report: bool,
}

#[derive(Default)]
struct BoundaryTurnDriver {
  use_await_envelope: bool,
  readers: Readers,
  delivered: i64,
  late_report: bool,
}

impl BoundaryTurnDriver {
  fn new(use_await_envelope: bool) -> Self {
    let readers = if use_await_envelope { Readers::with_await_envelope() } else { Readers::default() };
    Self { use_await_envelope, readers, delivered: 0, late_report: false }
  }
}

fn reader(step: &dyn StepView) -> Result<usize> {
  match pick_i64(step, "t")? {
    | 1 => Ok(0),
    | 2 => Ok(1),
    | other => Err(io::Error::other(format!("unexpected thread `{other}`")).into()),
  }
}

impl ReplayDriver for BoundaryTurnDriver {
  type State = BoundaryTurnState;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig { state: &["s"], nondet: &["lastStep"] })
  }

  fn step(&mut self, step: &dyn StepView) -> Result<()> {
    match step.action_taken() {
      | "Init" => *self = Self::new(self.use_await_envelope),
      | "Post" => self.readers.post(),
      | "BeginRead" | "Poll" | "PutInList" | "Finish" => {
        self.readers.go(reader(step)?, true);
      },
      | "Offer" => {
        let (closed, before) = (self.readers.listed().is_none(), self.readers.reports());
        self.readers.offer(reader(step)?, pick_bool(step, "accepts")?);
        self.late_report |= closed && self.readers.reports() > before;
      },
      | "Deliver" => {
        let handled = self.readers.deliver();
        let [number] = handled[..] else {
          return Err(io::Error::other(format!("one ticket has handled {handled:?}")).into());
        };
        self.delivered = number;
      },
      | "End" => self.readers.end(),
      | action => return Err(io::Error::other(format!("unexpected action `{action}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for BoundaryTurnDriver {
  type State = BoundaryTurnState;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result<()> {
    ReplayDriver::step(self, step)
  }
}

/// The model's name of a place, and the envelope that is in the reader's hands
/// there.
fn place_and_envelope(place: Place) -> (String, i64) {
  let (name, envelope) = match place {
    | Place::Out => ("out", 0),
    | Place::Waiting => ("waiting", 0),
    | Place::Reading => ("reading", 0),
    | Place::Carrying(number) => ("carrying", number),
    | Place::Offering => ("offering", 0),
    | Place::Reporting => ("reporting", 0),
    | Place::Waking => ("waking", 0),
    | Place::Dropping => ("dropping", 0),
  };
  (String::from(name), envelope)
}

impl State<BoundaryTurnDriver> for BoundaryTurnState {
  fn from_driver(driver: &BoundaryTurnDriver) -> Result<Self> {
    let readers = &driver.readers;
    let listed = readers.listed();
    let (place1, carried1) = place_and_envelope(readers.place(0));
    let (place2, carried2) = place_and_envelope(readers.place(1));
    Ok(Self {
      open: listed.is_some(),
      posted: readers.posted(),
      taken: readers.waiting().first().map_or(readers.posted(), |next| next - 1),
      list: listed.unwrap_or_default(),
      delivered: driver.delivered,
      turn: readers.turn().map_or(Ok(0), |reader| i64::try_from(reader + 1))?,
      place1,
      place2,
      carried1,
      carried2,
      tickets: i64::try_from(readers.tickets())?,
      owed: i64::try_from(readers.owed())?,
      reports: i64::try_from(readers.reports())?,
      late_report: driver.late_report,
    })
  }
}

fn named_run(run: &str) -> Config<TestConfig> {
  Config {
    test_name: run.into(),
    gen_config: TestConfig { spec: SPEC.into(), main: None, test: run.into(), max_samples: Some(1), seed: SEED.into() },
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn boundary_turn_matches_quint_spec() {
  for run in [
    "fixedASecondThreadReadsWhileThePoolIsAskedTest",
    "fixedASecondThreadReadsWhileARefusalIsReportedTest",
    "fixedASecondThreadReadsWhileAnEnvelopeIsDroppedTest",
    "fixedARefusalAfterTheEndIsNotReportedTest",
    "fixedASecondThreadWaitsForTheEnvelopeOfTheFirstTest",
    "fixedAnEmptyBoundaryPassesTheTurnOnTest",
  ] {
    let replay_result = if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_run(run)), BoundaryTurnDriver::default())
    } else {
      run_test(BoundaryTurnDriver::default(), named_run(run))
    };
    if let Err(error) = replay_result {
      panic!("{run}: {error:#}");
    }
  }
  run_mbt_with_step(
    "boundary_turn_matches_quint_spec",
    SPEC,
    "replayStep",
    SEED,
    300,
    16,
    BoundaryTurnDriver::default(),
  );
  run_mbt_with_step(
    "boundary_turn_await_envelope_matches_quint_spec",
    SPEC,
    "replayStep",
    SEED,
    150,
    16,
    BoundaryTurnDriver::new(true),
  );
}

type Differs = fn(&BoundaryTurnState, &BoundaryTurnState) -> bool;

/// Whether a thread of `state` is at `place` and has the turn.
fn has_the_turn_at(state: &BoundaryTurnState, place: &str) -> bool {
  (state.turn == 1 && state.place1 == place) || (state.turn == 2 && state.place2 == place)
}

/// The turn lasts while the pool is asked. The real turn has ended by then.
fn until_offered_differs(model: &BoundaryTurnState, rust: &BoundaryTurnState) -> bool {
  has_the_turn_at(model, "offering") && !has_the_turn_at(rust, "offering")
}

/// The turn lasts while a refused envelope is dropped. The real turn has ended
/// by then.
fn until_dropped_differs(model: &BoundaryTurnState, rust: &BoundaryTurnState) -> bool {
  has_the_turn_at(model, "dropping") && !has_the_turn_at(rust, "dropping")
}

/// The subscribers hear of a refusal by the closed system. The real ones do
/// not.
fn late_report_differs(model: &BoundaryTurnState, rust: &BoundaryTurnState) -> bool {
  model.late_report && !rust.late_report && model.reports == rust.reports + 1
}

/// A thread reads without a turn. The real one has it.
fn no_turn_differs(model: &BoundaryTurnState, rust: &BoundaryTurnState) -> bool {
  model.turn == 0 && has_the_turn_at(rust, "reading")
}

/// The thread leaves the envelope in the list. The real one offers its ticket.
fn no_ticket_differs(model: &BoundaryTurnState, rust: &BoundaryTurnState) -> bool {
  let left = |model: &str, rust: &str| model == "out" && rust == "offering";
  model.list == rust.list && (left(&model.place1, &rust.place1) || left(&model.place2, &rust.place2))
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn boundary_turn_rejects_each_mutant() {
  let runs: [(&str, &str, Differs); 6] = [
    ("oldReportsInItsTurnTest", "PutInList", until_offered_differs),
    ("untilOfferedWaitsForThePoolTest", "PutInList", until_offered_differs),
    ("untilDroppedWaitsForTheDropTest", "PutInList", until_dropped_differs),
    ("reportsAfterTheEndTest", "Offer", late_report_differs),
    ("noTurnOvertakesTest", "BeginRead", no_turn_differs),
    ("noTicketLeavesTheEnvelopeTest", "PutInList", no_ticket_differs),
  ];
  assert_all_rejected(runs.map(|(run, at, differs)| {
    rejected_as_named(run, BoundaryTurnDriver::default(), Some(at), differs, |driver| {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &(named_run(run)), driver)
      } else {
        run_test(driver, named_run(run))
      }
    })
  }));
}
