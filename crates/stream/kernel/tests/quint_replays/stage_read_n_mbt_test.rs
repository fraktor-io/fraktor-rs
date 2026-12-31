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

//! Replays `specs/interface/stage_read_n_contract.qnt` on a stage in a running graph, which reads what the spec
//! says from a sender that gives, completes and fails when the spec does.

use std::sync::{Arc, Mutex, MutexGuard};

use fraktor_stream_domain::port::PortProtocolError;
use fraktor_stream_kernel::kernel::{
  dsl::RunnableGraph,
  error::StreamError,
  graph_ops::{GraphDsl, GraphStage},
  io::IllegalStateError,
  shape::{Inlet, InletId, Outlet},
  stage::{callback::AsyncCallback, CreateContext, InHandler, StageContext, StageLogic},
  traversal::NotUsed,
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant},
  port_user::{Act, PortUser},
  resting_system::RestingSystem,
};

const SPEC: &str = "specs/interface/stage_read_n_contract.qnt";
const IN: InletId = InletId::new(0);

const RUNS: &[(&str, usize)] = &[
  ("aReadGetsItsElementsTest", 6),
  ("aCompletionPassesWhatWasReadTest", 5),
  ("aCompletionWithoutAnElementPassesNothingTest", 3),
  ("aFailureOnlyReachesTheHandlerTest", 4),
  ("aWaitingElementIsTheFirstTest", 8),
  ("aSecondReadIsRefusedTest", 7),
  ("andThenMayReadAgainTest", 6),
  ("aClosedInletHasOnlyItsLastElementTest", 6),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugTheHandlerStaysInCharge",
    run: "aFailureOnlyReachesTheHandlerTest",
    edits: &[("val read = s.reading.left > 0\n    {", "val read = s.reading.left > MAX_GIVEN\n    {")],
    violates: ("everyReadIsAccountedFor", "give"),
    diverges: "aFailureOnlyReachesTheHandlerTest step 2 Give.handled: expected 1, got 0",
  },
  Mutant {
    name: "BugAWaitingElementIsOverlooked",
    run: "aWaitingElementIsTheFirstTest",
    edits: &[
      ("val held = if (s.waiting) 1 else 0", "val held = 0"),
      (
        "end: s.end, demand: true, waiting: false, given: s.given, reads: s.reads + 1",
        "end: s.end, demand: true, waiting: s.waiting, given: s.given, reads: s.reads + 1",
      ),
    ],
    violates: ("aReadingLeavesNoElement", "read"),
    diverges: "aWaitingElementIsTheFirstTest step 7 Give.finished: expected 1, got 2",
  },
  Mutant {
    name: "BugTheHandlerMissesTheEndOfARead",
    run: "aCompletionPassesWhatWasReadTest",
    edits: &[("heard: end, closedBefore", "heard: if (read) Open else end, closedBefore")],
    violates: ("theHandlerHearsTheEnd", "failInlet"),
    diverges: r#"aCompletionPassesWhatWasReadTest step 4 Finish.heard: expected {"tag":"Open"}, got {"tag":"Completed"}"#,
  },
  Mutant {
    name: "BugTheHandlerHearsTheEndFirst",
    run: "aCompletionWithoutAnElementPassesNothingTest",
    edits: &[("heard: end, closedBefore: closed", "heard: end, closedBefore: s.seen.closed")],
    violates: ("onCloseRunsBeforeTheHandler", "finish"),
    diverges: "aCompletionWithoutAnElementPassesNothingTest step 2 Finish.closedBefore: expected 0, got 1",
  },
  Mutant {
    name: "BugAFailureClosesTheRead",
    run: "aFailureOnlyReachesTheHandlerTest",
    edits: &[("val closes = read and end == Completed", "val closes = read")],
    violates: ("aFailureClosesNoRead", "failInlet"),
    diverges: "aFailureOnlyReachesTheHandlerTest step 3 Fail.closed: expected 1, got 0",
  },
  Mutant {
    name: "BugASecondReadReplacesTheFirst",
    run: "aSecondReadIsRefusedTest",
    edits: &[
      ("      else if (state.reading.left > 0) refusedRead(state, AlreadyReading)\n", ""),
      // The second read wants one element, and no other is pulled.
      (".then(give).then(give).expect(state.seen.passed == 2", ".then(give).expect(state.seen.passed == 2"),
    ],
    violates: ("everyReadIsAccountedFor", "read"),
    diverges: r#"aSecondReadIsRefusedTest step 3 Read.answer: expected {"tag":"Accepted"}, got {"tag":"AlreadyReading"}"#,
  },
  Mutant {
    name: "BugAndThenMayNotReadAgain",
    run: "andThenMayReadAgainTest",
    edits: &[
      ("val continues = again and s.end == Open", "val continues = again and s.end == Failed"),
      ("if (again and not(continues)) InletClosed", "if (again and not(continues)) AlreadyReading"),
      // Nothing is pulled then, and the sender cannot give.
      ("\n    .then(give).expect(state.seen.finished == 2 and state.seen.newest == 2 and invariant)", ""),
      ("\n    .then(ask).then(give).expect(state.seen.handled == 1 and invariant)", ""),
    ],
    violates: ("onlyAReadingRefusesARead", "give"),
    diverges: r#"andThenMayReadAgainTest step 2 Give.answer: expected {"tag":"AlreadyReading"}, got {"tag":"Accepted"}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum End {
  Open,
  Completed,
  Failed,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Answer {
  Accepted,
  AlreadyReading,
  InletClosed,
}

/// The part of the state of the spec that the stage sees.
#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Seen {
  handled: usize,
  heard: End,
  closed_before: usize,
  finished: usize,
  closed: usize,
  passed: usize,
  newest: u32,
  answer: Answer,
}

/// What the stage does next.
enum Call {
  Read { count: usize, again: bool },
  Ask,
}

struct Hand {
  seen: Seen,
  calls: Option<AsyncCallback<Call>>,
}

/// A stage that reads when the test tells it to. Its own handler leaves the elements where they are.
#[derive(Clone)]
struct Reader(Arc<Mutex<Hand>>);

impl Reader {
  fn new() -> Self {
    let seen = Seen {
      handled: 0,
      heard: End::Open,
      closed_before: 0,
      finished: 0,
      closed: 0,
      passed: 0,
      newest: 0,
      answer: Answer::Accepted,
    };
    Self(Arc::new(Mutex::new(Hand { seen, calls: None })))
  }

  fn hand(&self) -> MutexGuard<'_, Hand> {
    self.0.lock().expect("hand")
  }

  fn call(&self, call: Call) {
    let calls = self.hand().calls.clone();
    calls.expect("the stage was materialized").invoke(call);
  }

  fn perform(&self, cx: &mut StageContext<'_>, call: Call) -> Result<(), StreamError> {
    match call {
      | Call::Read { count, again } => {
        self.read(cx, count, again);
        Ok(())
      },
      | Call::Ask => cx.pull(IN).map_err(StreamError::from_protocol),
    }
  }

  fn read(&self, cx: &mut StageContext<'_>, count: usize, again: bool) {
    let (reader, closing) = (self.clone(), self.clone());
    let and_then = move |cx: &mut StageContext<'_>, elements: Vec<u32>| {
      reader.pass(&elements);
      reader.hand().seen.finished += 1;
      if again {
        reader.read(cx, 1, false);
      }
      Ok(())
    };
    let on_close = move |_: &mut StageContext<'_>, elements: Vec<u32>| {
      closing.pass(&elements);
      closing.hand().seen.closed += 1;
      Ok(())
    };
    if let Err(error) = cx.read_n(IN, count, and_then, on_close) {
      self.hand().seen.answer = refusal(&error);
    }
  }

  fn pass(&self, elements: &[u32]) {
    assert!(elements.windows(2).all(|pair| pair[0] + 1 == pair[1]), "{elements:?} are in order");
    let mut hand = self.hand();
    hand.seen.passed = elements.len();
    hand.seen.newest = elements.last().copied().unwrap_or(0);
  }

  fn hear(&self, end: End) {
    let mut hand = self.hand();
    hand.seen.heard = end;
    hand.seen.closed_before = hand.seen.closed;
  }
}

fn refusal(error: &StreamError) -> Answer {
  if let Some(reading) = error.downcast_ref::<IllegalStateError>() {
    assert_eq!(reading.to_string(), "already reading on inlet 0");
    return Answer::AlreadyReading;
  }
  let closed = StreamError::from_protocol(PortProtocolError::CannotPullClosedPort);
  assert_eq!(error.to_string(), closed.to_string());
  Answer::InletClosed
}

impl InHandler for Reader {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.hand().seen.handled += 1;
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.hear(End::Completed);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.hear(End::Failed);
    Ok(())
  }
}

impl GraphStage for Reader {
  type Mat = NotUsed;
  type Shape = Inlet<u32>;

  fn inlet_count(&self) -> usize {
    1
  }

  fn outlet_count(&self) -> usize {
    0
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Inlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, outlets);
    logic.set_in_handler(0, Box::new(self.clone()));
    logic.set_pre_start(|cx| {
      cx.set_keep_going(true);
      Ok(())
    });
    let reader = self.clone();
    let calls = logic.async_callback(move |cx, call| reader.perform(cx, call));
    self.hand().calls = Some(calls);
    Ok((logic, NotUsed))
  }
}

struct Reading {
  threads: bool,
  system: RestingSystem,
  sender: PortUser,
  reader: Reader,
  given: u32,
}

impl Reading {
  fn new(threads: bool, system: RestingSystem) -> Self {
    Self { threads, system, sender: PortUser::default(), reader: Reader::new(), given: 0 }
  }

  fn on_this_thread() -> Self {
    Self::new(false, RestingSystem::on_this_thread())
  }

  fn on_threads() -> Self {
    Self::new(true, RestingSystem::on_threads())
  }

  fn graph(&self) -> RunnableGraph<NotUsed> {
    let mut builder = GraphDsl::new();
    let sent = builder.add(self.sender.clone().stage((0, 1), |stage| Outlet::<u32>::new(stage, 0)));
    let read = builder.add(self.reader.clone());
    builder.connect(sent, read).expect("free ports");
    RunnableGraph::from_graph(builder.build_closed().expect("a closed graph"))
  }
}

impl ReplayDriver for Reading {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.reader.hand().seen.answer = Answer::Accepted;
    match step.action_taken() {
      | "Begin" => {
        self.graph().run(&self.system.materializer).expect("a running graph");
      },
      | "Read" => self.reader.call(Call::Read { count: pick(step, "count"), again: pick(step, "again") }),
      | "Ask" => self.reader.call(Call::Ask),
      | "Give" => {
        self.given += 1;
        self.sender.act(Act::Give(self.given));
      },
      | "Finish" => self.sender.act(Act::Complete),
      | "Fail" => self.sender.act(Act::Fail(StreamError::from_message("broken"))),
      // The model has ended: the graph only settles before the state is compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.reader.hand().seen)
  }
}

impl Driver for Reading {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Reading> for Seen {
  fn from_driver(driver: &Reading) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Reading {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    assert_eq!(self.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_read_n_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Reading::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_read_n_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Reading::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_read_n_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Reading::on_this_thread);
}
