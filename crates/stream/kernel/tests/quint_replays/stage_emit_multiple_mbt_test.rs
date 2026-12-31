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

//! Replays `specs/interface/stage_emit_multiple_contract.qnt` on a stage in a running graph, which emits what
//! the spec says to a receiver that asks when the spec does.

use std::sync::{Arc, Mutex};

use fraktor_stream_kernel::kernel::{
  dsl::RunnableGraph,
  error::StreamError,
  graph_ops::{GraphDsl, GraphStage},
  shape::{Inlet, Outlet, OutletId},
  stage::{callback::AsyncCallback, CreateContext, OutHandler, StageContext, StageLogic},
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

const SPEC: &str = "specs/interface/stage_emit_multiple_contract.qnt";
const OUT: OutletId = OutletId::new(0);

const RUNS: &[(&str, usize)] = &[
  ("andThenRunsAfterNoElementTest", 4),
  ("aSpliteratorEndsAtThePullBehindItTest", 5),
  ("anIteratorEndsWithItsLastElementTest", 7),
  ("anEmptySpliteratorWaitsForAPullTest", 4),
  ("theNextEmissionMissesThePullTest", 7),
  ("aCompletionFollowsTheEndOfASpliteratorTest", 6),
  ("aCompletionLetsTheElementOfAndThenPassTest", 5),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugNoElementWaitsForAPull",
    run: "andThenRunsAfterNoElementTest",
    edits: &[("if (count == sent)", "if (count == sent and s.demand)")],
    violates: ("anIteratorWaitsWithAnElement", "emitAll"),
    diverges: "andThenRunsAfterNoElementTest step 3 EmitAll.called: expected 1, got 2",
  },
  Mutant {
    name: "BugAndThenIsDropped",
    run: "anIteratorEndsWithItsLastElementTest",
    edits: &[("called: s.seen.called + (if (andThen == Absent) 0 else 1)", "called: s.seen.called")],
    violates: ("everyAndThenRunsOrWaits", "ask"),
    diverges: "anIteratorEndsWithItsLastElementTest step 3 Ask.called: expected 0, got 1",
  },
  Mutant {
    name: "BugTheEndOfASpliteratorTakesTheDemand",
    run: "anEmptySpliteratorWaitsForAPullTest",
    edits: &[(
      "false, first.number, s.made, true, s.queue.tail(), first.andThen, OfSpliterator",
      "false, first.number, s.made, false, s.queue.tail(), first.andThen, OfSpliterator",
    )],
    violates: ("everyPullPushesOrWaits", "ask"),
    diverges: "anEmptySpliteratorWaitsForAPullTest step 3 EmitSplit.called: expected 1, got 2",
  },
  Mutant {
    name: "BugASpliteratorLooksAhead",
    run: "aSpliteratorEndsAtThePullBehindItTest",
    edits: &[
      ("first.left == 1 and first.emitting == OfIterator", "first.left == 1"),
      ("s.queue.tail(), first.andThen, OfIterator)", "s.queue.tail(), first.andThen, first.emitting)"),
    ],
    violates: ("theEndOfASpliteratorPushesNothing", "ask"),
    diverges: "aSpliteratorEndsAtThePullBehindItTest step 3 Ask.called: expected 1, got 0",
  },
  Mutant {
    name: "BugACompletionWaitsForAPull",
    run: "aCompletionFollowsTheEndOfASpliteratorTest",
    edits: &[("val completes = completionIsNext and waiting.length() == 1", "val completes = false")],
    violates: ("aCompletionWaitsOnlyBehindAnEmission", "ask"),
    diverges: r#"aCompletionFollowsTheEndOfASpliteratorTest step 4 Ask.outlet: expected {"tag":"Open"}, got {"tag":"Completed"}"#,
  },
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Then {
  Counts,
  EmitsOne,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Ending {
  Open,
  Completed,
}

/// The part of the state of the spec that the stage and the receiver see.
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
struct Seen {
  got: usize,
  last: u32,
  called: usize,
  outlet: Ending,
}

/// What the stage does next.
enum Call {
  EmitAll { count: usize, then: Then },
  EmitSplit { count: usize, then: Then },
  Complete,
}

#[derive(Default)]
struct Hand {
  /// The number of the last call. The elements of a call carry its number.
  made: u32,
  /// How many `and_then` have run.
  called: usize,
  calls: Option<AsyncCallback<Call>>,
}

/// A stage that emits what the test tells it, and never by itself.
#[derive(Clone, Default)]
struct Emitter(Arc<Mutex<Hand>>);

impl Emitter {
  fn next_number(&self) -> u32 {
    let mut hand = self.0.lock().expect("hand");
    hand.made += 1;
    hand.made
  }

  fn call(&self, call: Call) {
    let calls = self.0.lock().expect("hand").calls.clone();
    calls.expect("the stage was materialized").invoke(call);
  }

  fn perform(&self, cx: &mut StageContext<'_>, call: Call) -> Result<(), StreamError> {
    let emitter = self.clone();
    match call {
      | Call::EmitAll { count, then } => {
        cx.emit_multiple_and_then(OUT, vec![self.next_number(); count], move |cx| emitter.call_back(cx, then))
      },
      | Call::EmitSplit { count, then } => {
        cx.emit_multiple_spliterator(OUT, vec![self.next_number(); count], move |cx| emitter.call_back(cx, then))
      },
      | Call::Complete => {
        cx.complete(OUT);
        Ok(())
      },
    }
  }

  fn call_back(&self, cx: &mut StageContext<'_>, then: Then) -> Result<(), StreamError> {
    self.0.lock().expect("hand").called += 1;
    match then {
      | Then::Counts => Ok(()),
      | Then::EmitsOne => cx.emit(OUT, self.next_number()).map_err(StreamError::from_protocol),
    }
  }
}

impl OutHandler for Emitter {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl GraphStage for Emitter {
  type Mat = NotUsed;
  type Shape = Outlet<u32>;

  fn inlet_count(&self) -> usize {
    0
  }

  fn outlet_count(&self) -> usize {
    1
  }

  fn shape(&self, stage: usize) -> Self::Shape {
    Outlet::new(stage, 0)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, outlets);
    logic.set_out_handler(0, Box::new(self.clone()));
    let emitter = self.clone();
    let calls = logic.async_callback(move |cx, call| emitter.perform(cx, call));
    self.0.lock().expect("hand").calls = Some(calls);
    Ok((logic, NotUsed))
  }
}

struct Emitting {
  threads: bool,
  system: RestingSystem,
  emitter: Emitter,
  receiver: PortUser,
}

impl Emitting {
  fn new(threads: bool, system: RestingSystem) -> Self {
    Self { threads, system, emitter: Emitter::default(), receiver: PortUser::default() }
  }

  fn on_this_thread() -> Self {
    Self::new(false, RestingSystem::on_this_thread())
  }

  fn on_threads() -> Self {
    Self::new(true, RestingSystem::on_threads())
  }

  fn graph(&self) -> RunnableGraph<NotUsed> {
    let mut builder = GraphDsl::new();
    let emitted = builder.add(self.emitter.clone());
    let received = builder.add(self.receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0)));
    builder.connect(emitted, received).expect("free ports");
    RunnableGraph::from_graph(builder.build_closed().expect("a closed graph"))
  }
}

impl ReplayDriver for Emitting {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state", "seen"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Begin" => {
        self.graph().run(&self.system.materializer).expect("a running graph");
      },
      | "EmitAll" => self.emitter.call(Call::EmitAll { count: pick(step, "count"), then: pick(step, "andThen") }),
      | "EmitSplit" => self.emitter.call(Call::EmitSplit { count: pick(step, "count"), then: pick(step, "andThen") }),
      | "Complete" => self.emitter.call(Call::Complete),
      | "Ask" => self.receiver.act(Act::Ask),
      // The model has ended: the graph only settles before the state is compared again.
      | "Idle" => {},
      | other => panic!("the driver does not know the action `{other}`"),
    }
    self.system.rest();
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let receiver = self.receiver.sight();
    let outlet = match receiver.input_end {
      | None => Ending::Open,
      | Some("completed") => Ending::Completed,
      | Some(other) => panic!("the stream {other}"),
    };
    let called = self.emitter.0.lock().expect("hand").called;
    Ok(Seen { got: receiver.got, last: receiver.last, called, outlet })
  }
}

impl Driver for Emitting {
  type State = Seen;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Emitting> for Seen {
  fn from_driver(driver: &Emitting) -> QuintResult<Self> {
    driver.observe_state()
  }
}

impl Drop for Emitting {
  /// A run on threads says nothing about threads if they have done nothing.
  fn drop(&mut self) {
    assert_eq!(self.system.pooled_runs() > 0, self.threads, "the actors run where the test wants them to");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_emit_multiple_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Emitting::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_emit_multiple_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Emitting::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_emit_multiple_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Emitting::on_this_thread);
}
