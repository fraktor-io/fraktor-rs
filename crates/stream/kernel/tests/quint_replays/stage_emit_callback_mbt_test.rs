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

//! Replays `specs/interface/stage_emit_callback_contract.qnt` on a stage in a running graph, which emits what
//! the spec says to a receiver that asks when the spec does.

use std::sync::{Arc, Mutex};

use fraktor_stream_domain::graph_ops::GraphWiringError;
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

const SPEC: &str = "specs/interface/stage_emit_callback_contract.qnt";
const OUT: OutletId = OutletId::new(0);

const RUNS: &[(&str, usize)] = &[
  ("emitsAllThingsBeforeCompletingTest", 9),
  ("aWaitingDemandRunsTheCallbackAtOnceTest", 9),
  ("theCallbackEmitsBehindTheWaitingCallsTest", 7),
  ("aCompletionPassesAWholeEmitMultipleTest", 7),
  ("aCompletionCutsOffTheOtherCallsTest", 5),
  ("aLaterCallReplacesWhatHangsBehindTheTailTest", 8),
  ("aCompletionBehindATailThatIsGoneIsLostTest", 10),
  ("aCompletionByTheCallbackDropsTheQueueTest", 4),
  ("twoCompletionsNeverCompleteTest", 7),
  ("anEmptyQueueCompletesAtOnceTest", 3),
];

const MUTANTS: &[Mutant<'_>] = &[
  Mutant {
    name: "BugEmitMultipleIsSplit",
    run: "aCompletionPassesAWholeEmitMultipleTest",
    edits: &[
      ("val entries = callsOf(callback)", "val entries = if (callback == EmitsMultiple) 3 else callsOf(callback)"),
      // The outlet is completed then, and nobody can ask.
      (".then(ask).then(ask).then(ask).expect(state.last == 3 and state.outlet == Open and invariant)", ".then(ask)"),
    ],
    violates: ("aCallIsOneEntry", "ask"),
    diverges: r#"aCompletionPassesAWholeEmitMultipleTest step 4 Ask.outlet: expected {"tag":"Completed"}, got {"tag":"Open"}"#,
  },
  Mutant {
    name: "BugEveryCallOfTheCallbackBecomesTheTail",
    run: "aLaterCallReplacesWhatHangsBehindTheTailTest",
    edits: &[(
      "tail: s.tail.set(pushed, added), newest",
      "tail: s.tail.set(pushed, if (s.next.get(added) == NONE) added else s.tail.get(added)), newest",
    )],
    violates: ("theLastAddedIsTheTail", "ask"),
    diverges: "aLaterCallReplacesWhatHangsBehindTheTailTest step 7 Ask.last: expected 4, got 6",
  },
  Mutant {
    name: "BugCallbackIsDropped",
    run: "theCallbackEmitsBehindTheWaitingCallsTest",
    edits: &[("calledBack(s, s.callback.get(pushed))", "calledBack(s, Nothing)")],
    violates: ("everyDueCallbackRuns", "ask"),
    diverges: "theCallbackEmitsBehindTheWaitingCallsTest step 3 Ask.called: expected 0, got 1",
  },
  Mutant {
    name: "BugCompletionPassesNoCall",
    run: "aCompletionCutsOffTheOtherCallsTest",
    edits: &[
      ("else if (passed == NONE) { ...s, head: NONE,", "else if (pushed != NONE) { ...s, head: passed,"),
      // The outlet is completed then, and nobody can ask.
      (
        ".expect(state.outlet == Open and invariant)\n    .then(ask).expect(state.last == 3 and",
        ".expect(state.last == 3 and",
      ),
    ],
    violates: ("aCompletedOutletHasNoQueue", "ask"),
    diverges: r#"aCompletionCutsOffTheOtherCallsTest step 3 Ask.outlet: expected {"tag":"Completed"}, got {"tag":"Open"}"#,
  },
  Mutant {
    name: "BugCompletionByTheCallbackIsLost",
    run: "aCompletionByTheCallbackDropsTheQueueTest",
    edits: &[("outlet: if (closes) Completed else s.outlet", "outlet: s.outlet")],
    violates: ("aCompletionByACallbackDoesNotWait", "ask"),
    diverges: r#"aCompletionByTheCallbackDropsTheQueueTest step 3 Ask.outlet: expected {"tag":"Open"}, got {"tag":"Completed"}"#,
  },
  Mutant {
    name: "BugWaitingDemandIsOverlooked",
    run: "aWaitingDemandRunsTheCallbackAtOnceTest",
    edits: &[
      ("if (s.demand) calledBack(sent, callback) else suspended", "if (sent.demand) sent else suspended"),
      // The model ends there.
      ("\n    .then(ask).then(ask).then(ask).expect(state.last == 4 and state.got == 4 and invariant)", ""),
      ("\n    .then(ask).then(emitMultiple).expect(state.last == 5 and state.got == 5 and invariant)", ""),
      ("\n    .then(ask).expect(state.last == 5 and state.got == 6 and state.head == NONE and invariant)", ""),
    ],
    violates: ("aDemandWaitsOnlyBehindNoElement", "emit"),
    diverges: "aWaitingDemandRunsTheCallbackAtOnceTest step 2 Emit.called: expected 0, got 1",
  },
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(tag = "tag")]
enum Then {
  Nothing,
  EmitsOne,
  EmitsThree,
  EmitsMultiple,
  Completes,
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
  Emit(Then),
  EmitMultiple,
  Complete,
}

#[derive(Default)]
struct Hand {
  /// The number of the last call. The elements of a call carry its number.
  made: u32,
  /// How many callbacks have run.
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
    match call {
      | Call::Emit(then) => self.emit(cx, then),
      | Call::EmitMultiple => self.emit_multiple::<2>(cx),
      | Call::Complete => {
        self.next_number();
        cx.complete(OUT);
        Ok(())
      },
    }
  }

  fn emit(&self, cx: &mut StageContext<'_>, then: Then) -> Result<(), StreamError> {
    let number = self.next_number();
    if then == Then::Nothing {
      return cx.emit(OUT, number).map_err(StreamError::from_protocol);
    }
    let emitter = self.clone();
    cx.emit_and_then(OUT, number, move |cx| emitter.call_back(cx, then))
  }

  fn emit_multiple<const COUNT: usize>(&self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.emit_multiple(OUT, [self.next_number(); COUNT]).map_err(StreamError::from_protocol)
  }

  fn call_back(&self, cx: &mut StageContext<'_>, then: Then) -> Result<(), StreamError> {
    self.0.lock().expect("hand").called += 1;
    match then {
      | Then::Nothing => Ok(()),
      | Then::EmitsOne => self.emit(cx, Then::Nothing),
      | Then::EmitsThree => (0..3).try_for_each(|_| self.emit(cx, Then::Nothing)),
      | Then::EmitsMultiple => self.emit_multiple::<3>(cx),
      | Then::Completes => {
        cx.complete(OUT);
        Ok(())
      },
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

  fn graph(&self) -> Result<RunnableGraph<NotUsed>, GraphWiringError> {
    let mut builder = GraphDsl::new();
    let emitted = builder.add(self.emitter.clone());
    let received = builder.add(self.receiver.clone().stage((1, 0), |stage| Inlet::<u32>::new(stage, 0)));
    builder.connect(emitted, received)?;
    let mat = builder.not_used();
    Ok(RunnableGraph::from_graph(builder.build(mat)?))
  }
}

impl ReplayDriver for Emitting {
  type State = Seen;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    match step.action_taken() {
      | "Begin" => {
        self.graph().expect("a closed graph").run(&self.system.materializer).expect("a running graph");
      },
      | "Emit" => self.emitter.call(Call::Emit(pick(step, "callback"))),
      | "EmitMultiple" => self.emitter.call(Call::EmitMultiple),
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
fn stage_emit_callback_replays_the_runs() {
  replay_mbt(SPEC, RUNS, Emitting::on_this_thread);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_emit_callback_replays_the_runs_on_threads() {
  replay_mbt(SPEC, RUNS, Emitting::on_threads);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stage_emit_callback_rejects_the_mutants() {
  assert_rejects_mutants(SPEC, MUTANTS, Emitting::on_this_thread);
}
