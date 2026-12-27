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

//! Replays `specs/impl/graph_interpreter_hoisted_catch_impl.qnt` over real graphs: a source, the tested stage and
//! a sink that asks for one element at a time, or an interpreter actor with an endless shell.

use std::{
  mem,
  sync::{
    atomic::{
      AtomicBool, AtomicUsize,
      Ordering::{Relaxed, SeqCst},
    },
    Arc, Mutex,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, supervision::ActorError, Actor, ActorContext, Props},
  message::Message,
};
use fraktor_stream_kernel::{
  async_time::FlowWithContext,
  kernel::{
    attributes::Attributes,
    error::StreamError,
    fusing::{ActorGraphInterpreter, GraphInterpreterShell},
    graph_ops::{GraphDsl, GraphStage},
    interpreter::{Connection, GraphInterpreter},
    operators::{recover::RecoverSource, AccumulateStage, FlowStage, MapStage, SourceStage},
    shape::{Inlet, InletId, Outlet, OutletId},
    stage::{
      callback::AsyncCallback, CreateContext, InHandler, InOutHandler, MaterializationEnv, OutHandler, StageContext,
      StageLogic,
    },
    stage_actor::StreamSupervisor,
    supervision::SupervisionDecider,
    traversal::NotUsed,
  },
};
use fraktor_stream_kernel_domain::supervision::SupervisionDirective;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  log_records::LogRecords,
  mbt_support_test::{assert_rejects_run_mutants, pick, replay_mbt},
  step_executor::StepExecutor,
};

const SPEC: &str = "specs/impl/graph_interpreter_hoisted_catch_impl.qnt";
const EVENT_LIMIT: usize = 100;
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);
const SOURCE: usize = 0;
const SINK: usize = 1;
const FLOW: usize = 2;
const BAD: i32 = 2;
const TAIL: i32 = 9;
const STEPPED: &str = "stream-test.stepped-dispatcher";
/// `SYNC_LIMIT` of the spec.
const SYNC_LIMIT: u32 = 40;
/// Gives a shell the 16 events of `SHELL_LIMIT`.
const INPUT_BUFFER: u32 = 1;

const RUNS: &[(&str, usize)] = &[
  ("mapStopIsSilentTest", 5),
  ("pairStopIsSilentTest", 5),
  ("foldStopIsSilentTest", 4),
  ("foldCompletesTest", 5),
  ("customDeciderIsAskedTest", 5),
  ("resumeSkipsTheElementTest", 7),
  ("concatKeepsItsFailureTest", 7),
  ("statefulMapEmitsItsTailTest", 5),
  ("iteratorStopIsSilentTest", 3),
  ("sizeHintPanicIsUnknownTest", 4),
  ("silentStageLogsItsStartTest", 2),
  ("silentStageLogsItsStopTest", 4),
  ("foldSeedIsLoggedTest", 2),
  ("ownPanicStopsTheHandlerTest", 5),
  ("ownStartPanicStopsTheHandlerTest", 2),
  ("ownFinishPanicIsLoggedTest", 3),
  ("ownStopPanicIsLoggedTest", 3),
  ("completesThenPanicsTest", 5),
  ("ownCompletesTest", 4),
  ("panicKeepsTheBatchTest", 3),
  ("inputRunsAheadOfTheResumeTest", 3),
  ("silentStopKeepsTheChasedPullTest", 3),
  ("silentStopQueuesTheChasedPushTest", 3),
];

/// The mutant runs of the spec, each with the first state that the production code does not follow.
const MUTANTS: &[(&str, &str)] = &[
  (
    "mutantLogsMapStopTest",
    r#"step 4 Give.logs: expected {"portEvent":true,"starting":false,"stopping":false}, got {"portEvent":false,"starting":false,"stopping":false}"#,
  ),
  (
    "mutantLogsPairStopTest",
    r#"step 4 Give.logs: expected {"portEvent":true,"starting":false,"stopping":false}, got {"portEvent":false,"starting":false,"stopping":false}"#,
  ),
  (
    "mutantLogsFoldStopTest",
    r#"step 3 Give.logs: expected {"portEvent":true,"starting":false,"stopping":false}, got {"portEvent":false,"starting":false,"stopping":false}"#,
  ),
  (
    "mutantSilencesPreStartTest",
    r#"step 1 Start.logs: expected {"portEvent":false,"starting":false,"stopping":false}, got {"portEvent":false,"starting":true,"stopping":false}"#,
  ),
  (
    "mutantSilencesPostStopTest",
    r#"step 2 Finish.logs: expected {"portEvent":false,"starting":false,"stopping":false}, got {"portEvent":false,"starting":false,"stopping":true}"#,
  ),
  ("mutantDropsPostStopTest", "step 4 Give.cleanups: expected 0, got 1"),
  ("mutantSkipsTailTest", "step 4 Give.got: expected 1, got 19"),
  ("mutantResetsBudgetTest", "step 2 Batch.ran: expected 2, got 4"),
  ("mutantDropsChasedTest", "step 2 Batch.ran: expected 3, got 4"),
  ("mutantMissesFinalizationTest", "step 2 Finish.cleanups: expected 0, got 1"),
  ("mutantMissesFinalizationAfterPanicTest", "step 4 Give.cleanups: expected 0, got 1"),
  ("mutantFailsOnSizeHintTest", r#"step 1 Start.end: expected {"tag":"Failed"}, got {"tag":"Flowing"}"#),
  ("mutantKeepsQueuedResumeTest", "step 1 Start.buffered: expected 1, got 0"),
  ("mutantRequeuesTheChasedPullTest", "step 2 Batch.ran: expected 5, got 4"),
  ("mutantChasesThePushAgainTest", "step 2 Batch.ran: expected 2, got 3"),
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Subject {
  Mapped,
  Folded,
  Paired,
  Concat,
  Stateful,
  Iterated,
  Own,
  Relay,
  Chased,
  Eager,
  Island,
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Strategy {
  Stop,
  CustomStop,
  Resume,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Fault {
  Nowhere,
  InStart,
  InCallback,
  AfterCompletion,
  InFinish,
  InStop,
  InHint,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum End {
  #[default]
  Flowing,
  Completed,
  Failed,
}

#[derive(Clone, Copy, Debug, PartialEq, PartialOrd)]
enum Moment {
  Starting,
  PortEvent,
  Stopping,
}

/// Which logs a graph wrote. The spec has each of them at most once, in this order.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Logs {
  starting: bool,
  port_event: bool,
  stopping: bool,
}

impl Logs {
  fn of(moments: &[Moment]) -> Self {
    assert!(moments.windows(2).all(|pair| pair[0] < pair[1]), "a log is repeated or out of order: {moments:?}");
    let has = |moment| moments.contains(&moment);
    Self { starting: has(Moment::Starting), port_event: has(Moment::PortEvent), stopping: has(Moment::Stopping) }
  }
}

/// The elements as the digits of a number, oldest first, as the spec writes them.
fn digits(elements: &[i32]) -> i32 {
  elements.iter().fold(0, |digits, element| {
    assert!((1..=9).contains(element), "{element} is no digit of the spec");
    digits * 10 + element
  })
}

/// What the spec compares.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  logs: Logs,
  got: i32,
  end: End,
  stopped: bool,
  cleanups: usize,
  decisions: usize,
  asked: bool,
  ran: usize,
  source_asks: usize,
  buffered: usize,
}

/// What the code of the user counts and records.
#[derive(Default)]
struct Notes {
  got: Mutex<Vec<i32>>,
  end: Mutex<End>,
  cleanups: AtomicUsize,
  decisions: AtomicUsize,
  source_asks: AtomicUsize,
}

fn callback(element: i32, fault: Fault) -> i32 {
  assert!(element != BAD || fault != Fault::InCallback, "boom");
  element
}

type Build = Box<dyn Fn(Vec<usize>, Vec<usize>, &CreateContext<'_>) -> Result<StageLogic, StreamError> + Send + Sync>;

/// A stage whose logic is what `build` returns.
struct Built<S> {
  ports: (usize, usize),
  shape: fn(usize) -> S,
  build: Build,
}

impl<S: 'static> GraphStage for Built<S> {
  type Mat = NotUsed;
  type Shape = S;

  fn inlet_count(&self) -> usize {
    self.ports.0
  }

  fn outlet_count(&self) -> usize {
    self.ports.1
  }

  fn shape(&self, stage: usize) -> S {
    (self.shape)(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    ins: Vec<usize>,
    outs: Vec<usize>,
    cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    (self.build)(ins, outs, cx).map(|logic| (logic, NotUsed))
  }
}

fn source_of<T: 'static>(build: Build) -> Built<Outlet<T>> {
  Built { ports: (0, 1), shape: |stage| Outlet::new(stage, 0), build }
}

fn flow_of<In: 'static, Out: 'static>(build: Build) -> Built<(Inlet<In>, Outlet<Out>)> {
  Built { ports: (1, 1), shape: |stage| (Inlet::new(stage, 0), Outlet::new(stage, 0)), build }
}

/// The logic of a production operator, whose hooks panic as `fault` says.
fn operator<S: FlowStage>(stage: S, fault: Fault) -> Build {
  Box::new(move |ins, outs, cx| {
    let (mut logic, _) = stage.create_logic_and_materialized_value(ins[0], outs[0], cx)?;
    if fault == Fault::InStart {
      logic.set_pre_start(|_| panic!("boom"));
    }
    if fault == Fault::InStop {
      logic.set_post_stop_fallible(|| panic!("boom"));
    }
    Ok(logic)
  })
}

/// The source: the test pushes, except in `Relay` and `Chased`, where the first pull gets an element at once.
struct Feed {
  notes: Arc<Notes>,
  answers: bool,
}

impl OutHandler for Feed {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let asks = self.notes.source_asks.fetch_add(1, SeqCst);
    if self.answers && asks == 0 {
      cx.push(OUT, 1).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

/// The sink, which asks for the first element by itself.
struct Probe<T> {
  notes: Arc<Notes>,
  shown: fn(T) -> i32,
  panics: bool,
}

impl<T: Send + 'static> InHandler for Probe<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    assert!(!self.panics, "boom");
    let element = (self.shown)(cx.grab::<T>(IN)?);
    self.notes.got.lock().expect("got").push(element);
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    *self.notes.end.lock().expect("end") = End::Completed;
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    *self.notes.end.lock().expect("end") = End::Failed;
    cx.complete_stage();
    Ok(())
  }
}

/// The stage `Own`.
struct Own {
  notes: Arc<Notes>,
  fault: Fault,
}

impl InOutHandler for Own {
  fn pre_start(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    assert!(self.fault != Fault::InStart, "boom");
    Ok(())
  }

  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = callback(cx.grab(IN)?, self.fault);
    if element == BAD && self.fault == Fault::AfterCompletion {
      cx.complete_stage();
      panic!("boom");
    }
    cx.push(OUT, element).map_err(StreamError::from_protocol)
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    assert!(self.fault != Fault::InFinish, "boom");
    cx.complete_stage();
    Ok(())
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn post_stop(&mut self) -> Result<(), StreamError> {
    self.notes.cleanups.fetch_add(1, SeqCst);
    assert!(self.fault != Fault::InStop, "boom");
    Ok(())
  }
}

/// The stage `Relay`: it pushes and asks for the next element in one callback, and goes on without its sink.
struct Relay;

impl InOutHandler for Relay {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<i32>(IN)?;
    cx.push(OUT, element).map_err(StreamError::from_protocol)?;
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.pull(IN).map_err(StreamError::from_protocol)
  }

  fn on_downstream_finish(&mut self, _: &mut StageContext<'_>, _: Option<StreamError>) -> Result<(), StreamError> {
    Ok(())
  }
}

/// The stage `Eager`: it answers the first pull and asks for its own element at once. It outlives its source.
#[derive(Default)]
struct Eager {
  answered: bool,
}

impl InOutHandler for Eager {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<i32>(IN).map(drop)
  }

  fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, _: StreamError) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if mem::replace(&mut self.answered, true) {
      return Ok(());
    }
    cx.push(OUT, 1_i32).map_err(StreamError::from_protocol)?;
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

/// The logic of a stage with the handler that `handler` returns.
fn handled<H: InOutHandler + 'static>(handler: impl Fn() -> H + Send + Sync + 'static) -> Build {
  Box::new(move |ins, outs, _| {
    let mut logic = StageLogic::new(ins, outs);
    logic.set_in_out_handler(Box::new(handler()));
    Ok(logic)
  })
}

fn source_logic(source: impl SourceStage) -> Build {
  Box::new(move |_, outs, cx| source.create_logic_and_materialized_value(outs[0], cx).map(|(logic, _)| logic))
}

/// The seed of the fold, whose copy panics in `Fault::InStart`.
struct Sum(i32, bool);

impl Clone for Sum {
  fn clone(&self) -> Self {
    assert!(!self.1, "boom");
    Self(self.0, self.1)
  }
}

/// An iterator over 1 and [`BAD`], without an upper bound.
struct Numbers(i32, Fault);

impl Iterator for Numbers {
  type Item = i32;

  fn next(&mut self) -> Option<i32> {
    self.0 += 1;
    (self.0 <= BAD).then(|| callback(self.0, self.1))
  }

  fn size_hint(&self) -> (usize, Option<usize>) {
    assert!(self.1 != Fault::InHint, "boom");
    (0, None)
  }
}

struct Graph {
  interpreter: GraphInterpreter,
  tested: usize,
  push: fn(&mut StageContext<'_>, i32) -> Result<(), StreamError>,
}

/// Where the tested stage gets its elements from, and how the sink reads what it emits.
struct Ends<In, Out> {
  push: fn(&mut StageContext<'_>, i32) -> Result<(), StreamError>,
  outlet: Outlet<In>,
  inlet: Inlet<Out>,
}

fn push_number(cx: &mut StageContext<'_>, element: i32) -> Result<(), StreamError> {
  cx.push(OUT, element).map_err(StreamError::from_protocol)
}

fn push_pair(cx: &mut StageContext<'_>, element: i32) -> Result<(), StreamError> {
  cx.push(OUT, (element, 0_i32)).map_err(StreamError::from_protocol)
}

fn sink<T: Send + 'static>(notes: &Arc<Notes>, shown: fn(T) -> i32, panics: bool) -> Built<Inlet<T>> {
  let notes = notes.clone();
  Built {
    ports: (1, 0),
    shape: |stage| Inlet::new(stage, 0),
    build: Box::new(move |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      logic.set_in_handler(0, Box::new(Probe { notes: notes.clone(), shown, panics }));
      logic.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
      Ok(logic)
    }),
  }
}

impl<In: Send + 'static, Out: Send + 'static> Ends<In, Out> {
  /// Adds the source and the sink first, so that they have the numbers [`SOURCE`] and [`SINK`].
  fn add(
    dsl: &mut GraphDsl,
    notes: &Arc<Notes>,
    answers: bool,
    panics: bool,
    push: fn(&mut StageContext<'_>, i32) -> Result<(), StreamError>,
    shown: fn(Out) -> i32,
  ) -> Self {
    let fed = notes.clone();
    let outlet = dsl.add(source_of::<In>(Box::new(move |ins, outs, _| {
      let mut logic = StageLogic::new(ins, outs);
      logic.set_out_handler(0, Box::new(Feed { notes: fed.clone(), answers }));
      Ok(logic)
    })));
    let inlet = dsl.add(sink(notes, shown, panics));
    Self { push, outlet, inlet }
  }

  fn around(self, mut dsl: GraphDsl, build: Build, attributes: Attributes) -> Graph {
    let (inlet, outlet) = dsl.add_with_attributes(flow_of::<In, Out>(build), attributes);
    self.wire(dsl, inlet, outlet, FLOW)
  }

  fn wire(self, mut dsl: GraphDsl, inlet: Inlet<In>, outlet: Outlet<Out>, tested: usize) -> Graph {
    dsl.connect(self.outlet, inlet).expect("wire");
    dsl.connect(outlet, self.inlet).expect("wire");
    Graph { interpreter: materialized(dsl), tested, push: self.push }
  }
}

fn materialized(dsl: GraphDsl) -> GraphInterpreter {
  dsl.build_closed().expect("graph").materialize(&MaterializationEnv::empty()).expect("stages").0
}

fn decider_of(strategy: Strategy, notes: &Arc<Notes>) -> SupervisionDecider {
  match strategy {
    | Strategy::Stop => SupervisionDecider::stopping(),
    | Strategy::Resume => SupervisionDecider::resuming(),
    | Strategy::CustomStop => {
      let notes = notes.clone();
      SupervisionDecider::new(move |_| {
        notes.decisions.fetch_add(1, SeqCst);
        SupervisionDirective::Stop
      })
    },
  }
}

fn graph_of(subject: Subject, strategy: Strategy, fault: Fault, notes: &Arc<Notes>) -> Graph {
  let attributes = Attributes::supervision_strategy(decider_of(strategy, notes));
  let mut dsl = GraphDsl::new();
  let number = |element: i32| element;
  let of_pair = |(element, _): (i32, i32)| element;
  match subject {
    | Subject::Mapped => {
      let ends = Ends::<i32, i32>::add(&mut dsl, notes, false, false, push_number, number);
      let stage = MapStage::new(move |element: i32| callback(element, fault));
      ends.around(dsl, operator(stage, fault), attributes)
    },
    | Subject::Folded => {
      let ends = Ends::<i32, Sum>::add(&mut dsl, notes, false, false, push_number, |sum| sum.0);
      let zero = Sum(0, fault == Fault::InStart);
      let stage = AccumulateStage::fold(zero, move |sum: &mut Sum, element: i32| sum.0 += callback(element, fault));
      ends.around(dsl, operator(stage, Fault::Nowhere), attributes)
    },
    | Subject::Stateful => {
      let ends = Ends::<i32, i32>::add(&mut dsl, notes, false, false, push_number, number);
      let closed = notes.clone();
      let stage = AccumulateStage::stateful_map(
        || (),
        move |(), element: i32| callback(element, fault),
        move |()| {
          closed.cleanups.fetch_add(1, SeqCst);
          Some(TAIL)
        },
      );
      ends.around(dsl, operator(stage, fault), attributes)
    },
    | Subject::Paired | Subject::Concat => {
      let ends = Ends::<(i32, i32), (i32, i32)>::add(&mut dsl, notes, false, false, push_pair, of_pair);
      let pairs = FlowWithContext::<(i32, i32), i32, i32>::identity();
      let pairs = if subject == Subject::Paired {
        pairs.filter(move |element| callback(*element, fault) > 0)
      } else {
        // `BAD` expands to itself and then to the failure of the iterator, if there is one.
        pairs.map_concat(move |element| {
          let failure = (element == BAD && fault == Fault::InCallback).then_some(BAD);
          [Some(element), failure].into_iter().flatten().enumerate().map(move |(index, element)| {
            if index == 0 {
              element
            } else {
              callback(element, fault)
            }
          })
        })
      };
      let (shape, _) = pairs.as_flow().add_attributes(attributes).graph().add_to(&mut dsl).expect("the flow");
      // `identity` is a stage of its own, in front of the tested one.
      ends.wire(dsl, shape.inlet(), shape.outlet(), FLOW + 1)
    },
    | Subject::Own => {
      let ends = Ends::<i32, i32>::add(&mut dsl, notes, false, false, push_number, number);
      let notes = notes.clone();
      ends.around(dsl, handled(move || Own { notes: notes.clone(), fault }), attributes)
    },
    | Subject::Relay => {
      let ends = Ends::<i32, i32>::add(&mut dsl, notes, true, true, push_number, number);
      ends.around(dsl, handled(|| Relay), attributes)
    },
    | Subject::Chased => {
      let ends = Ends::<i32, i32>::add(&mut dsl, notes, true, false, push_number, number);
      // The first element is the bad one.
      let stage = MapStage::new(move |element: i32| callback(element + 1, fault));
      let map = dsl.add_with_attributes(flow_of::<i32, i32>(operator(stage, fault)), attributes);
      let relay = dsl.add(flow_of::<i32, i32>(handled(|| Relay)));
      dsl.connect(relay.1, map.0).expect("wire");
      ends.wire(dsl, relay.0, map.1, FLOW)
    },
    | Subject::Eager => {
      // The first element is the bad one.
      let source = RecoverSource::from_iterator(move || Numbers(BAD - 1, fault));
      let outlet = dsl.add_with_attributes(source_of::<i32>(source_logic(source)), attributes);
      let inlet = dsl.add(sink(notes, number, false));
      let eager = dsl.add(flow_of::<i32, i32>(handled(Eager::default)));
      dsl.connect(outlet, eager.0).expect("wire");
      // With a stage in between, the pull of `Eager` is itself a chased one.
      let relay = dsl.add(flow_of::<i32, i32>(handled(|| Relay)));
      dsl.connect(eager.1, relay.0).expect("wire");
      dsl.connect(relay.1, inlet).expect("wire");
      Graph { interpreter: materialized(dsl), tested: SOURCE, push: push_number }
    },
    | Subject::Iterated => {
      let source = RecoverSource::from_iterator(move || Numbers(0, fault));
      let outlet = dsl.add_with_attributes(source_of::<i32>(source_logic(source)), attributes);
      let inlet = dsl.add(sink(notes, number, false));
      dsl.connect(outlet, inlet).expect("wire");
      Graph { interpreter: materialized(dsl), tested: SOURCE, push: push_number }
    },
    | Subject::Island => panic!("an island is no single graph"),
  }
}

struct Bench {
  system: ActorSystem,
  records: LogRecords,
  notes: Arc<Notes>,
  graph: Graph,
  is_batched: bool,
  iterates: bool,
  given: i32,
  ran: usize,
}

impl Bench {
  fn new(subject: Subject, strategy: Strategy, fault: Fault) -> Self {
    let mut system = ActorSystem::new("HoistedCatchMbt", Arc::new(ChannelBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    let records = LogRecords::attach(&mut system);
    let notes = Arc::new(Notes::default());
    let mut graph = graph_of(subject, strategy, fault, &notes);
    graph.interpreter = graph.interpreter.with_supervisor(supervisor);
    let is_batched = matches!(subject, Subject::Relay | Subject::Chased | Subject::Eager);
    let iterates = subject == Subject::Iterated;
    Self { system, records, notes, graph, is_batched, iterates, given: 0, ran: 0 }
  }

  fn step(&mut self, action: &str) {
    let Graph { interpreter, push, .. } = &mut self.graph;
    match action {
      | "Start" => interpreter.init(),
      | "Give" => {
        self.given += 1;
        let given = self.given;
        interpreter.with_stage_context(SOURCE, |cx| push(cx, given)).expect("a running source").expect("a demand");
      },
      | "Ask" => {
        interpreter.with_stage_context(SINK, |cx| cx.pull(IN)).expect("a running sink").expect("no demand");
      },
      | "Finish" => {
        interpreter.with_stage_context(SOURCE, |cx| cx.complete_stage()).expect("a running source");
      },
      | "Batch" => {},
      | other => panic!("unknown action {other}"),
    }
    // `Relay`, `Chased` and `Eager` run their batch in a step of its own, whose events the spec counts.
    if !self.is_batched {
      interpreter.execute(EVENT_LIMIT);
    } else if action == "Batch" {
      self.ran = interpreter.execute(EVENT_LIMIT);
    }
    // Delivers the logs to the records.
    self.system.run_until_idle();
  }

  fn observe(&mut self) -> Observation {
    let moments: Vec<_> = self.records.all().iter().map(|log| moment_of(&log.message)).collect();
    let interpreter = &mut self.graph.interpreter;
    let has_demand = !self.is_batched && !self.iterates;
    let asked = has_demand && interpreter.with_stage_context(SOURCE, |cx| cx.is_available_out(OUT)).unwrap_or_default();
    Observation {
      logs: Logs::of(&moments),
      got: digits(&self.notes.got.lock().expect("got")),
      end: *self.notes.end.lock().expect("end"),
      stopped: interpreter.stage(self.graph.tested).is_finalized(),
      cleanups: self.notes.cleanups.load(SeqCst),
      decisions: self.notes.decisions.load(SeqCst),
      asked,
      ran: self.ran,
      source_asks: if self.is_batched { self.notes.source_asks.load(SeqCst) } else { 0 },
      buffered: 0,
    }
  }
}

fn moment_of(message: &str) -> Moment {
  match message {
    | text if text.starts_with("Error during preStart in [") => Moment::Starting,
    | text if text.starts_with("Error in stage [") => Moment::PortEvent,
    | text if text.starts_with("Error during postStop in [") => Moment::Stopping,
    | other => panic!("the spec has no such log: {other}"),
  }
}

/// The turns that an interpreter actor took, and what its short-circuit buffer held after the last one.
type Turns = Arc<Mutex<(usize, usize)>>;

struct Counted(ActorGraphInterpreter, Turns);

impl Counted {
  fn record(&self) {
    let mut turns = self.1.lock().expect("turns");
    *turns = (turns.0 + 1, self.0.short_circuit_len());
  }
}

impl Actor for Counted {
  fn pre_start(&mut self, cx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    let started = self.0.pre_start(cx);
    self.record();
    started
  }

  fn receive(&mut self, cx: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    let received = self.0.receive(cx, message);
    self.record();
    received
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    Actor::post_stop(&mut self.0)
  }
}

/// Pushes for ever, and sends its own shell one async input with the first element.
struct Endless {
  input: Option<AsyncCallback<()>>,
  over: Arc<AtomicBool>,
}

impl OutHandler for Endless {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.over.load(Relaxed) {
      cx.complete_stage();
      return Ok(());
    }
    if let Some(input) = self.input.take() {
      input.invoke(());
    }
    push_number(cx, 1)
  }
}

struct Drain;

impl InHandler for Drain {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    cx.grab::<i32>(IN)?;
    cx.pull(IN).map_err(StreamError::from_protocol)
  }
}

struct Island {
  system: ActorSystem,
  executor: StepExecutor,
  turns: Turns,
  over: Arc<AtomicBool>,
}

impl Island {
  fn new() -> Self {
    let executor = StepExecutor::default();
    let system = StepExecutor::system("HoistedCatchIsland", &[(STEPPED, &executor)]);
    Self { system, executor, turns: Turns::default(), over: Arc::default() }
  }

  fn start(&mut self) {
    let (mut source, mut sink) = (StageLogic::new(Vec::new(), vec![0]), StageLogic::new(vec![0], Vec::new()));
    let input = Some(source.async_callback(|_, ()| Ok(())));
    source.set_out_handler(0, Box::new(Endless { input, over: self.over.clone() }));
    sink.set_in_handler(0, Box::new(Drain));
    sink.set_pre_start(|cx| cx.pull(IN).map_err(StreamError::from_protocol));
    let graph = GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    let shell = GraphInterpreterShell::with_interpreter(0, "endless", graph).with_input_buffer_max(INPUT_BUFFER);
    let counted = Counted(ActorGraphInterpreter::new(STEPPED, SYNC_LIMIT, shell), self.turns.clone());
    let slot = Mutex::new(Some(counted));
    let props = Props::new(move || slot.lock().expect("slot").take().expect("spawned once")).with_dispatcher(STEPPED);
    drop(self.system.actor_of(props));
    self.turn();
  }

  /// Takes one turn of the interpreter actor.
  fn turn(&mut self) {
    let taken = self.turns.lock().expect("turns").0;
    while self.turns.lock().expect("turns").0 == taken {
      StepExecutor::await_runs(&mut self.system, &[&self.executor]);
      self.executor.step();
    }
  }

  fn observe(&self) -> Observation {
    Observation { buffered: self.turns.lock().expect("turns").1, ..Observation::default() }
  }
}

impl Drop for Island {
  fn drop(&mut self) {
    self.over.store(true, Relaxed);
    self.executor.settle(&mut self.system);
    StepExecutor::end(&mut self.system, &[&self.executor]);
  }
}

enum Host {
  Graph(Box<Bench>),
  Island(Box<Island>),
}

/// Starts without a graph: the first action says which one the run has.
#[derive(Default)]
struct Hoisted {
  host: Option<Host>,
  seen: Observation,
}

impl ReplayDriver for Hoisted {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    let action = step.action_taken();
    if action == "Init" {
      let subject = pick(step, "subject");
      self.host = Some(if subject == Subject::Island {
        Host::Island(Box::new(Island::new()))
      } else {
        Host::Graph(Box::new(Bench::new(subject, pick(step, "strategy"), pick(step, "fault"))))
      });
      return Ok(());
    }
    self.seen = match (self.host.as_mut().expect("Init comes first"), action) {
      | (Host::Island(island), "Start") => {
        island.start();
        island.observe()
      },
      | (Host::Island(island), "Turn") => {
        island.turn();
        island.observe()
      },
      | (Host::Graph(bench), action) => {
        bench.step(action);
        bench.observe()
      },
      | (Host::Island(_), other) => panic!("unknown action {other}"),
    };
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.seen.clone())
  }
}

impl Driver for Hoisted {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Hoisted> for Observation {
  fn from_driver(driver: &Hoisted) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn graph_interpreter_hoisted_catch_replays_all_runs() {
  replay_mbt(SPEC, RUNS, Hoisted::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn graph_interpreter_hoisted_catch_rejects_mutants() {
  assert_rejects_run_mutants(SPEC, MUTANTS, Hoisted::default);
}
