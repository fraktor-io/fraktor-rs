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

//! Replays `specs/impl/graph_interpreter_active_stage_impl.qnt` on a real `GraphInterpreter` with a source and a sink.
//!
//! The sink has a real stage actor, whose drains are async inputs. `Signals` puts the input boundary of an island in the
//! place of the source, so that the signals of a publisher reach it as the boundary inputs that another island sends.
//!
//! The handler of the sink and the elements have real destructors. That of the handler panics for `Bursts`, and that of
//! an element for `Breaks`. The driver catches what leaves the call, which is nothing.

use std::{
  panic::{catch_unwind, panic_any, resume_unwind, AssertUnwindSafe},
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst},
    Arc, Mutex,
  },
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, actor_system::ActorSystem};
use fraktor_stream_kernel::kernel::{
  boundary::{NoopSubscription, Publisher, Subscriber},
  dsl,
  error::StreamError,
  graph_ops::{GraphDsl, GraphStage},
  interpreter::{Connection, GraphInterpreter},
  shape::{Inlet, InletId, OutletId},
  stage::{
    callback::AsyncCallback, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic,
  },
  stage_actor::{StageActorReceive, StreamSupervisor},
};
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{
  assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
};

const SPEC: &str = "specs/impl/graph_interpreter_active_stage_impl.qnt";
const CACHE: &str = "graph_interpreter_active_stage_impl";
const IN: InletId = InletId::new(0);
const OUT: OutletId = OutletId::new(0);

const RUNS: &[(&str, usize)] = &[
  ("aSuspendedInterpreterNamesTheLastStageTest", 6),
  ("anEventLimitStopsBetweenTheStagesTest", 4),
  ("aChasedPushNamesTheSinkTest", 3),
  ("aReleasedStageLosesItsNameTest", 5),
  ("theReleaseOfAnotherStageLeavesTheNameTest", 6),
  ("aCancellationReleasesTheSourceTest", 5),
  ("aCallbackNamesItsStageTest", 7),
  ("aFailedStageLosesItsNameTest", 5),
  ("aPanickingStageLosesItsNameTest", 3),
  ("aPanickingElementLeavesNoNameTest", 5),
  ("aBoundarySignalLeavesTheNameTest", 8),
  ("aBoundarySignalReleasesTheNamedStageTest", 4),
  ("aDrainNamesItsStageTest", 4),
  ("aDeferredDrainNamesItsStageTest", 7),
  ("anEventAfterADeferredDrainNamesItsOwnStageTest", 6),
  ("aFailedStageDropsItsDeferredMessageTest", 6),
  ("aCallbackThatBurstsLeavesNoNameTest", 4),
  ("anEventThatBurstsLeavesNoNameTest", 5),
  ("aFinishThatBurstsLeavesNoNameTest", 4),
  ("aFinishThatBurstsReleasesTheBoundaryTest", 4),
  ("aCancellationThatBurstsLeavesNoNameTest", 3),
];

/// Each broken step, and where the replay notices it.
const MUTANTS: &[(&str, &str)] = &[
  ("mutantForgetsAfterTheEventTest", "step 2 Execute.active: expected {\"tag\":\"NoStage\"}, got {\"tag\":\"Source\"}"),
  (
    "mutantForgetsAfterTheCallbackTest",
    "step 1 CallBack.active: expected {\"tag\":\"NoStage\"}, got {\"tag\":\"Sink\"}",
  ),
  ("mutantReleaseKeepsTheNameTest", "step 3 End.active: expected {\"tag\":\"Source\"}, got {\"tag\":\"NoStage\"}"),
  ("mutantReleaseTakesAnotherNameTest", "step 3 End.active: expected {\"tag\":\"NoStage\"}, got {\"tag\":\"Sink\"}"),
  ("mutantFinishKeepsTheNameTest", "step 3 Finish.active: expected {\"tag\":\"Source\"}, got {\"tag\":\"NoStage\"}"),
  ("mutantElementPanicReachesTheCallerTest", "step 3 Execute.hasUnwound: expected true, got false"),
  ("mutantFinishStopsAtThePanicTest", "step 3 Finish.hasUnwound: expected true, got false"),
  (
    "mutantSignalNamesTheBoundaryTest",
    "step 4 SignalNext.active: expected {\"tag\":\"Source\"}, got {\"tag\":\"Sink\"}",
  ),
  ("mutantSignalTakesTheNameTest", "step 4 SignalNext.active: expected {\"tag\":\"NoStage\"}, got {\"tag\":\"Sink\"}"),
  ("mutantDrainKeepsTheNameTest", "step 3 Drain.active: expected {\"tag\":\"Source\"}, got {\"tag\":\"Sink\"}"),
  ("mutantDeferredDrainKeepsTheNameTest", "step 4 Drain.active: expected {\"tag\":\"Source\"}, got {\"tag\":\"Sink\"}"),
  (
    "mutantCallbackResetsAfterTheDropTest",
    "step 2 CallBack.active: expected {\"tag\":\"Sink\"}, got {\"tag\":\"NoStage\"}",
  ),
  (
    "mutantEventResetsAfterTheDropTest",
    "step 4 Execute.active: expected {\"tag\":\"Sink\"}, got {\"tag\":\"NoStage\"}",
  ),
  (
    "mutantFinishResetsAfterTheDropTest",
    "step 3 Finish.active: expected {\"tag\":\"Sink\"}, got {\"tag\":\"NoStage\"}",
  ),
  (
    "mutantCancellationResetsAfterTheDropTest",
    "step 2 Leave.active: expected {\"tag\":\"Sink\"}, got {\"tag\":\"NoStage\"}",
  ),
];

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Upstream {
  Waits,
  Replies,
  Signals,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(tag = "tag")]
enum Downstream {
  Takes,
  Fails,
  Panics,
  Breaks,
  Bursts,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Active {
  NoStage,
  Source,
  Sink,
}

/// The event in the queue. The replay sees only whether there is one.
#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(tag = "tag")]
enum Event {
  Idle,
  Pull,
  Push,
  Ended,
  Cancelled,
}

impl From<Event> for bool {
  fn from(event: Event) -> Self {
    !matches!(event, Event::Idle)
  }
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  active: Active,
  #[serde(rename(deserialize = "event"), deserialize_with = "is_suspended")]
  is_suspended: bool,
  source_released: bool,
  sink_released: bool,
  is_finished: bool,
  has_burst: bool,
  has_unwound: bool,
  ran: usize,
  received: usize,
}

fn is_suspended<'de, D: serde::Deserializer<'de>>(event: D) -> Result<bool, D::Error> {
  Event::deserialize(event).map(bool::from)
}

/// What the destructor of an element or of a handler panics with.
struct DropPanic;

/// Lets one destructor panic once it is armed.
#[derive(Default)]
struct Fuse {
  is_armed: AtomicBool,
  has_burst: AtomicBool,
}

impl Fuse {
  fn arm(&self, is_armed: bool) {
    self.is_armed.store(is_armed, SeqCst);
  }

  fn burn(&self) {
    if self.is_armed.swap(false, SeqCst) {
      self.has_burst.store(true, SeqCst);
      panic_any(DropPanic);
    }
  }
}

/// An element whose `Drop` panics once the sink has asked for it.
struct Element(Arc<Fuse>);

impl Drop for Element {
  fn drop(&mut self) {
    self.0.burn();
  }
}

/// Runs a call of the interpreter. `None` is a `DropPanic` that left the call. Every other panic goes on.
fn catch_drop<R>(call: impl FnOnce() -> R) -> Option<R> {
  match catch_unwind(AssertUnwindSafe(call)) {
    | Ok(answer) => Some(answer),
    | Err(payload) if payload.is::<DropPanic>() => None,
    | Err(payload) => resume_unwind(payload),
  }
}

struct Source {
  upstream: Upstream,
  breaks: Arc<Fuse>,
}

impl OutHandler for Source {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    if self.upstream == Upstream::Replies {
      cx.push(OUT, Element(self.breaks.clone())).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }
}

#[derive(Clone)]
struct Sink {
  downstream: Downstream,
  breaks: Arc<Fuse>,
  bursts: Arc<Fuse>,
}

/// The handler of the sink. Its `Drop` panics while `bursts` is armed.
struct SinkHandler(Sink);

impl Drop for SinkHandler {
  fn drop(&mut self) {
    self.0.bursts.burn();
  }
}

impl Sink {
  fn logic(&self, inlets: Vec<usize>) -> (StageLogic, AsyncCallback<bool>) {
    let mut logic = StageLogic::new(inlets, vec![]);
    logic.set_in_handler(0, Box::new(SinkHandler(self.clone())));
    let callback = callback_of(&mut logic);
    (logic, callback)
  }
}

impl InHandler for SinkHandler {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    match self.0.downstream {
      | Downstream::Takes | Downstream::Bursts => cx.grab::<Element>(IN).map(drop),
      | Downstream::Fails => {
        cx.grab::<Element>(IN)?;
        Err(StreamError::from_message("the sink failed"))
      },
      | Downstream::Panics => panic!("the sink panicked"),
      | Downstream::Breaks => {
        self.0.breaks.arm(true);
        Err(StreamError::from_message("the sink failed"))
      },
    }
  }
}

fn callback_of(logic: &mut StageLogic) -> AsyncCallback<bool> {
  logic.async_callback(
    |_, is_failing| {
      if is_failing {
        Err(StreamError::from_message("the callback failed"))
      } else {
        Ok(())
      }
    },
  )
}

impl GraphStage for Sink {
  type Mat = AsyncCallback<bool>;
  type Shape = Inlet<Element>;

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
    _: Vec<usize>,
    _: &CreateContext<'_>,
  ) -> Result<(StageLogic, Self::Mat), StreamError> {
    Ok(self.logic(inlets))
  }
}

/// The publisher in front of the input boundary. The replay sends its signals.
#[derive(Default)]
struct Feed(Mutex<Option<Arc<dyn Subscriber<Element>>>>);

impl Feed {
  fn boundary(&self) -> Arc<dyn Subscriber<Element>> {
    self.0.lock().expect("feed").clone().expect("the boundary has subscribed")
  }
}

impl Publisher<Element> for Feed {
  fn subscribe(&self, subscriber: Arc<dyn Subscriber<Element>>) -> Result<(), StreamError> {
    *self.0.lock().expect("feed") = Some(subscriber.clone());
    subscriber.on_subscribe(Arc::new(NoopSubscription))
  }
}

/// The numbers of the two stages in the interpreter.
#[derive(Clone, Copy)]
struct Stages {
  source: usize,
  sink: usize,
}

/// `source ~> sink`, with a callback into each and a stage actor of the sink.
struct Line {
  graph: GraphInterpreter,
  stages: Stages,
  breaks: Arc<Fuse>,
  bursts: Arc<Fuse>,
  /// A boundary has no callback that a test can reach.
  source: Option<AsyncCallback<bool>>,
  sink: AsyncCallback<bool>,
  feed: Arc<Feed>,
  actor: ActorRef,
  received: Arc<AtomicUsize>,
  ran: usize,
  has_unwound: bool,
  _system: ActorSystem,
}

impl Line {
  fn new(upstream: Upstream, downstream: Downstream) -> Self {
    let system = ActorSystem::new("ActiveStage", Arc::new(ChannelBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("stream supervisor");
    let (breaks, bursts, feed) = (Arc::<Fuse>::default(), Arc::<Fuse>::default(), Arc::new(Feed::default()));
    bursts.arm(downstream == Downstream::Bursts);
    let sink = Sink { downstream, breaks: breaks.clone(), bursts: bursts.clone() };
    let (graph, stages, source, sink) = if upstream == Upstream::Signals {
      let (graph, sink) = Self::behind_a_boundary(sink, feed.clone());
      (graph, Stages { source: 1, sink: 0 }, None, sink)
    } else {
      let mut source = StageLogic::new(vec![], vec![0]);
      source.set_out_handler(0, Box::new(Source { upstream, breaks: breaks.clone() }));
      let callback = callback_of(&mut source);
      let (logic, sink) = sink.logic(vec![0]);
      let graph = GraphInterpreter::new(vec![source, logic], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
      (graph, Stages { source: 0, sink: 1 }, Some(callback), sink)
    };
    let mut graph = graph.with_supervisor(supervisor);
    graph.init();
    if upstream == Upstream::Signals {
      assert_eq!(graph.run_async_inputs(1, 0), 1, "the boundary asks the publisher for elements");
    }
    let received = Arc::new(AtomicUsize::new(0));
    let count = received.clone();
    let receive = StageActorReceive::new(move |_, _, _| {
      count.fetch_add(1, SeqCst);
      Ok(())
    });
    let actor = graph.with_stage_context(stages.sink, |cx| cx.get_stage_actor(receive));
    let actor = actor.expect("the sink runs").expect("stage actor");
    Self {
      graph,
      stages,
      breaks,
      bursts,
      source,
      sink,
      feed,
      actor,
      received,
      ran: 0,
      has_unwound: false,
      _system: system,
    }
  }

  /// The island of `sink` behind the input boundary that subscribes to `feed`. The boundary is its last stage.
  fn behind_a_boundary(sink: Sink, feed: Arc<Feed>) -> (GraphInterpreter, AsyncCallback<bool>) {
    let mut dsl = GraphDsl::new();
    let (outlet, value) = dsl::Source::from_publisher(feed).graph().add_to(&mut dsl).expect("the publisher");
    dsl.discard(value).expect("discard the value of the publisher");
    let (inlet, callback) = dsl.add_mat(sink);
    dsl.connect(outlet, inlet).expect("wire");
    let closed = dsl.build(callback).expect("a closed graph");
    closed.materialize(&MaterializationEnv::empty()).expect("one island")
  }

  fn at(&mut self, stage: usize, act: impl FnOnce(&mut StageContext<'_>)) {
    let graph = &mut self.graph;
    match catch_drop(|| graph.with_stage_context(stage, act)) {
      | Some(ran) => ran.expect("the stage still runs"),
      | None => self.has_unwound = true,
    }
  }

  fn execute(&mut self, limit: usize) {
    let graph = &mut self.graph;
    let ran = catch_drop(|| graph.execute(limit));
    self.has_unwound = ran.is_none();
    self.ran = ran.unwrap_or(0);
  }

  fn finish(&mut self) {
    let graph = &mut self.graph;
    self.has_unwound |= catch_drop(|| graph.finish()).is_none();
  }

  fn call_back(&mut self, stage: Active, is_failing: bool) {
    let source = self.source.as_ref();
    let callback = if stage == Active::Source { source.expect("the source is no boundary") } else { &self.sink };
    callback.invoke(is_failing);
    self.run_input();
  }

  /// Sends one signal of the publisher, which the interpreter gets as `AsyncInput::Boundary`.
  fn signal(&mut self, send: impl FnOnce(&dyn Subscriber<Element>) -> Result<(), StreamError>) {
    send(&*self.feed.boundary()).expect("the boundary takes the signal");
    self.run_input();
  }

  /// Runs one `AsyncInput::StageActorDrain`: the one that a drain which put its message off has left, or that of a new
  /// message.
  fn drain(&mut self) {
    if self.graph.async_inputs().is_empty() {
      self.actor.tell((), self.actor.no_sender());
    }
    self.run_input();
  }

  fn run_input(&mut self) {
    assert_eq!(self.graph.async_inputs().len(), 1, "one input waits");
    let graph = &mut self.graph;
    match catch_drop(|| graph.run_async_inputs(1, 0)) {
      | Some(ran) => assert_eq!(ran, 1, "the input ran"),
      | None => self.has_unwound = true,
    }
  }
}

/// A replay can end while the sink still runs. Its handler is then dropped outside a call of the interpreter.
impl Drop for Line {
  fn drop(&mut self) {
    self.bursts.arm(false);
  }
}

#[derive(Default)]
struct ActiveStage(Option<Line>);

impl ReplayDriver for ActiveStage {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      self.0 = Some(Line::new(pick(step, "upstream"), pick(step, "downstream")));
      return Ok(());
    }
    let line = self.0.as_mut().expect("`Init` comes first");
    match step.action_taken() {
      | "Ask" => line.at(line.stages.sink, |cx| cx.pull(IN).expect("an open port without a demand")),
      | "Give" => {
        let element = Element(line.breaks.clone());
        line.at(line.stages.source, |cx| cx.push(OUT, element).expect("the source sees a demand"));
      },
      | "End" => line.at(line.stages.source, |cx| cx.complete(OUT)),
      | "Leave" => line.at(line.stages.sink, |cx| cx.cancel(IN, None)),
      | "SignalNext" => {
        let element = Element(line.breaks.clone());
        line.signal(|boundary| boundary.on_next(element));
      },
      | "SignalEnd" => line.signal(|boundary| boundary.on_complete()),
      | "Execute" => line.execute(pick(step, "limit")),
      | "CallBack" => line.call_back(pick(step, "stage"), pick(step, "isFailing")),
      | "Drain" => line.drain(),
      | "Finish" => line.finish(),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let line = self.0.as_ref().expect("`Init` comes first");
    let graph = &line.graph;
    Ok(Observation {
      active: match graph.active_stage() {
        | None => Active::NoStage,
        | Some(stage) if stage == line.stages.source => Active::Source,
        | Some(_) => Active::Sink,
      },
      is_suspended: graph.is_suspended(),
      source_released: graph.stage(line.stages.source).is_finalized(),
      sink_released: graph.stage(line.stages.sink).is_finalized(),
      is_finished: graph.is_finished(),
      has_burst: [&line.breaks, &line.bursts].iter().any(|fuse| fuse.has_burst.load(SeqCst)),
      has_unwound: line.has_unwound,
      ran: line.ran,
      received: line.received.load(SeqCst),
    })
  }
}

impl Driver for ActiveStage {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<ActiveStage> for Observation {
  fn from_driver(driver: &ActiveStage) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn graph_interpreter_active_stage_follows_the_runs() {
  replay_mbt(SPEC, RUNS, ActiveStage::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn graph_interpreter_active_stage_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, MUTANTS, ActiveStage::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn graph_interpreter_active_stage_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, ActiveStage::default);
}

#[test]
fn graph_interpreter_active_stage_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, ActiveStage::default);
}
