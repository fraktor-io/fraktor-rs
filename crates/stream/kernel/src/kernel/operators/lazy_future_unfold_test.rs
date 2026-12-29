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

//! `LazySource` on a stream actor and `EagerFutureSink` in a `GraphInterpreter`, and the probes and hand-completed
//! futures the replays of this module share.

use alloc::collections::VecDeque;
use std::{
  boxed::Box,
  string::ToString,
  sync::{Arc, Mutex, MutexGuard},
  task::{Context, Poll, Waker},
  vec,
  vec::Vec,
};

use core::{
  future::{pending, ready, Future},
  pin::Pin,
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;

use super::{AggregateWithBoundaryStage, EagerFutureSink, EagerInnerSink, LazySource, UnfoldResourceSourceAsync};
use crate::kernel::{
  attributes::Attributes,
  boundary::{Subscriber, Subscription},
  dsl::{Sink, Source},
  error::{AbruptStageTerminationError, NeverMaterializedError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  materializer::StreamMaterializer,
  operators::{basic_sources_sinks::SinkValue, FlowStage, SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  substream::{source::SubSource, SubstreamEvent},
  tests::QueueBoundary,
};

/// A future the test completes by hand.
pub(super) struct Gate<T>(Arc<Mutex<(Option<T>, Option<Waker>)>>);

impl<T> Clone for Gate<T> {
  fn clone(&self) -> Self {
    Self(self.0.clone())
  }
}

impl<T> Gate<T> {
  pub(super) fn new(ready: Option<T>) -> Self {
    Self(Arc::new(Mutex::new((ready, None))))
  }

  pub(super) fn resolve(&self, value: T) {
    let waker = {
      let mut slot = self.0.lock().unwrap();
      slot.0 = Some(value);
      slot.1.take()
    };
    waker.expect("the stage polls before the test resolves").wake();
  }
}

impl<T> Future for Gate<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
    let mut slot = self.0.lock().unwrap();
    match slot.0.take() {
      | Some(value) => Poll::Ready(value),
      | None => {
        slot.1 = Some(cx.waker().clone());
        Poll::Pending
      },
    }
  }
}

/// What a probe stage saw of its neighbour.
#[derive(Default)]
pub(super) struct Signals {
  pub(super) pulled: bool,
  pub(super) elements: usize,
  pub(super) completed: bool,
  pub(super) failed: bool,
  pub(super) cancelled: bool,
}

struct ProbeIn(Arc<Mutex<Signals>>);

impl InHandler for ProbeIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    drop(cx.grab_any(InletId::new(0)));
    self.0.lock().unwrap().elements += 1;
    Ok(())
  }

  fn on_upstream_finish(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().completed = true;
    cx.complete_stage();
    Ok(())
  }

  fn on_upstream_failure(&mut self, cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.0.lock().unwrap().failed = true;
    cx.complete_stage();
    Ok(())
  }
}

struct ProbeOut(Arc<Mutex<Signals>>);

impl OutHandler for ProbeOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().unwrap().pulled = true;
    Ok(())
  }

  fn on_downstream_finish(&mut self, cx: &mut StageContext<'_>, cause: Option<StreamError>) -> Result<(), StreamError> {
    self.0.lock().unwrap().cancelled = true;
    cx.cancel_stage(cause);
    Ok(())
  }
}

pub(super) fn probe_sink(connection: usize, signals: &Arc<Mutex<Signals>>) -> StageLogic {
  let mut sink = StageLogic::new(vec![connection], vec![]);
  sink.set_in_handler(0, Box::new(ProbeIn(signals.clone())));
  sink
}

pub(super) fn probe_source(signals: &Arc<Mutex<Signals>>) -> StageLogic {
  let mut source = StageLogic::new(vec![], vec![0]);
  source.set_out_handler(0, Box::new(ProbeOut(signals.clone())));
  source
}

/// Starts `stages` connected in a line, each to the next.
pub(super) fn started(stages: Vec<StageLogic>) -> GraphInterpreter {
  let connections = (1..stages.len()).map(|to| Connection::new(Some((to - 1, 0)), Some((to, 0)))).collect();
  let mut graph = GraphInterpreter::new(stages, connections);
  graph.init();
  graph.execute(64);
  graph
}

pub(super) fn settle(graph: &mut GraphInterpreter) {
  graph.execute(64);
  while graph.run_async_inputs(8, 64) > 0 {}
}

pub(super) fn pull(graph: &mut GraphInterpreter, sink: usize) -> bool {
  let accepted = graph.with_stage_context(sink, |cx| cx.pull(InletId::new(0)).is_ok()).unwrap_or(false);
  settle(graph);
  accepted
}

pub(super) fn cancel(graph: &mut GraphInterpreter, sink: usize) {
  graph.with_stage_context(sink, |cx| cx.cancel(InletId::new(0), None));
  settle(graph);
}

pub(super) fn push(graph: &mut GraphInterpreter, element: i32) {
  graph.with_stage_context(0, |cx| cx.push(OutletId::new(0), element)).unwrap().unwrap();
  settle(graph);
}

/// The receiver behind a [`LazySource`]. Its subscription stands for the ports of a probe.
#[derive(Default)]
struct LazyReceiver {
  signals: Mutex<Signals>,
  subscription: Mutex<Option<Arc<dyn Subscription>>>,
}

impl Subscriber<i32> for LazyReceiver {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    *self.subscription.lock().unwrap() = Some(subscription);
    Ok(())
  }

  fn on_next(&self, _element: i32) -> Result<(), StreamError> {
    self.signals.lock().unwrap().elements += 1;
    Ok(())
  }

  fn on_error(&self, _error: StreamError) -> Result<(), StreamError> {
    self.signals.lock().unwrap().failed = true;
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    self.signals.lock().unwrap().completed = true;
    Ok(())
  }
}

/// A [`LazySource`] on the actor of its stream, which runs the created source as well.
pub(super) struct LazyStream {
  system: ActorSystem,
  receiver: Arc<LazyReceiver>,
  pub(super) value: SinkValue<u8>,
}

impl LazyStream {
  pub(super) fn run(factory: impl Fn() -> Result<Source<i32, u8>, StreamError> + Send + Sync + 'static) -> Self {
    let mut system = ActorSystem::new("LazySource", Arc::new(QueueBoundary::new()));
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    system.run_until_idle();
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    let receiver = Arc::new(LazyReceiver::default());
    let source = Source::from_stage("lazySource", LazySource::new(factory));
    let value = source.to(Sink::from_subscriber(receiver.clone())).run(&materializer).expect("a running stream");
    let mut stream = Self { system, receiver, value };
    stream.settle();
    stream
  }

  pub(super) fn settle(&mut self) {
    self.system.run_until_idle();
  }

  pub(super) fn signals(&self) -> MutexGuard<'_, Signals> {
    self.receiver.signals.lock().unwrap()
  }

  /// The number of elements, and whether the stream completed.
  fn seen(&self) -> (usize, bool) {
    let signals = self.signals();
    (signals.elements, signals.completed)
  }

  /// Asks for one element unless the stream is over.
  pub(super) fn pull(&mut self) {
    {
      let mut signals = self.signals();
      if signals.completed || signals.failed || signals.cancelled {
        return;
      }
      signals.pulled = true;
    }
    self.subscription().request(1).unwrap();
    self.settle();
  }

  pub(super) fn cancel(&mut self) {
    self.signals().cancelled = true;
    self.subscription().cancel().unwrap();
    self.settle();
  }

  fn subscription(&self) -> Arc<dyn Subscription> {
    self.receiver.subscription.lock().unwrap().clone().expect("a subscription")
  }
}

#[test]
fn lazy_source_creates_once_on_the_first_pull_and_completes_with_the_last_inner_element() {
  let calls = Arc::new(Mutex::new(0));
  let counted = calls.clone();
  let mut stream = LazyStream::run(move || {
    *counted.lock().unwrap() += 1;
    Ok(Source::from_vec(vec![1, 2]).map_materialized_value(|_| 7))
  });
  assert_eq!((*calls.lock().unwrap(), stream.value.is_completed()), (0, false));
  stream.pull();
  assert_eq!(stream.seen(), (1, false));
  stream.pull();
  assert_eq!((stream.seen(), *calls.lock().unwrap()), ((2, true), 1));
  assert_eq!(stream.value.value().map(Result::ok), Some(Some(7)));
}

#[test]
fn lazy_source_fails_with_its_factory_and_cancels_into_never_materialized() {
  let failure = StreamError::from_message("factory failed");
  let raised = failure.clone();
  let mut failing = LazyStream::run(move || Err(raised.clone()));
  failing.pull();
  assert!(failing.value.value().expect("failed").unwrap_err().same_instance(&failure));
  assert!(failing.signals().failed);

  let mut cancelled = LazyStream::run(|| panic!("never created"));
  cancelled.cancel();
  assert!(cancelled.value.value().expect("failed").unwrap_err().downcast_ref::<NeverMaterializedError>().is_some());
}

/// A factory that panics fails the stream and the materialized value with the panic
/// (`LazySource.scala:55-61`).
#[test]
fn lazy_source_fails_with_the_panic_of_its_factory() {
  let mut stream = LazyStream::run(|| panic!("no source"));
  stream.pull();
  assert!(stream.value.value().expect("failed").unwrap_err().to_string().contains("no source"));
  assert!(stream.signals().failed);
}

/// `postStop` (`LazySource.scala:92-94`).
#[test]
fn lazy_source_that_stops_before_a_pull_fails_its_value_abruptly() {
  let mut stream = LazyStream::run(|| panic!("never created"));
  drop(stream.system.terminate());
  stream.settle();
  let error = stream.value.value().expect("failed").unwrap_err();
  assert!(error.downcast_ref::<AbruptStageTerminationError>().is_some(), "{error}");
}

type HandleSink = EagerInnerSink<i32, SubSource<i32>>;

struct SubConsumer {
  graph: GraphInterpreter,
  events: Arc<Mutex<VecDeque<SubstreamEvent<i32>>>>,
}

impl SubConsumer {
  fn start(source: &SubSource<i32>) -> Self {
    struct SubSinkIn(Arc<Mutex<VecDeque<SubstreamEvent<i32>>>>);
    impl InHandler for SubSinkIn {
      fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
        let item = cx.grab::<i32>(InletId::new(0))?;
        self.0.lock().unwrap().push_back(SubstreamEvent::Element(item));
        Ok(())
      }

      fn on_upstream_finish(&mut self, _: &mut StageContext<'_>) -> Result<(), StreamError> {
        self.0.lock().unwrap().push_back(SubstreamEvent::Complete);
        Ok(())
      }

      fn on_upstream_failure(&mut self, _: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
        self.0.lock().unwrap().push_back(SubstreamEvent::Fail(error));
        Ok(())
      }
    }
    let env = MaterializationEnv::empty();
    let attrs = Attributes::none();
    let (src_logic, _) = source.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).unwrap();
    let events = Arc::new(Mutex::new(VecDeque::new()));
    let mut sink = StageLogic::new(vec![0], Vec::new());
    sink.set_in_handler(0, Box::new(SubSinkIn(events.clone())));
    let mut graph = GraphInterpreter::new(vec![src_logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    graph.init();
    graph.execute(100);
    Self { graph, events }
  }

  fn settle(&mut self) {
    while !self.graph.async_inputs().is_empty() {
      self.graph.run_async_inputs(16, 100);
    }
    self.graph.execute(100);
  }

  fn pull(&mut self) {
    self.settle();
    if !self.graph.is_completed() {
      let _ = self.graph.with_stage_context(1, |cx| {
        let _ = cx.pull(InletId::new(0));
      });
      self.graph.execute(100);
    }
  }

  fn cancel(&mut self, cause: Option<StreamError>) {
    self.settle();
    if !self.graph.is_completed() {
      let _ = self.graph.with_stage_context(1, |cx| cx.cancel(InletId::new(0), cause));
      self.graph.execute(100);
    }
  }

  fn poll_event(&mut self) -> Option<SubstreamEvent<i32>> {
    self.settle();
    self.events.lock().unwrap().pop_front()
  }
}

struct Eager {
  graph: GraphInterpreter,
  gate: Gate<Result<HandleSink, StreamError>>,
  value: SinkValue<SubSource<i32>>,
  upstream: Arc<Mutex<Signals>>,
}

impl Eager {
  fn new() -> Self {
    Self::with(&Attributes::none())
  }

  fn with(attributes: &Attributes) -> Self {
    let env = MaterializationEnv::empty();
    let gate = Gate::new(None);
    let future = gate.clone();
    let stage = EagerFutureSink::new(move || Box::pin(future.clone()));
    let (logic, value) = stage.create_logic_and_materialized_value(0, &CreateContext::new(attributes, &env)).unwrap();
    let upstream = Arc::new(Mutex::new(Signals::default()));
    Self { graph: started(vec![probe_source(&upstream), logic]), gate, value, upstream }
  }

  fn resolve(&mut self) -> SubConsumer {
    let sink: HandleSink = Box::new(|source| source);
    self.gate.resolve(Ok(sink));
    settle(&mut self.graph);
    match self.value.take_value() {
      | Some(Ok(source)) => SubConsumer::start(&source),
      | _ => panic!("the inner sink is materialized"),
    }
  }

  fn upstream(&mut self, failure: Option<StreamError>) {
    self.graph.with_stage_context(0, |cx| match failure {
      | Some(error) => cx.fail_stage(error),
      | None => cx.complete_stage(),
    });
    settle(&mut self.graph);
  }
}

#[test]
fn eager_future_sink_hands_the_held_element_and_the_upstream_end_to_the_inner_sink() {
  let mut eager = Eager::new();
  assert!(eager.upstream.lock().unwrap().pulled);
  push(&mut eager.graph, 5);
  let mut consumer = eager.resolve();
  consumer.pull();
  settle(&mut eager.graph);
  assert!(matches!(consumer.poll_event(), Some(SubstreamEvent::Element(5))));
  eager.upstream(None);
  assert!(matches!(consumer.poll_event(), Some(SubstreamEvent::Complete)));
  assert!(eager.graph.is_completed());
}

#[test]
fn eager_future_sink_fails_the_inner_sink_with_an_upstream_failure_held_before_it() {
  let failure = StreamError::from_message("upstream failed");
  let mut eager = Eager::new();
  eager.upstream(Some(failure.clone()));
  let mut consumer = eager.resolve();
  assert!(matches!(consumer.poll_event(), Some(SubstreamEvent::Fail(error)) if error.same_instance(&failure)));
}

#[test]
fn eager_future_sink_cancels_upstream_with_the_inner_sink() {
  let mut eager = Eager::new();
  eager.resolve().cancel(None);
  settle(&mut eager.graph);
  assert!(eager.upstream.lock().unwrap().cancelled);
}

#[test]
fn eager_future_sink_fails_its_materialized_value_with_the_future() {
  let failure = StreamError::from_message("future failed");
  let mut eager = Eager::new();
  eager.gate.resolve(Err(failure.clone()));
  settle(&mut eager.graph);
  assert!(matches!(eager.value.take_value(), Some(Err(error)) if error.same_instance(&failure)));
}

fn assert_failed(consumer: &mut SubConsumer, graph: &GraphInterpreter) {
  assert!(matches!(consumer.poll_event(), Some(SubstreamEvent::Fail(_))));
  assert!(graph.is_completed());
}

#[test]
fn eager_future_sink_fails_the_inner_sink_when_its_pull_finds_the_inlet_still_pulled() {
  // Pekko pulls the inlet again here and fails the stage (`Sinks.scala:737-738`).
  let mut eager = Eager::new();
  let mut consumer = eager.resolve();
  consumer.pull();
  settle(&mut eager.graph);
  assert_failed(&mut consumer, &eager.graph);
}

#[test]
fn eager_future_sink_fails_the_inner_sink_with_an_element_pushed_before_its_demand() {
  // Pekko's `SubSourceOutlet.push` rejects an element pushed before the inner sink pulls.
  let mut eager = Eager::new();
  let mut consumer = eager.resolve();
  push(&mut eager.graph, 5);
  assert_failed(&mut consumer, &eager.graph);
}

#[test]
fn eager_future_sink_completes_the_inner_sink_when_it_stops() {
  let mut eager = Eager::new();
  let mut consumer = eager.resolve();
  eager.graph.try_abort(StreamError::from_message("materializer shutdown"));
  assert!(matches!(consumer.poll_event(), Some(SubstreamEvent::Complete)));
}

#[test]
fn eager_future_sink_defers_the_inner_cancel_under_the_inherited_cancellation_strategy() {
  let delayed = CancellationStrategy::after_delay(Duration::from_secs(1), CancellationStrategy::CompleteStage);
  let mut eager = Eager::with(&Attributes::cancellation_strategy(delayed));
  eager.resolve().cancel(None);
  settle(&mut eager.graph);
  assert!(!eager.upstream.lock().unwrap().cancelled);
  assert_eq!(eager.graph.pending_cancellation_timers().len(), 1);
}

#[test]
fn unfold_resource_source_async_and_aggregate_with_boundary_take_the_inherited_cancellation_strategy() {
  let (env, failing) =
    (MaterializationEnv::empty(), Attributes::cancellation_strategy(CancellationStrategy::FailStage));
  let cx = CreateContext::new(&failing, &env);
  let source = UnfoldResourceSourceAsync::new(
    || Box::pin(pending()),
    |_: &u8| Box::pin(pending::<Result<Option<i32>, StreamError>>()),
    |_| Box::pin(ready(Ok(()))),
  );
  let (logic, _) = source.create_logic_and_materialized_value(0, &cx).unwrap();
  assert_eq!(logic.cancellation_strategy(), CancellationStrategy::FailStage);
  let aggregate = AggregateWithBoundaryStage::new(|| Ok(0), |sum: i32, element: i32| Ok((sum + element, false)), Ok);
  let (logic, _) = aggregate.create_logic_and_materialized_value(0, 1, &cx).unwrap();
  assert_eq!(logic.cancellation_strategy(), CancellationStrategy::FailStage);
}

#[test]
fn aggregate_with_boundary_defers_the_upstream_cancel_under_an_inherited_delay() {
  let delayed = CancellationStrategy::after_delay(Duration::from_secs(1), CancellationStrategy::CompleteStage);
  let (env, attributes) = (MaterializationEnv::empty(), Attributes::cancellation_strategy(delayed));
  let aggregate = AggregateWithBoundaryStage::new(|| Ok(0), |sum: i32, element: i32| Ok((sum + element, false)), Ok);
  let (logic, _) = aggregate.create_logic_and_materialized_value(0, 1, &CreateContext::new(&attributes, &env)).unwrap();
  let (upstream, downstream) = (Arc::new(Mutex::new(Signals::default())), Arc::new(Mutex::new(Signals::default())));
  let mut graph = started(vec![probe_source(&upstream), logic, probe_sink(1, &downstream)]);
  cancel(&mut graph, 2);
  assert!(!upstream.lock().unwrap().cancelled);
  assert_eq!(graph.pending_cancellation_timers().len(), 1);
}
