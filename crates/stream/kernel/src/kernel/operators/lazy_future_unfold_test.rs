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

//! `LazySource` and `EagerFutureSink` in a `GraphInterpreter`, and the probes and hand-completed
//! futures the replays of this module share.

use alloc::collections::VecDeque;
use std::{
  boxed::Box,
  sync::{Arc, Mutex},
  task::{Context, Poll, Waker},
  vec,
  vec::Vec,
};

use core::{
  future::{pending, ready, Future},
  pin::Pin,
  time::Duration,
};

use super::{
  AggregateWithBoundaryStage, EagerFutureSink, EagerInnerSink, LazyInnerSource, LazySource, UnfoldResourceSourceAsync,
};
use crate::kernel::{
  attributes::Attributes,
  error::{NeverMaterializedError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  operators::{basic_sources_sinks::SinkValue, FlowStage, SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CancellationStrategy, CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  substream::{source::SubSource, SubstreamEvent},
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

fn lazy_graph(stage: &LazySource<i32, u8>) -> (GraphInterpreter, SinkValue<u8>, Arc<Mutex<Signals>>) {
  let (env, none) = (MaterializationEnv::empty(), Attributes::none());
  let (logic, value) = stage.create_logic_and_materialized_value(0, &CreateContext::new(&none, &env)).unwrap();
  let sink = Arc::new(Mutex::new(Signals::default()));
  (started(vec![logic, probe_sink(0, &sink)]), value, sink)
}

#[test]
fn lazy_source_creates_once_on_the_first_pull_and_emits_the_inner_elements() {
  let calls = Arc::new(Mutex::new(0));
  let counted = calls.clone();
  let (mut graph, value, sink) = lazy_graph(&LazySource::new(move || {
    *counted.lock().unwrap() += 1;
    let mut items = vec![1, 2].into_iter();
    let inner: LazyInnerSource<i32> = Box::new(move |_| Poll::Ready(Ok(items.next())));
    Ok((inner, 7))
  }));
  assert_eq!((*calls.lock().unwrap(), value.is_completed()), (0, false));
  for _ in 0..3 {
    assert!(pull(&mut graph, 1));
  }
  let signals = sink.lock().unwrap();
  assert_eq!((signals.elements, signals.completed, *calls.lock().unwrap()), (2, true, 1));
  assert_eq!(value.value().map(Result::ok), Some(Some(7)));
}

#[test]
fn lazy_source_fails_with_its_factory_and_cancels_into_never_materialized() {
  let failure = StreamError::from_message("factory failed");
  let raised = failure.clone();
  let (mut failing, value, sink) = lazy_graph(&LazySource::new(move || Err(raised.clone())));
  assert!(pull(&mut failing, 1));
  assert!(value.value().expect("failed").unwrap_err().same_instance(&failure));
  assert!(sink.lock().unwrap().failed);

  let (mut cancelled, value, _) = lazy_graph(&LazySource::new(|| panic!("never created")));
  cancel(&mut cancelled, 1);
  assert!(value.value().expect("failed").unwrap_err().downcast_ref::<NeverMaterializedError>().is_some());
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
