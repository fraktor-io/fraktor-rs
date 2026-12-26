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

//! Port of `stream-tests/.../scaladsl/RetryFlowSpec.scala` (#1893).
//!
//! The original runs with an input buffer of 1 on the wall clock. Here the linear cases use
//! `AsyncTimeProbe` (input buffer 1, hand-advanced clock); the `ConstructBench` cases wire
//! `RetryFlow` to four probes on one interpreter: `externalIn` and `internalIn`
//! (`TestPublisher`), `internalOut` and `externalOut` (`TestSubscriber`).

extern crate fraktor_actor;

use std::{
  collections::VecDeque,
  fmt::Debug,
  marker::PhantomData,
  sync::{Arc, LazyLock, Mutex, MutexGuard, OnceLock},
  time::Duration,
};

use fraktor_stream_kernel::{
  async_time::{FlowWithContext, ManualClock, RetryFlow, RetryFlowError, SharedClock, StageTimerRegistry},
  kernel::{
    dsl::Flow,
    error::StreamError,
    graph_ops::{GraphDsl, GraphFlow, GraphStage},
    interpreter::GraphInterpreter,
    operators::{BufferStage, OverflowStrategy},
    shape::{FlowShape, Inlet, InletId, Outlet, OutletId},
    stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
    traversal::NotUsed,
  },
};
use fraktor_stream_testkit::testkit::async_time::{AsyncTimeProbe, AsyncTimeSignal};

type Try = Result<i32, &'static str>;

const FAILED: &str = "prepared failure";
const FAILED_ELEM: Try = Err(FAILED);

fn ms(millis: u64) -> Duration {
  Duration::from_millis(millis)
}

fn lock<T>(shared: &Mutex<T>) -> MutexGuard<'_, T> {
  shared.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn protocol(error: impl Debug) -> StreamError {
  StreamError::from_message(format!("{error:?}"))
}

fn fail_even(i: i32) -> Try {
  if i % 2 == 0 {
    FAILED_ELEM
  } else {
    Ok(i)
  }
}

static FAIL_EVEN_VALUES_FLOW: LazyLock<FlowWithContext<(i32, i32), Try, i32>> =
  LazyLock::new(|| FlowWithContext::from_tuples(Flow::from_function(|(i, ctx): (i32, i32)| (fail_even(i), ctx))));

static FAIL_ALL_VALUES_FLOW: LazyLock<FlowWithContext<(i32, i32), Try, i32>> =
  LazyLock::new(|| FlowWithContext::from_tuples(Flow::from_function(|(_, ctx): (i32, i32)| (FAILED_ELEM, ctx))));

type Pair = (i32, i32);
type Outcome = (Try, i32);

fn increment_failed_values() -> impl Fn(&Pair, &Outcome) -> Option<Pair> + Send + Sync + 'static {
  |input, output| match output {
    | (Err(_), out_ctx) => Some((input.0 + 1, out_ctx + 1)),
    | _ => None,
  }
}

/// `runWith(Sink.seq)`.
fn run_to_seq<S: Send + 'static, T: Debug + PartialEq + Send + 'static>(probe: &mut AsyncTimeProbe<S, T>) -> Vec<T> {
  probe.request(u64::MAX / 2);
  let mut elements = Vec::new();
  loop {
    match probe.next_signal_within(Duration::from_secs(10)) {
      | Some(AsyncTimeSignal::Next(element)) => elements.push(element),
      | Some(AsyncTimeSignal::Complete) => return elements,
      | other => panic!("unexpected {other:?} after {elements:?}"),
    }
  }
}

// RetryFlow.withBackoff

#[test]
fn retry_flow_with_backoff_should_send_elements_through() {
  let retry = RetryFlow::with_backoff(
    ms(10),
    Duration::from_secs(5),
    0.0,
    3,
    Flow::from_function(fail_even),
    |input: &i32, output: &Try| if output.is_err() { Some(input + 1) } else { None },
  );
  let mut probe =
    AsyncTimeProbe::<i32, Try>::from_elements_via([13, 17, 19, 23, 27].into_iter().map(Ok).collect(), &retry);
  assert_eq!(run_to_seq(&mut probe), vec![Ok(13), Ok(17), Ok(19), Ok(23), Ok(27)]);
}

#[test]
fn retry_flow_with_backoff_should_allow_retrying_a_successful_element() {
  let retry = RetryFlow::with_backoff(
    ms(10),
    Duration::from_secs(5),
    0.0,
    3,
    Flow::from_function(|i: i32| i / 2),
    |_: &i32, result: &i32| if *result > 0 { Some(*result) } else { None },
  );
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_via(1, &retry);
  probe.request(4);
  probe.send_next(5).expect_next(0);
  probe.send_next(2).expect_next(0);
  probe.send_complete().expect_complete();
}

#[test]
fn retry_flow_with_backoff_should_retry_up_to_max_retries_times_and_then_return_failed_element() {
  let retry =
    RetryFlow::with_backoff(ms(10), ms(100), 0.0, 5, Flow::from_function(|_: i32| -1), |x: &i32, result: &i32| {
      if *result < 0 {
        Some(*x)
      } else {
        None
      }
    });
  let mut probe = AsyncTimeProbe::<i32, i32>::manual_via(1, &retry);
  probe.request(5);
  probe.send_next(1).expect_next(-1);
  probe.send_complete().expect_complete();
}

// RetryFlow.withBackoffAndContext

#[test]
fn retry_flow_with_backoff_and_context_should_send_elements_through() {
  let retry = RetryFlow::with_backoff_and_context(
    ms(10),
    Duration::from_secs(5),
    0.0,
    3,
    FAIL_EVEN_VALUES_FLOW.clone(),
    increment_failed_values(),
  );
  let mut probe = AsyncTimeProbe::<(i32, i32), (Try, i32)>::from_elements_via(
    [13, 17, 19, 23, 27].into_iter().map(|i| Ok((i, 0))).collect(),
    &retry.as_flow(),
  );
  assert_eq!(run_to_seq(&mut probe), vec![(Ok(13), 0), (Ok(17), 0), (Ok(19), 0), (Ok(23), 0), (Ok(27), 0)]);
}

#[test]
fn retry_flow_with_backoff_and_context_should_send_failures_through_after_retrying() {
  let max_retries = 2;
  let retry = RetryFlow::with_backoff_and_context(
    ms(1),
    ms(5),
    0.0,
    max_retries,
    FAIL_ALL_VALUES_FLOW.clone(),
    increment_failed_values(),
  );
  let mut probe =
    AsyncTimeProbe::<(i32, i32), (Try, i32)>::from_elements_via(vec![Ok((13, 0)), Ok((17, 0))], &retry.as_flow());
  assert_eq!(run_to_seq(&mut probe), vec![(FAILED_ELEM, max_retries), (FAILED_ELEM, max_retries)]);
}

#[test]
fn retry_flow_with_backoff_and_context_should_send_elements_through_with_retrying() {
  let retry =
    RetryFlow::with_backoff_and_context(ms(1), ms(5), 0.0, 3, FAIL_EVEN_VALUES_FLOW.clone(), increment_failed_values());
  let mut probe = AsyncTimeProbe::<(i32, i32), (Try, i32)>::from_elements_via(
    vec![Ok((12, 0)), Ok((13, 0)), Ok((14, 0))],
    &retry.as_flow(),
  );
  assert_eq!(run_to_seq(&mut probe), vec![(Ok(13), 1), (Ok(13), 0), (Ok(15), 1)]);
}

#[test]
fn retry_flow_with_backoff_and_context_should_allow_retrying_a_successful_element() {
  #[derive(Debug, Clone, PartialEq)]
  struct SomeContext;
  let flow = FlowWithContext::from_tuples(Flow::from_function(|(i, ctx): (i32, SomeContext)| (i / 2, ctx)));
  let retry = RetryFlow::with_backoff_and_context(
    ms(10),
    Duration::from_secs(5),
    0.0,
    3,
    flow,
    |_: &(i32, SomeContext), (result, ctx): &(i32, SomeContext)| {
      if *result > 0 {
        Some((*result, ctx.clone()))
      } else {
        None
      }
    },
  );
  let mut probe = AsyncTimeProbe::<(i32, SomeContext), (i32, SomeContext)>::manual_via(1, &retry.as_flow());
  probe.request(4);
  probe.send_next((5, SomeContext)).expect_next((0, SomeContext));
  probe.send_next((2, SomeContext)).expect_next((0, SomeContext));
  probe.send_complete().expect_complete();
}

#[test]
fn retry_flow_with_backoff_and_context_should_work_with_a_buffer_in_the_inner_flow() {
  let buffer = BufferStage::<Pair>::new(10, OverflowStrategy::Backpressure);
  let flow = FlowWithContext::from_tuples(
    Flow::from_graph(GraphFlow::from_flow_stage(buffer)).via(FAIL_EVEN_VALUES_FLOW.clone().as_flow()),
  );
  let retry = RetryFlow::with_backoff_and_context(ms(10), Duration::from_secs(5), 0.0, 3, flow, |_, _| None);
  let mut probe = AsyncTimeProbe::<Pair, Outcome>::manual_via(1, &retry.as_flow());
  probe.request(99);
  probe.send_next((1, 0));
  probe.send_next((3, 0));
  probe.expect_next((Ok(1), 0)).expect_next((Ok(3), 0));
}

// Backing off

#[test]
fn backing_off_should_have_min_backoff() {
  let min_backoff = ms(200);
  let retry = RetryFlow::with_backoff_and_context(
    min_backoff,
    Duration::from_secs(5),
    0.0,
    3,
    FAIL_EVEN_VALUES_FLOW.clone(),
    increment_failed_values(),
  );
  let mut probe = AsyncTimeProbe::<(i32, i32), (Try, i32)>::manual_via(1, &retry.as_flow());
  probe.request(99);
  probe.send_next((1, 0));
  match probe.next_signal_within(ms(80)) {
    | Some(AsyncTimeSignal::Next(pair)) => assert_eq!(pair, (Ok(1), 0)),
    | other => panic!("expected (Success(1), 0) within 80 ms, got {other:?}"),
  }
  probe.send_next((2, 0)).expect_no_message(min_backoff).expect_next((Ok(3), 1));
}

#[test]
fn backing_off_should_use_min_backoff_for_every_try() {
  let min_backoff = ms(50);
  let max_retries = 3;
  let retry = RetryFlow::with_backoff_and_context(
    min_backoff,
    Duration::from_secs(5),
    0.0,
    max_retries,
    FAIL_ALL_VALUES_FLOW.clone(),
    increment_failed_values(),
  );
  let mut probe = AsyncTimeProbe::<(i32, i32), (Try, i32)>::manual_via(1, &retry.as_flow());
  probe.request(1);
  probe.send_next((10, 0)).expect_no_message(min_backoff * 3).expect_next((FAILED_ELEM, max_retries));
}

#[test]
fn backing_off_should_exponentially_backoff_between_retries() {
  const NUM_RETRIES: i32 = 7;
  #[derive(Debug, Clone, PartialEq)]
  struct State(Vec<i64>);
  let clock = Arc::new(OnceLock::<SharedClock>::new());
  let now = clock.clone();
  let inner = Flow::from_function(move |(State(mut retried_at), ctx): (State, ())| {
    retried_at.insert(0, now.get().expect("the clock of the probe").now_nanos());
    (State(retried_at), ctx)
  });
  let retry = RetryFlow::with_backoff_and_context(
    ms(10),
    Duration::from_secs(5),
    0.0,
    NUM_RETRIES,
    FlowWithContext::from_tuples(inner),
    |_, (state, ()): &(State, ())| Some((state.clone(), ())),
  );
  let mut probe = AsyncTimeProbe::<(State, ()), (State, ())>::manual_via(1, &retry.as_flow());
  assert!(clock.set(probe.registry().clock().clone()).is_ok(), "the clock is set once");
  probe.request(1);
  probe.send_next((State(Vec::new()), ()));
  let (State(retried_at), ()) = match probe.next_signal_within(Duration::from_secs(10)) {
    | Some(AsyncTimeSignal::Next(pair)) => pair,
    | other => panic!("expected the retried state, got {other:?}"),
  };
  let times_between_retries: Vec<i64> = retried_at.windows(2).map(|pair| pair[0] - pair[1]).collect();
  let increasing: Vec<i64> = times_between_retries.iter().rev().copied().collect();
  assert!(increasing.len() >= 2 && increasing.windows(2).all(|pair| pair[0] < pair[1]), "{increasing:?}");
  probe.send_complete().expect_complete();
}

// Aborting (linear part)

#[test]
fn aborting_should_propagate_error_from_upstream() {
  let retry = RetryFlow::with_backoff_and_context(
    ms(10),
    Duration::from_secs(5),
    0.0,
    3,
    FAIL_EVEN_VALUES_FLOW.clone(),
    |(input, _): &(i32, i32), output: &(Try, i32)| match output {
      | (Err(_), ctx) => Some((input + 1, *ctx)),
      | _ => None,
    },
  );
  let mut probe = AsyncTimeProbe::<(i32, i32), (Try, i32)>::manual_via(1, &retry.as_flow());
  probe.request(99);
  probe.send_next((1, 1)).expect_next((Ok(1), 1));
  probe.send_next((2, 2)).expect_next((Ok(3), 2));
  probe.send_error(StreamError::from_message(FAILED));
  assert_eq!(probe.expect_error().to_string(), FAILED);
}

// The ConstructBench of the original: the coordinator between four probes.

struct PublisherState<T> {
  buffer: VecDeque<T>,
  pulled: bool,
  requests: u64,
  cancelled: bool,
  // `sendComplete` / `sendError` behind a buffered element: delivered after it.
  end: Option<Option<StreamError>>,
}

struct PublisherOut<T>(Arc<Mutex<PublisherState<T>>>);

impl<T: Send + 'static> OutHandler for PublisherOut<T> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let next = {
      let mut state = lock(&self.0);
      state.requests += 1;
      let next = state.buffer.pop_front();
      if next.is_none() {
        state.pulled = true;
      }
      next
    };
    if let Some(element) = next {
      cx.push(OutletId::new(0), element).map_err(protocol)?;
      let end = {
        let mut state = lock(&self.0);
        if state.buffer.is_empty() {
          state.end.take()
        } else {
          None
        }
      };
      match end {
        | Some(Some(error)) => cx.fail(OutletId::new(0), error),
        | Some(None) => cx.complete(OutletId::new(0)),
        | None => {},
      }
    }
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    lock(&self.0).cancelled = true;
    Ok(())
  }
}

struct SubscriberState<T> {
  signals: VecDeque<AsyncTimeSignal<T>>,
  demand: u64,
}

struct SubscriberIn<T>(Arc<Mutex<SubscriberState<T>>>);

impl<T: Send + 'static> InHandler for SubscriberIn<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: T = cx.grab(InletId::new(0))?;
    let more = {
      let mut state = lock(&self.0);
      state.signals.push_back(AsyncTimeSignal::Next(element));
      state.demand = state.demand.saturating_sub(1);
      state.demand > 0
    };
    if more {
      cx.pull(InletId::new(0)).map_err(protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    lock(&self.0).signals.push_back(AsyncTimeSignal::Complete);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    lock(&self.0).signals.push_back(AsyncTimeSignal::Error(error));
    Ok(())
  }
}

/// One probe as a stage.
struct ProbeStage<S> {
  inlets: usize,
  shape: fn(usize) -> S,
  attach: Box<dyn Fn(&mut StageLogic) + Send + Sync>,
}

impl<S: 'static> GraphStage for ProbeStage<S> {
  type Mat = NotUsed;
  type Shape = S;

  fn inlet_count(&self) -> usize {
    self.inlets
  }

  fn outlet_count(&self) -> usize {
    1 - self.inlets
  }

  fn shape(&self, stage: usize) -> S {
    (self.shape)(stage)
  }

  fn create_logic_and_materialized_value(
    &self,
    inlets: Vec<usize>,
    outlets: Vec<usize>,
    _cx: &CreateContext<'_>,
  ) -> Result<(StageLogic, NotUsed), StreamError> {
    let mut logic = StageLogic::new(inlets, outlets);
    (self.attach)(&mut logic);
    Ok((logic, NotUsed))
  }
}

fn publisher<T: Send + 'static>(state: &Arc<Mutex<PublisherState<T>>>) -> ProbeStage<Outlet<T>> {
  let state = state.clone();
  ProbeStage {
    inlets: 0,
    shape: |stage| Outlet::new(stage, 0),
    attach: Box::new(move |logic| logic.set_out_handler(0, Box::new(PublisherOut(state.clone())))),
  }
}

fn subscriber<T: Send + 'static>(state: &Arc<Mutex<SubscriberState<T>>>) -> ProbeStage<Inlet<T>> {
  let state = state.clone();
  ProbeStage {
    inlets: 1,
    shape: |stage| Inlet::new(stage, 0),
    attach: Box::new(move |logic| logic.set_in_handler(0, Box::new(SubscriberIn(state.clone())))),
  }
}

// The stages in the order in which the graph gets them; the coordinator is stage 1.
const EXTERNAL_IN: usize = 0;
const INTERNAL_OUT: usize = 2;
const INTERNAL_IN: usize = 3;
const EXTERNAL_OUT: usize = 4;

/// `externalIn ~> RetryFlow(throughDangerousFlow) ~> externalOut`, where the dangerous flow
/// is `Flow.fromSinkAndSource(internalOut probe, internalIn probe)`.
struct Bench<In, Out> {
  interpreter: GraphInterpreter,
  registry: StageTimerRegistry,
  clock: Arc<ManualClock>,
  external_in: Arc<Mutex<PublisherState<In>>>,
  internal_in: Arc<Mutex<PublisherState<Out>>>,
  internal_out: Arc<Mutex<SubscriberState<In>>>,
  external_out: Arc<Mutex<SubscriberState<Out>>>,
  _types: PhantomData<fn(In, Out)>,
}

impl<In: Clone + Debug + PartialEq + Send + 'static, Out: Debug + PartialEq + Send + 'static> Bench<In, Out> {
  fn new(retry_with: impl Fn(&In, &Out) -> Option<In> + Send + Sync + 'static) -> Self {
    let clock = Arc::new(ManualClock::new(Duration::from_secs(1)));
    let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let external_in = Arc::new(Mutex::new(PublisherState {
      buffer: VecDeque::new(),
      pulled: false,
      requests: 0,
      cancelled: false,
      end: None,
    }));
    let internal_in = Arc::new(Mutex::new(PublisherState {
      buffer: VecDeque::new(),
      pulled: false,
      requests: 0,
      cancelled: false,
      end: None,
    }));
    let internal_out = Arc::new(Mutex::new(SubscriberState { signals: VecDeque::new(), demand: 0 }));
    let external_out = Arc::new(Mutex::new(SubscriberState { signals: VecDeque::new(), demand: 0 }));
    let inner = GraphFlow::new(|builder| {
      let sink = builder.add(subscriber(&internal_out));
      let source = builder.add(publisher(&internal_in));
      Ok((FlowShape::new(sink, source), builder.not_used()))
    });
    let retry = RetryFlow::with_backoff(ms(10), Duration::from_secs(1), 0.0, 3, Flow::from_graph(inner), retry_with);
    let mut builder = GraphDsl::new();
    let source = builder.add(publisher(&external_in));
    let (shape, _) = retry.graph().add_to(&mut builder).expect("the flow is composed correctly");
    let sink = builder.add(subscriber(&external_out));
    builder.connect(source, shape.inlet()).expect("externalIn");
    builder.connect(shape.outlet(), sink).expect("externalOut");
    let env = MaterializationEnv::empty().with_timers(registry.clone());
    let (mut interpreter, _) = builder.build_closed().expect("closed").materialize(&env).expect("one island");
    interpreter.init();
    interpreter.execute(10_000);
    Self { interpreter, registry, clock, external_in, internal_in, internal_out, external_out, _types: PhantomData }
  }

  fn run(&mut self) {
    self.interpreter.execute(10_000);
  }

  fn advance(&mut self, by: Duration) {
    let mut remaining = u64::try_from(by.as_nanos()).expect("short");
    loop {
      let now = self.registry.clock().now_nanos();
      let step = match self.registry.next_deadline() {
        | Some(deadline) => deadline.wrapping_sub(now).max(0).unsigned_abs().min(remaining),
        | None => remaining,
      };
      self.clock.advance(Duration::from_nanos(step));
      remaining -= step;
      self.registry.fire_due(&mut self.interpreter, 10_000);
      if remaining == 0 {
        return;
      }
    }
  }

  fn send<T: Send + 'static>(&mut self, stage: usize, state: &Arc<Mutex<PublisherState<T>>>, element: T) {
    let push_now = {
      let mut publisher = lock(state);
      if publisher.pulled {
        publisher.pulled = false;
        Some(element)
      } else {
        assert!(publisher.buffer.is_empty(), "no demand and the input buffer of 1 is full");
        publisher.buffer.push_back(element);
        None
      }
    };
    if let Some(element) = push_now {
      self
        .interpreter
        .with_stage_context(stage, |cx| cx.push(OutletId::new(0), element))
        .expect("publisher")
        .expect("push");
      self.run();
    }
  }

  fn external_in_send(&mut self, element: In) {
    let state = self.external_in.clone();
    self.send(EXTERNAL_IN, &state, element);
  }

  fn internal_in_send(&mut self, element: Out) {
    let state = self.internal_in.clone();
    self.send(INTERNAL_IN, &state, element);
  }

  fn end(&mut self, stage: usize, error: Option<StreamError>) {
    let deferred = if stage == EXTERNAL_IN {
      Self::defer_end(&self.external_in, error)
    } else {
      Self::defer_end(&self.internal_in, error)
    };
    let Some(error) = deferred else {
      return;
    };
    self.interpreter.with_stage_context(stage, |cx| match error {
      | Some(error) => cx.fail(OutletId::new(0), error),
      | None => cx.complete(OutletId::new(0)),
    });
    self.run();
  }

  /// Keeps the end for after the buffered element, or hands it back to deliver now.
  fn defer_end<T>(state: &Arc<Mutex<PublisherState<T>>>, error: Option<StreamError>) -> Option<Option<StreamError>> {
    let mut publisher = lock(state);
    if publisher.buffer.is_empty() {
      Some(error)
    } else {
      publisher.end = Some(error);
      None
    }
  }

  fn request<T: Send + 'static>(&mut self, stage: usize, state: &Arc<Mutex<SubscriberState<T>>>, n: u64) {
    lock(state).demand += n;
    let outcome = self.interpreter.with_stage_context(stage, |cx| {
      if cx.has_been_pulled(InletId::new(0)) || cx.is_closed_in(InletId::new(0)) {
        Ok(())
      } else {
        cx.pull(InletId::new(0))
      }
    });
    if let Some(Err(error)) = outcome {
      panic!("pull failed: {error:?}");
    }
    self.run();
  }

  fn external_out_request(&mut self, n: u64) {
    let state = self.external_out.clone();
    self.request(EXTERNAL_OUT, &state, n);
  }

  fn internal_out_request(&mut self, n: u64) {
    let state = self.internal_out.clone();
    self.request(INTERNAL_OUT, &state, n);
  }

  fn next_of<T>(&mut self, state: &Arc<Mutex<SubscriberState<T>>>) -> Option<AsyncTimeSignal<T>> {
    for _ in 0..300 {
      if let Some(signal) = lock(state).signals.pop_front() {
        return Some(signal);
      }
      self.advance(ms(10));
    }
    None
  }

  fn internal_out_request_next(&mut self, expected: In) {
    self.internal_out_request(1);
    let state = self.internal_out.clone();
    match self.next_of(&state) {
      | Some(AsyncTimeSignal::Next(element)) => assert_eq!(element, expected),
      | other => panic!("internalOut: expected {expected:?}, got {other:?}"),
    }
  }

  fn external_out_expect_next(&mut self, expected: Out) {
    let state = self.external_out.clone();
    match self.next_of(&state) {
      | Some(AsyncTimeSignal::Next(element)) => assert_eq!(element, expected),
      | other => panic!("externalOut: expected {expected:?}, got {other:?}"),
    }
  }

  fn external_out_expect_error(&mut self) -> StreamError {
    let state = self.external_out.clone();
    match self.next_of(&state) {
      | Some(AsyncTimeSignal::Error(error)) => error,
      | other => panic!("externalOut: expected an error, got {other:?}"),
    }
  }

  fn external_out_expect_complete(&mut self) {
    let state = self.external_out.clone();
    match self.next_of(&state) {
      | Some(AsyncTimeSignal::Complete) => {},
      | other => panic!("externalOut: expected completion, got {other:?}"),
    }
  }

  fn external_out_expect_no_message(&mut self, within: Duration) {
    self.advance(within);
    let pending = lock(&self.external_out).signals.pop_front();
    assert!(pending.is_none(), "externalOut: expected no message, got {pending:?}");
  }

  fn cancel(&mut self, stage: usize) {
    self.interpreter.with_stage_context(stage, |cx| cx.cancel(InletId::new(0), None));
    self.run();
  }

  fn external_in_cancelled(&self) -> bool {
    lock(&self.external_in).cancelled
  }

  fn internal_in_cancelled(&self) -> bool {
    lock(&self.internal_in).cancelled
  }
}

type IntBench = Bench<(i32, i32), (i32, i32)>;

fn all_succeed() -> IntBench {
  Bench::new(|_, _| None)
}

fn spinning() -> IntBench {
  Bench::new(|input: &(i32, i32), _| Some(*input))
}

fn failed() -> StreamError {
  StreamError::from_message(FAILED)
}

#[test]
fn aborting_should_propagate_error_from_upstream_on_start() {
  let mut bench = all_succeed();
  bench.external_out_request(99);
  bench.end(EXTERNAL_IN, Some(failed()));
  assert_eq!(bench.external_out_expect_error().to_string(), FAILED);
}

#[test]
fn aborting_should_propagate_error_from_upstream_before_start() {
  let mut bench = all_succeed();
  bench.end(EXTERNAL_IN, Some(failed()));
  bench.external_out_request(1);
  assert_eq!(bench.external_out_expect_error().to_string(), FAILED);
}

#[test]
fn aborting_should_propagate_error_on_the_inner_flow_after_start() {
  let mut bench = all_succeed();
  bench.external_out_request(99);
  bench.external_in_send((1, 0));
  bench.internal_out_request_next((1, 0));
  bench.internal_in_send((1, 0));
  bench.external_out_expect_next((1, 0));
  bench.end(INTERNAL_IN, Some(failed()));
  assert_eq!(bench.external_out_expect_error().to_string(), FAILED);
  assert!(bench.external_in_cancelled());
}

#[test]
fn aborting_should_propagate_error_on_the_inner_flow_on_start() {
  let mut bench = all_succeed();
  bench.external_out_request(29);
  bench.end(INTERNAL_IN, Some(failed()));
  assert_eq!(bench.external_out_expect_error().to_string(), FAILED);
  assert!(bench.external_in_cancelled());
}

#[test]
fn aborting_should_propagate_non_error_cancel_on_the_inner_flow_on_start() {
  let mut bench = all_succeed();
  bench.external_out_request(29);
  bench.cancel(INTERNAL_OUT);
  bench.external_out_expect_complete();
  assert!(bench.external_in_cancelled());
}

#[test]
fn aborting_should_propagate_error_on_the_inner_flow_before_start() {
  let mut bench = all_succeed();
  bench.end(INTERNAL_IN, Some(failed()));
  bench.external_out_request(13);
  assert_eq!(bench.external_out_expect_error().to_string(), FAILED);
  assert!(bench.external_in_cancelled());
}

#[test]
fn aborting_should_propagate_error_before_the_retry_flow_while_on_retry_spin() {
  let mut bench = spinning();
  bench.external_out_request(92);
  bench.external_in_send((1, 0));
  bench.internal_out_request_next((1, 0));
  bench.internal_in_send((1, 0));
  bench.internal_out_request_next((1, 0));
  bench.external_out_expect_no_message(ms(100));
  bench.end(EXTERNAL_IN, Some(failed()));
  assert_eq!(bench.external_out_expect_error().to_string(), FAILED);
}

#[test]
fn aborting_should_propagate_error_on_the_inner_flow_while_on_retry_spin() {
  let mut bench = spinning();
  bench.external_out_request(35);
  bench.external_in_send((1, 0));
  bench.internal_out_request_next((1, 0));
  bench.internal_in_send((1, 0));
  bench.internal_out_request_next((1, 0));
  bench.external_out_expect_no_message(ms(100));
  bench.end(INTERNAL_IN, Some(failed()));
  assert_eq!(bench.external_out_expect_error().to_string(), FAILED);
  assert!(bench.external_in_cancelled());
}

#[test]
fn aborting_should_allow_for_downstream_cancel_while_element_is_in_flow() {
  let mut bench = spinning();
  bench.external_out_request(78);
  bench.external_in_send((1, 0));
  bench.internal_out_request_next((1, 0));
  bench.cancel(EXTERNAL_OUT);
  assert!(bench.internal_in_cancelled());
  assert!(bench.external_in_cancelled());
}

#[test]
fn aborting_should_allow_for_downstream_cancel_while_retry_is_backing_off() {
  let mut bench = spinning();
  bench.external_out_request(35);
  bench.external_in_send((1, 0));
  bench.internal_out_request_next((1, 0));
  bench.internal_in_send((1, 0));
  bench.cancel(EXTERNAL_OUT);
  assert!(bench.internal_in_cancelled());
  assert!(bench.external_in_cancelled());
}

#[test]
fn aborting_should_finish_only_after_processing_all_elements_in_stream() {
  let mut bench = all_succeed();
  bench.external_out_request(32);
  bench.external_in_send((1, 0));
  bench.end(EXTERNAL_IN, None);
  bench.internal_out_request_next((1, 0));
  bench.internal_in_send((1, 0));
  bench.external_out_expect_next((1, 0));
  bench.external_out_expect_complete();
}

// Coordinator

type StrBench = Bench<(String, i32), (Result<String, String>, i32)>;

#[test]
fn coordinator_should_send_elements_across() {
  let mut bench: StrBench = Bench::new(|_, _| None);
  let el_a = (String::from("A"), 123);
  bench.external_in_send(el_a.clone());
  bench.internal_out_request_next(el_a);
  let res_a = (Ok(String::from("result A")), 123);
  bench.internal_in_send(res_a.clone());
  bench.external_out_request(1);
  bench.external_out_expect_next(res_a);
}

#[test]
fn coordinator_should_retry_for_a_failure() {
  let mut bench: StrBench = Bench::new(|_, out: &(Result<String, String>, i32)| match out.0 {
    | Ok(_) => None,
    | Err(_) => Some((String::from("A'"), 2)),
  });
  bench.external_out_request(1);
  let element1 = (String::from("A"), 1);
  bench.external_in_send(element1.clone());
  bench.internal_out_request_next(element1);
  bench.internal_in_send((Err(String::from("boom")), 1));
  bench.internal_out_request_next((String::from("A'"), 2));
  let res1 = (Ok(String::from("Ares")), 1);
  bench.internal_in_send(res1.clone());
  bench.external_out_request(1);
  bench.external_out_expect_next(res1);
}

#[test]
fn coordinator_should_fail_if_inner_flow_emits_twice() {
  let mut bench: StrBench = Bench::new(|_, _| None);
  bench.external_out_request(99);
  let el_a = (String::from("A"), 123);
  bench.external_in_send(el_a.clone());
  bench.internal_out_request_next(el_a);
  let res_a = (Ok(String::from("result A")), 123);
  bench.internal_in_send(res_a.clone());
  bench.internal_in_send((Ok(String::from("result B")), 222));
  bench.external_out_expect_next(res_a);
  let error = bench.external_out_expect_error();
  assert_eq!(error.downcast_ref(), Some(&RetryFlowError::UnexpectedElement));
}

#[test]
fn coordinator_should_allow_more_demand_in_inner_flow_but_never_pass_in_more_than_one_element_into_the_retrying_cycle()
{
  let mut bench: StrBench = Bench::new(|_, _| None);
  bench.external_out_request(1);
  assert!(lock(&bench.internal_in).pulled, "internalIn.expectRequest()");
  bench.internal_out_request(1);
  assert!(lock(&bench.external_in).pulled, "externalIn.expectRequest()");
  let el_a = (String::from("A"), 123);
  bench.external_in_send(el_a.clone());
  let next = lock(&bench.internal_out).signals.pop_front();
  assert!(matches!(&next, Some(AsyncTimeSignal::Next(element)) if *element == el_a), "{next:?}");
  bench.internal_out_request(1);
  bench.advance(ms(50));
  assert!(lock(&bench.internal_out).signals.is_empty(), "internalOut.expectNoMessage(50.millis)");
  let res_a = (Ok(String::from("result A")), 123);
  bench.internal_in_send(res_a.clone());
  bench.advance(ms(50));
  assert!(lock(&bench.internal_out).signals.is_empty(), "element must not reach internal before pushed external");
  let el_b = (String::from("B"), 567);
  bench.external_in_send(el_b.clone());
  let next = lock(&bench.internal_out).signals.pop_front();
  assert!(matches!(&next, Some(AsyncTimeSignal::Next(element)) if *element == el_b), "{next:?}");
  bench.external_out_expect_next(res_a);
}

// Not a case of the original: `Keep.right` in `RetryFlow.scala:61,106`, and `CtxIn` differs from `CtxOut`.
#[test]
fn retry_flow_with_backoff_and_context_should_keep_the_materialized_value_of_the_inner_flow() {
  let state = |elements: &[(i32, u8)]| {
    let buffer = elements.iter().copied().collect();
    Arc::new(Mutex::new(PublisherState { buffer, pulled: false, requests: 0, cancelled: false, end: None }))
  };
  let received = Arc::new(Mutex::new(SubscriberState { signals: VecDeque::new(), demand: 0 }));
  let inner = Flow::from_function(|(i, ctx): (i32, u8)| (i, ctx.to_string())).map_materialized_value(|_| "inner");
  let flow = FlowWithContext::from_tuples(inner).map(|i| i + 1).via(FlowWithContext::identity());
  let retry = RetryFlow::with_backoff_and_context(ms(1), ms(5), 0.0, 1, flow, |_, _| None);

  let mut builder = GraphDsl::new();
  let source = builder.add(publisher(&state(&[(1, 7)])));
  let (shape, value) = retry.as_flow().graph().add_to(&mut builder).expect("the flow is composed correctly");
  let sink = builder.add(subscriber(&received));
  builder.connect(source, shape.inlet()).expect("the inlet is open");
  builder.connect(shape.outlet(), sink).expect("the outlet is open");
  let graph = builder.build(value).expect("a closed graph");
  let registry = StageTimerRegistry::new(SharedClock::new(Arc::new(ManualClock::new(Duration::ZERO))));
  let env = MaterializationEnv::empty().with_timers(registry);
  let (mut interpreter, value) = graph.materialize(&env).expect("one island");
  interpreter.init();
  interpreter.with_stage_context(graph.stage_count() - 1, |cx| cx.pull(InletId::new(0))).expect("sink").expect("pull");
  interpreter.execute(1_000);

  assert_eq!(value, "inner");
  let signal = lock(&received).signals.pop_front();
  match signal {
    | Some(AsyncTimeSignal::Next(pair)) => assert_eq!(pair, (2, "7".to_owned())),
    | other => panic!("expected the pair, got {other:?}"),
  }
}
