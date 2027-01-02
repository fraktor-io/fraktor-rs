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

//! Probe for timed operators on a hand-advanced clock (`TestSource.probe ~> ops ~> TestSink.probe`).

use std::{
  collections::VecDeque,
  fmt, iter,
  sync::{Arc, Mutex, MutexGuard},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};
use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry},
  dsl::Flow,
  error::StreamError,
  graph_ops::{ClosedGraph, GraphDsl},
  interpreter::GraphInterpreter,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{InHandler, MaterializationEnv, StageContext, StageLogic},
};

use super::{AsyncTimeChain, AsyncTimeEnd, AsyncTimeSignal, AsyncTimeUpstream};
use crate::testkit::PublisherEvent;

const EVENT_LIMIT: usize = 100_000;
// Where the probe's clock starts; `elapsed` counts from here.
const START: Duration = Duration::from_secs(1);
// `pekko.test.single-expect-default`: how long an expectation waits for a signal.
const SINGLE_EXPECT_DEFAULT: Duration = Duration::from_secs(3);

type Shared<T> = Arc<Mutex<T>>;

fn lock<T>(shared: &Shared<T>) -> MutexGuard<'_, T> {
  shared.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct DownstreamIn<T> {
  signals: Shared<DropOneByOne<VecDeque<AsyncTimeSignal<T>>>>,
  demand: Shared<u64>,
}

impl<T: Send + 'static> InHandler for DownstreamIn<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(InletId::new(0))?;
    lock(&self.signals).push_back(AsyncTimeSignal::Next(element));
    let more = {
      let mut demand = lock(&self.demand);
      *demand = demand.saturating_sub(1);
      *demand > 0
    };
    if more {
      cx.pull(InletId::new(0)).map_err(|e| StreamError::from_message(format!("{e:?}")))?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    lock(&self.signals).push_back(AsyncTimeSignal::Complete);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    lock(&self.signals).push_back(AsyncTimeSignal::Error(error));
    Ok(())
  }
}

fn downstream_logic<T: Send + 'static>(
  signals: &Shared<DropOneByOne<VecDeque<AsyncTimeSignal<T>>>>,
  demand: &Shared<u64>,
  in_conn: usize,
) -> StageLogic {
  let mut logic = StageLogic::new(vec![in_conn], vec![]);
  logic.set_label("downstream");
  logic.set_in_handler(0, Box::new(DownstreamIn { signals: signals.clone(), demand: demand.clone() }));
  logic
}

/// Materializes `graph`. An error may come from a stage of the user, so it is guarded as the call fails.
fn materialize<M: Send + 'static>(graph: &ClosedGraph<M>, env: &MaterializationEnv) -> GraphInterpreter {
  let materialized = graph.materialize(env).map_err(UserValue::new);
  materialized.unwrap_or_else(|error| panic!("the flow runs in one island: {:?}", *error)).0
}

/// What the test shares with the two ends of the graph, and the clock of its timers.
struct Ends<S, T> {
  clock: Arc<ManualClock>,
  registry: StageTimerRegistry,
  upstream: AsyncTimeUpstream<S>,
  signals: Shared<DropOneByOne<VecDeque<AsyncTimeSignal<T>>>>,
  demand: Shared<u64>,
}

impl<S, T> Ends<S, T> {
  fn new(upstream: AsyncTimeUpstream<S>) -> Self {
    let clock = Arc::new(ManualClock::new(START));
    Self {
      registry: StageTimerRegistry::new(SharedClock::new(clock.clone())),
      clock,
      upstream,
      signals: Shared::default(),
      demand: Arc::new(Mutex::new(0)),
    }
  }
}

/// Drives `upstream -> timed operators -> downstream` on one [`GraphInterpreter`] whose
/// timers fire when the test advances the clock.
///
/// The upstream end is either a `TestPublisher` probe ([`manual`](Self::manual)) or a
/// `Source(elements)` ([`from_elements`](Self::from_elements)); the downstream end is a
/// `TestSubscriber` probe.
pub struct AsyncTimeProbe<S, T> {
  interpreter: GraphInterpreter,
  registry: StageTimerRegistry,
  clock: Arc<ManualClock>,
  upstream: AsyncTimeUpstream<S>,
  signals: Shared<DropOneByOne<VecDeque<AsyncTimeSignal<T>>>>,
  demand: Shared<u64>,
  downstream_stage: usize,
  /// `pendingRequests` of the publisher probe (`StreamTestKit.scala:313`).
  pending_requests: u64,
}

impl<S: Send + 'static, T: fmt::Debug + PartialEq + Send + 'static> AsyncTimeProbe<S, T> {
  /// `TestSource.probe ~> operators ~> TestSink.probe` behind the default input buffer of 16
  /// elements (`max-input-buffer-size`); `operators` adds the operators.
  #[must_use]
  pub fn manual(operators: impl FnOnce(AsyncTimeChain) -> AsyncTimeChain) -> Self {
    Self::manual_with_input_buffer(16, operators)
  }

  /// `TestPublisher.probe` whose elements may run `buffer_size` ahead of demand
  /// (`initial-input-buffer-size`), then `operators`, then `TestSink.probe`.
  #[must_use]
  pub fn manual_with_input_buffer(
    buffer_size: usize,
    operators: impl FnOnce(AsyncTimeChain) -> AsyncTimeChain,
  ) -> Self {
    Self::build(|| AsyncTimeUpstream::from_publisher(buffer_size), Duration::ZERO, operators)
  }

  /// Like [`manual_with_input_buffer`](Self::manual_with_input_buffer), but the stages start
  /// (`preStart`) only `start_delay` after they were created (`createLogic`), as when
  /// materialization is delayed under load.
  #[must_use]
  pub fn manual_with_start_delay(
    buffer_size: usize,
    start_delay: Duration,
    operators: impl FnOnce(AsyncTimeChain) -> AsyncTimeChain,
  ) -> Self {
    Self::build(|| AsyncTimeUpstream::from_publisher(buffer_size), start_delay, operators)
  }

  /// `Source(elements) ++ TestPublisher.probe` behind an input buffer of `buffer_size`, then
  /// `operators`, then `TestSink.probe`.
  #[must_use]
  pub fn from_elements_then_manual(
    elements: Vec<S>,
    buffer_size: usize,
    operators: impl FnOnce(AsyncTimeChain) -> AsyncTimeChain,
  ) -> Self {
    Self::build(|| AsyncTimeUpstream::from_list_then_publisher(elements, buffer_size), Duration::ZERO, operators)
  }

  /// `Source(elements) ~> operators ~> TestSink.probe`; an `Err` fails the source there.
  #[must_use]
  pub fn from_elements(
    elements: Vec<Result<S, StreamError>>,
    operators: impl FnOnce(AsyncTimeChain) -> AsyncTimeChain,
  ) -> Self {
    Self::build(|| AsyncTimeUpstream::from_list(elements), Duration::ZERO, operators)
  }

  /// `TestSource.probe ~> flow ~> TestSink.probe`; elements may run `buffer_size` ahead of demand.
  ///
  /// # Panics
  ///
  /// Panics when `flow` is not composed correctly, spans several islands or cannot be materialized.
  #[must_use]
  pub fn manual_via<Mat: Send + 'static>(buffer_size: usize, flow: &Flow<S, T, Mat>) -> Self {
    Self::build_via(AsyncTimeUpstream::from_publisher(buffer_size), flow)
  }

  /// `Source(elements) ~> flow ~> TestSink.probe`; an `Err` fails the source there.
  ///
  /// # Panics
  ///
  /// Panics when `flow` is not composed correctly, spans several islands or cannot be materialized.
  #[must_use]
  pub fn from_elements_via<Mat: Send + 'static>(elements: Vec<Result<S, StreamError>>, flow: &Flow<S, T, Mat>) -> Self {
    Self::build_via(AsyncTimeUpstream::from_list(elements), flow)
  }

  /// `upstream` may refuse its buffer size, so it runs behind the guard of `operators`.
  fn build(
    upstream: impl FnOnce() -> AsyncTimeUpstream<S>,
    start_delay: Duration,
    operators: impl FnOnce(AsyncTimeChain) -> AsyncTimeChain,
  ) -> Self {
    let operators = UserValue::new(operators);
    let ends = Ends::new(upstream());
    let chain = operators.into_inner()(AsyncTimeChain::new(ends.registry.clone(), ends.upstream.stage_logic(0)));
    let (stages, connections, _) =
      chain.finish(|_stage_id, in_conn| downstream_logic(&ends.signals, &ends.demand, in_conn));
    let downstream_stage = stages.len() - 1;
    Self::start(ends, GraphInterpreter::new(stages, connections), downstream_stage, start_delay)
  }

  fn build_via<Mat: Send + 'static>(upstream: AsyncTimeUpstream<S>, flow: &Flow<S, T, Mat>) -> Self {
    let ends = Ends::<S, T>::new(upstream);
    let mut builder = GraphDsl::new();
    let upstream = ends.upstream.clone();
    let source =
      builder.add(AsyncTimeEnd::new(0, |stage| Outlet::<S>::new(stage, 0), move |conn| upstream.stage_logic(conn)));
    let (shape, mat) = flow.graph().add_to(&mut builder).expect("the flow is composed correctly");
    builder.discard(mat).expect("the value belongs to this graph");
    let (signals, demand) = (ends.signals.clone(), ends.demand.clone());
    let sink = builder.add(AsyncTimeEnd::new(
      1,
      |stage| Inlet::<T>::new(stage, 0),
      move |conn| downstream_logic(&signals, &demand, conn),
    ));
    builder.connect(source, shape.inlet()).expect("the inlet of the flow is open");
    builder.connect(shape.outlet(), sink).expect("the outlet of the flow is open");
    let graph = builder.build_closed().expect("every port is wired");
    let env = MaterializationEnv::empty().with_timers(ends.registry.clone());
    Self::start(ends, materialize(&graph, &env), graph.stage_count() - 1, Duration::ZERO)
  }

  fn start(
    ends: Ends<S, T>,
    mut interpreter: GraphInterpreter,
    downstream_stage: usize,
    start_delay: Duration,
  ) -> Self {
    let Ends { clock, registry, upstream, signals, demand } = ends;
    clock.advance(start_delay);
    interpreter.init();
    interpreter.execute(EVENT_LIMIT);
    upstream.subscribe();
    let mut probe =
      Self { interpreter, registry, clock, upstream, signals, demand, downstream_stage, pending_requests: 0 };
    probe.fire_due();
    probe
  }

  /// Returns the timer registry of the probed stages.
  #[must_use]
  pub const fn registry(&self) -> &StageTimerRegistry {
    &self.registry
  }

  /// Returns the interpreter running the probed stages.
  #[must_use]
  pub const fn interpreter(&self) -> &GraphInterpreter {
    &self.interpreter
  }

  /// Advances the clock by `duration`, stopping at each timer deadline on the way so that
  /// every timer fires at its own time, as on a real clock.
  pub fn advance(&mut self, duration: Duration) -> &mut Self {
    let mut remaining = u64::try_from(duration.as_nanos()).unwrap_or(u64::MAX);
    loop {
      let now = self.registry.clock().now_nanos();
      let step = match self.registry.next_deadline() {
        | Some(deadline) => deadline.wrapping_sub(now).max(0).unsigned_abs().min(remaining),
        | None => remaining,
      };
      self.clock.advance(Duration::from_nanos(step));
      remaining -= step;
      self.fire_due();
      if remaining == 0 {
        return self;
      }
    }
  }

  /// Advances the clock in steps of `step` until `total` has passed, firing timers at each step.
  pub fn advance_in_steps(&mut self, total: Duration, step: Duration) -> &mut Self {
    let mut elapsed = Duration::ZERO;
    while elapsed < total {
      let next = step.min(total - elapsed);
      self.advance(next);
      elapsed += next;
    }
    self
  }

  /// Advances the clock to the earliest queued timer and fires it; returns whether one was queued.
  pub fn advance_to_next_timer(&mut self) -> bool {
    let Some(deadline) = self.registry.next_deadline() else {
      return false;
    };
    let now = self.registry.clock().now_nanos();
    let wait = deadline.wrapping_sub(now).max(0);
    self.advance(Duration::from_nanos(wait.unsigned_abs()));
    true
  }

  /// Returns the time elapsed on the probe's clock since it was built.
  #[must_use]
  pub fn elapsed(&self) -> Duration {
    self.clock.now() - START
  }

  fn fire_due(&mut self) {
    self.registry.fire_due(&mut self.interpreter, EVENT_LIMIT);
    self.settle();
  }

  /// Runs the pending events, then delivers the events the async callbacks sent until none is
  /// left, as the actor running the interpreter handles its `AsyncInput` messages.
  pub fn settle(&mut self) -> &mut Self {
    self.interpreter.execute(EVENT_LIMIT);
    for _ in 0..EVENT_LIMIT {
      // One batch per round, as many as were queued: an input a handler queues waits for the next.
      let queued = self.interpreter.async_inputs().len();
      if queued == 0 {
        break;
      }
      self.interpreter.run_async_inputs(queued, EVENT_LIMIT);
    }
    self
  }

  /// Runs `action` inside the stage at `stage_id`, as an async callback does
  /// (`getAsyncCallback(...).invoke`), then runs the resulting events.
  pub fn invoke(
    &mut self,
    stage_id: usize,
    action: impl FnOnce(&mut StageContext<'_>) -> Result<(), StreamError>,
  ) -> &mut Self {
    let action = UserValue::new(action);
    self.interpreter.invoke_stage_callback(stage_id, |cx| action.into_inner()(cx));
    self.settle()
  }

  /// Requests `n` more elements downstream (`TestSubscriber.request`).
  ///
  /// # Panics
  ///
  /// Panics if pulling the downstream probe inlet fails.
  pub fn request(&mut self, n: u64) -> &mut Self {
    *lock(&self.demand) += n;
    let outcome = self.interpreter.with_stage_context(self.downstream_stage, |cx| {
      if cx.has_been_pulled(InletId::new(0)) || cx.is_closed_in(InletId::new(0)) {
        Ok(())
      } else {
        cx.pull(InletId::new(0))
      }
    });
    if let Some(Err(error)) = outcome {
      panic!("downstream pull failed: {error:?}");
    }
    self.settle()
  }

  /// Cancels downstream (`TestSubscriber.cancel`).
  pub fn cancel(&mut self) -> &mut Self {
    self.interpreter.with_stage_context(self.downstream_stage, |cx| cx.cancel(InletId::new(0), None));
    self.settle()
  }

  /// Sends `element` from the publisher probe (`sendNext`, `StreamTestKit.scala:324-329`).
  ///
  /// It takes one of the current pending requests. When there is none, it waits for a request first, as
  /// [`expect_request`](Self::expect_request) does. A publisher that has ended or is cancelled sends nothing.
  ///
  /// # Panics
  ///
  /// Panics if no demand is pending and no request comes within the default expectation window, if the next
  /// signal is a cancellation instead, if the upstream end is a list, or if pushing to the upstream outlet fails.
  pub fn send_next(&mut self, element: S) -> &mut Self {
    let element = UserValue::new(element);
    if self.pending_requests == 0 {
      self.expect_request();
    }
    self.pending_requests -= 1;
    self.upstream.receive_next(element.into_inner());
    self.advance_upstream()
  }

  /// Completes the publisher probe (`sendComplete`). The list before it and its own elements that wait in
  /// the input buffer are delivered first.
  ///
  /// # Panics
  ///
  /// Panics if the upstream end is a list.
  pub fn send_complete(&mut self) -> &mut Self {
    self.upstream.receive_complete();
    self.advance_upstream()
  }

  /// Fails the publisher probe with `error` (`sendError`). The failure is delivered at once. The elements
  /// that wait in the input buffer are dropped, and so is the rest of a list before the publisher.
  ///
  /// # Panics
  ///
  /// Panics if the upstream end is a list.
  pub fn send_error(&mut self, error: StreamError) -> &mut Self {
    let error = UserValue::new(error);
    if let Some(dropped) = self.upstream.receive_error() {
      self.interpreter.with_stage_context(0, |cx| cx.fail(OutletId::new(0), error.into_inner()));
      self.settle();
      drop(dropped);
    }
    self
  }

  fn advance_upstream(&mut self) -> &mut Self {
    let upstream = self.upstream.clone();
    if let Some(Err(error)) = self.interpreter.with_stage_context(0, |cx| upstream.advance(cx)) {
      panic!("upstream push failed: {error:?}");
    }
    self.settle()
  }

  /// Returns the demand that the publisher probe has taken with [`expect_request`](Self::expect_request) and
  /// has not used yet: its current pending requests (`pending`, `StreamTestKit.scala:319-322`).
  #[must_use]
  pub fn upstream_requests(&self) -> u64 {
    self.pending_requests
  }

  /// Returns whether the next [`send_next`](Self::send_next) has demand without a wait.
  #[must_use]
  pub fn upstream_has_room(&self) -> bool {
    self.pending_requests > 0 || self.upstream.is_requested()
  }

  /// Takes the next signal of the publisher probe, which has to be a request, and adds its amount to the
  /// current pending requests, which [`upstream_requests`](Self::upstream_requests) returns
  /// (`expectRequest`, `StreamTestKit.scala:346-350,1117-1119`).
  ///
  /// # Panics
  ///
  /// Panics if no signal arrives within the default expectation window or the next signal is a cancellation,
  /// which is taken all the same.
  pub fn expect_request(&mut self) -> &mut Self {
    match self.wait_within(SINGLE_EXPECT_DEFAULT, |probe| probe.upstream.take_event()).into_inner() {
      | Some(PublisherEvent::RequestMore(n)) => self.pending_requests += n.unsigned_abs(),
      | Some(other) => panic!("expected: expecting request() signal but got unexpected message {other:?}"),
      | None => panic!("timeout ({SINGLE_EXPECT_DEFAULT:?}) during expectMsg: expecting request() signal"),
    }
    self
  }

  /// Returns the cancellation the upstream end saw: `Some(None)` for a plain cancel,
  /// `Some(Some(message))` for a cancel with a cause. A publisher that has completed sees none.
  #[must_use]
  pub fn upstream_cancellation(&self) -> Option<Option<String>> {
    self.upstream.cancellation()
  }

  /// Takes the signals of the upstream end up to its cancellation (`expectCancellation`,
  /// `StreamTestKit.scala:352-355,1121-1124`). The demand of a request before it is lost.
  ///
  /// # Panics
  ///
  /// Panics if no cancellation arrives within the default expectation window.
  pub fn expect_cancellation(&mut self) -> &mut Self {
    let cancelled = self.wait_within(SINGLE_EXPECT_DEFAULT, |probe| {
      iter::from_fn(|| probe.upstream.take_event()).find(|event| *event == PublisherEvent::CancelSubscription)
    });
    assert!(
      cancelled.is_some(),
      "timeout ({SINGLE_EXPECT_DEFAULT:?}) during fishForSpecificMessage, hint: Expecting cancellation"
    );
    self
  }

  /// Takes the next downstream signal, advancing the clock through due timers for at most
  /// `timeout` while none has arrived (`TestSubscriber.expectEvent(timeout)`).
  pub fn next_signal_within(&mut self, timeout: Duration) -> Option<AsyncTimeSignal<T>> {
    self.wait_within(timeout, |probe| lock(&probe.signals).pop_front()).into_inner()
  }

  /// Takes what `take` finds, advancing the clock through due timers for at most `timeout` while it finds
  /// nothing (`TestKit.receiveOne(timeout)`).
  fn wait_within<R>(&mut self, timeout: Duration, take: impl Fn(&Self) -> Option<R>) -> DropOneByOne<Option<R>> {
    let mut waited = Duration::ZERO;
    loop {
      self.settle();
      if let Some(taken) = take(self) {
        return DropOneByOne(Some(taken));
      }
      let remaining = timeout.saturating_sub(waited);
      if remaining.is_zero() {
        return DropOneByOne(None);
      }
      let now = self.registry.clock().now_nanos();
      let wait = match self.registry.next_deadline() {
        | Some(deadline) => {
          let until = Duration::from_nanos(deadline.wrapping_sub(now).max(0).unsigned_abs());
          until.min(remaining)
        },
        | None => remaining,
      };
      self.advance(wait);
      waited += wait;
      if wait.is_zero() && self.registry.next_deadline().is_none() {
        return DropOneByOne(take(self));
      }
    }
  }

  /// Takes the next downstream signal within the default expectation time.
  pub fn next_signal(&mut self) -> Option<AsyncTimeSignal<T>> {
    self.next_signal_within(SINGLE_EXPECT_DEFAULT)
  }

  /// Asserts the next downstream signal is `element` (`expectNext`).
  ///
  /// # Panics
  ///
  /// Panics if no signal arrives within the default expectation window, the next signal is not
  /// `AsyncTimeSignal::Next`, or the received element does not equal `element`.
  pub fn expect_next(&mut self, element: T) -> &mut Self {
    let element = UserValue::new(element);
    match DropOneByOne(self.next_signal()).as_ref() {
      | Some(AsyncTimeSignal::Next(actual)) => assert_eq!(*actual, *element, "unexpected element"),
      | other => panic!("expected element {:?}, got {other:?}", *element),
    }
    self
  }

  /// Requests one element and asserts it is `element` (`requestNext`).
  pub fn request_next(&mut self, element: T) -> &mut Self {
    let element = UserValue::new(element);
    self.request(1);
    self.expect_next(element.into_inner())
  }

  /// Asserts the next downstream signals are `elements` in order (`expectNextN`).
  ///
  /// It pulls one element at a time, and none behind the one that fails. The iterator then drops the rest in
  /// one go, which aborts the process if the drops of two elements panic. A test that has such elements hands
  /// them over in a [`DropOneByOne`].
  pub fn expect_next_n(&mut self, elements: impl IntoIterator<Item = T>) -> &mut Self {
    let mut elements = DropOneByOne(Some(elements.into_iter()));
    while let Some(element) = elements.as_mut().and_then(Iterator::next) {
      self.expect_next(element);
    }
    self
  }

  /// Asserts the next downstream signal is completion (`expectComplete`).
  ///
  /// # Panics
  ///
  /// Panics if no signal arrives within the default expectation window or the next signal is not
  /// `AsyncTimeSignal::Complete`.
  pub fn expect_complete(&mut self) -> &mut Self {
    match DropOneByOne(self.next_signal()).as_ref() {
      | Some(AsyncTimeSignal::Complete) => {},
      | other => panic!("expected completion, got {other:?}"),
    }
    self
  }

  /// Asserts the next downstream signal is a failure and returns it (`expectError`).
  ///
  /// # Panics
  ///
  /// Panics if no signal arrives within the default expectation window or the next signal is not
  /// `AsyncTimeSignal::Error`.
  pub fn expect_error(&mut self) -> StreamError {
    match DropOneByOne(self.next_signal()).as_ref() {
      | Some(AsyncTimeSignal::Error(error)) => error.clone(),
      | other => panic!("expected failure, got {other:?}"),
    }
  }

  /// Asserts no downstream signal arrives while the clock advances by `duration`
  /// (`expectNoMessage(duration)`).
  ///
  /// The window is open at its end: a signal due exactly at `duration` is left for the next
  /// expectation, as a message racing the end of the original's wait would be.
  ///
  /// # Panics
  ///
  /// Panics if any downstream signal arrives before `duration` elapses.
  pub fn expect_no_message(&mut self, duration: Duration) -> &mut Self {
    let window = duration.saturating_sub(Duration::from_nanos(1));
    let pending = DropOneByOne(self.next_signal_within(window));
    assert!(pending.is_none(), "expected no signal within {duration:?}, got {:?}", pending.0);
    self.advance(duration - window);
    self
  }

  /// Takes up to `max` signals arriving while the clock advances by at most `duration`, and returns their
  /// elements (`receiveWithin(duration, max)`, `StreamTestKit.scala:897-903`).
  ///
  /// A completion or an error is taken as well: it counts among the `max` signals, and the call waits on for
  /// the rest of `duration` (`TestKit.scala:786-815`).
  pub fn receive_within(&mut self, duration: Duration, max: usize) -> Vec<T> {
    let start = self.elapsed();
    let mut elements = DropOneByOne(Vec::new());
    for _ in 0..max {
      let remaining = duration.saturating_sub(self.elapsed() - start);
      match self.next_signal_within(remaining) {
        | Some(AsyncTimeSignal::Next(element)) => elements.push(element),
        | Some(AsyncTimeSignal::Complete | AsyncTimeSignal::Error(_)) => {},
        | None => break,
      }
    }
    elements.into_inner()
  }

  /// Drains and returns the downstream elements received so far, stopping at a terminal signal.
  pub fn received_elements(&mut self) -> Vec<T> {
    let mut elements = DropOneByOne(Vec::new());
    loop {
      let mut signals = lock(&self.signals);
      match signals.front() {
        | Some(AsyncTimeSignal::Next(_)) => {
          if let Some(AsyncTimeSignal::Next(element)) = signals.pop_front() {
            elements.push(element);
          }
        },
        | _ => return elements.into_inner(),
      }
    }
  }
}
