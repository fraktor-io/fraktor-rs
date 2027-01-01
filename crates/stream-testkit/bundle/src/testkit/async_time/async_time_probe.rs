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
  fmt, mem,
  sync::{Arc, Mutex, MutexGuard},
  time::Duration,
};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};
use fraktor_stream_kernel::kernel::{
  async_time::{ManualClock, SharedClock, StageTimerRegistry},
  dsl::Flow,
  error::StreamError,
  graph_ops::GraphDsl,
  interpreter::GraphInterpreter,
  shape::{Inlet, InletId, Outlet, OutletId},
  stage::{InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
};

use super::{AsyncTimeChain, AsyncTimeEnd, AsyncTimeSignal};

const EVENT_LIMIT: usize = 100_000;
// Where the probe's clock starts; `elapsed` counts from here.
const START: Duration = Duration::from_secs(1);
// `pekko.test.single-expect-default`: how long an expectation waits for a signal.
const SINGLE_EXPECT_DEFAULT: Duration = Duration::from_secs(3);

type Shared<T> = Arc<Mutex<T>>;

/// What a source still has to send. The test may drop it as it fails.
type Items<S> = DropOneByOne<VecDeque<Result<S, StreamError>>>;

fn lock<T>(shared: &Shared<T>) -> MutexGuard<'_, T> {
  shared.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

enum UpstreamEnd {
  Open,
  Complete,
  Fail(StreamError),
}

struct UpstreamState<S> {
  // `Source(elements)`: answers each pull from the script.
  script: Option<Items<S>>,
  // `Source(elements) ++ TestPublisher.probe`: the script is followed by the manual probe.
  then_manual: bool,
  // `TestPublisher.probe` behind an input buffer: elements sent ahead of demand wait here.
  buffer: DropOneByOne<VecDeque<S>>,
  buffer_size: usize,
  pulled: bool,
  end: UpstreamEnd,
  requests: u64,
  cancelled: Option<Option<String>>,
}

enum UpstreamStep<S> {
  Push(S, bool),
  Fail(StreamError),
  Complete,
  Wait,
}

impl<S> UpstreamState<S> {
  fn on_pull(&mut self) -> UpstreamStep<S> {
    self.requests += 1;
    if self.then_manual && self.script.as_ref().is_some_and(|items| items.is_empty()) {
      self.script = None;
    }
    if let Some(script) = self.script.as_mut() {
      return match script.pop_front() {
        | Some(Ok(element)) => UpstreamStep::Push(element, script.is_empty() && !self.then_manual),
        | Some(Err(error)) => UpstreamStep::Fail(error),
        | None => UpstreamStep::Complete,
      };
    }
    match self.buffer.pop_front() {
      | Some(element) => {
        let last = self.buffer.is_empty() && !matches!(self.end, UpstreamEnd::Open);
        UpstreamStep::Push(element, last)
      },
      | None => {
        self.pulled = true;
        UpstreamStep::Wait
      },
    }
  }

  fn take_end(&mut self) -> UpstreamStep<S> {
    match mem::replace(&mut self.end, UpstreamEnd::Complete) {
      | UpstreamEnd::Fail(error) => UpstreamStep::Fail(error),
      | UpstreamEnd::Open | UpstreamEnd::Complete => UpstreamStep::Complete,
    }
  }
}

fn apply_upstream<S: Send + 'static>(
  cx: &mut StageContext<'_>,
  step: UpstreamStep<S>,
  state: &Shared<UpstreamState<S>>,
) -> Result<(), StreamError> {
  match step {
    | UpstreamStep::Push(element, last) => {
      cx.push(OutletId::new(0), element).map_err(|e| StreamError::from_message(format!("{e:?}")))?;
      if last {
        let end = lock(state).take_end();
        apply_upstream(cx, end, state)?;
      }
    },
    | UpstreamStep::Fail(error) => cx.fail(OutletId::new(0), error),
    | UpstreamStep::Complete => cx.complete(OutletId::new(0)),
    | UpstreamStep::Wait => {},
  }
  Ok(())
}

struct UpstreamOut<S> {
  state: Shared<UpstreamState<S>>,
}

impl<S: Send + 'static> OutHandler for UpstreamOut<S> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let step = lock(&self.state).on_pull();
    apply_upstream(cx, step, &self.state)
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    lock(&self.state).cancelled = Some(cause.map(|error| error.to_string()));
    Ok(())
  }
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

fn upstream_logic<S: Send + 'static>(state: &Shared<UpstreamState<S>>, out_conn: usize) -> StageLogic {
  let mut logic = StageLogic::new(vec![], vec![out_conn]);
  logic.set_label("upstream");
  logic.set_out_handler(0, Box::new(UpstreamOut { state: state.clone() }));
  logic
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

/// What the test shares with the two ends of the graph, and the clock of its timers.
struct Ends<S, T> {
  clock: Arc<ManualClock>,
  registry: StageTimerRegistry,
  upstream: Shared<UpstreamState<S>>,
  signals: Shared<DropOneByOne<VecDeque<AsyncTimeSignal<T>>>>,
  demand: Shared<u64>,
}

impl<S, T> Ends<S, T> {
  fn new(script: Option<Items<S>>, then_manual: bool, buffer_size: usize) -> Self {
    let clock = Arc::new(ManualClock::new(START));
    Self {
      registry: StageTimerRegistry::new(SharedClock::new(clock.clone())),
      clock,
      upstream: Arc::new(Mutex::new(UpstreamState {
        script,
        then_manual,
        buffer: DropOneByOne::default(),
        buffer_size,
        pulled: false,
        end: UpstreamEnd::Open,
        requests: 0,
        cancelled: None,
      })),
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
  upstream: Shared<UpstreamState<S>>,
  signals: Shared<DropOneByOne<VecDeque<AsyncTimeSignal<T>>>>,
  demand: Shared<u64>,
  downstream_stage: usize,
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
    Self::build(None, false, buffer_size, Duration::ZERO, operators)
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
    Self::build(None, false, buffer_size, start_delay, operators)
  }

  /// `Source(elements) ++ TestPublisher.probe` behind an input buffer of `buffer_size`, then
  /// `operators`, then `TestSink.probe`.
  #[must_use]
  pub fn from_elements_then_manual(
    elements: Vec<S>,
    buffer_size: usize,
    operators: impl FnOnce(AsyncTimeChain) -> AsyncTimeChain,
  ) -> Self {
    Self::build(
      Some(DropOneByOne(elements.into_iter().map(Ok).collect())),
      true,
      buffer_size,
      Duration::ZERO,
      operators,
    )
  }

  /// `Source(elements) ~> operators ~> TestSink.probe`; an `Err` fails the source there.
  #[must_use]
  pub fn from_elements(
    elements: Vec<Result<S, StreamError>>,
    operators: impl FnOnce(AsyncTimeChain) -> AsyncTimeChain,
  ) -> Self {
    Self::build(Some(DropOneByOne(elements.into())), false, 0, Duration::ZERO, operators)
  }

  /// `TestSource.probe ~> flow ~> TestSink.probe`; elements may run `buffer_size` ahead of demand.
  ///
  /// # Panics
  ///
  /// Panics when `flow` is not composed correctly, spans several islands or cannot be materialized.
  #[must_use]
  pub fn manual_via<Mat: Send + 'static>(buffer_size: usize, flow: &Flow<S, T, Mat>) -> Self {
    Self::build_via(None, buffer_size, flow)
  }

  /// `Source(elements) ~> flow ~> TestSink.probe`; an `Err` fails the source there.
  ///
  /// # Panics
  ///
  /// Panics when `flow` is not composed correctly, spans several islands or cannot be materialized.
  #[must_use]
  pub fn from_elements_via<Mat: Send + 'static>(elements: Vec<Result<S, StreamError>>, flow: &Flow<S, T, Mat>) -> Self {
    Self::build_via(Some(DropOneByOne(elements.into())), 0, flow)
  }

  fn build(
    script: Option<Items<S>>,
    then_manual: bool,
    buffer_size: usize,
    start_delay: Duration,
    operators: impl FnOnce(AsyncTimeChain) -> AsyncTimeChain,
  ) -> Self {
    let ends = Ends::new(script, then_manual, buffer_size);
    let chain = operators(AsyncTimeChain::new(ends.registry.clone(), upstream_logic(&ends.upstream, 0)));
    let (stages, connections, _) =
      chain.finish(|_stage_id, in_conn| downstream_logic(&ends.signals, &ends.demand, in_conn));
    let downstream_stage = stages.len() - 1;
    Self::start(ends, GraphInterpreter::new(stages, connections), downstream_stage, start_delay)
  }

  fn build_via<Mat: Send + 'static>(script: Option<Items<S>>, buffer_size: usize, flow: &Flow<S, T, Mat>) -> Self {
    let ends = Ends::<S, T>::new(script, false, buffer_size);
    let mut builder = GraphDsl::new();
    let upstream = ends.upstream.clone();
    let source = builder.add(AsyncTimeEnd::new(
      0,
      |stage| Outlet::<S>::new(stage, 0),
      move |conn| upstream_logic(&upstream, conn),
    ));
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
    let (interpreter, _) = graph.materialize(&env).expect("the flow runs in one island");
    Self::start(ends, interpreter, graph.stage_count() - 1, Duration::ZERO)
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
    let mut probe = Self { interpreter, registry, clock, upstream, signals, demand, downstream_stage };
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
    self.interpreter.invoke_stage_callback(stage_id, action);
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

  /// Sends `element` from the upstream probe (`sendNext`): it is pushed when the first
  /// operator has pulled, else it waits in the input buffer, which must have room.
  ///
  /// # Panics
  ///
  /// Panics if upstream has not pulled and the input buffer is full, or if pushing to the
  /// upstream outlet fails.
  pub fn send_next(&mut self, element: S) -> &mut Self {
    let element = UserValue::new(element);
    let push_now = {
      let mut state = lock(&self.upstream);
      if state.pulled {
        state.pulled = false;
        Some(element.into_inner())
      } else {
        assert!(state.buffer.len() < state.buffer_size, "upstream has no demand for the element");
        state.buffer.push_back(element.into_inner());
        None
      }
    };
    if let Some(element) = push_now {
      let outcome = self.interpreter.with_stage_context(0, |cx| cx.push(OutletId::new(0), element));
      if let Some(Err(error)) = outcome {
        panic!("upstream push failed: {error:?}");
      }
      self.settle();
    }
    self
  }

  /// Completes the upstream probe (`sendComplete`) once its buffered elements are pushed.
  pub fn send_complete(&mut self) -> &mut Self {
    self.end_upstream(UpstreamEnd::Complete)
  }

  /// Fails the upstream probe with `error` (`sendError`) once its buffered elements are pushed.
  pub fn send_error(&mut self, error: StreamError) -> &mut Self {
    self.end_upstream(UpstreamEnd::Fail(error))
  }

  fn end_upstream(&mut self, end: UpstreamEnd) -> &mut Self {
    let now = {
      let mut state = lock(&self.upstream);
      state.end = end;
      if state.buffer.is_empty() {
        Some(state.take_end())
      } else {
        None
      }
    };
    if let Some(step) = now {
      let upstream = self.upstream.clone();
      let outcome = self.interpreter.with_stage_context(0, |cx| apply_upstream(cx, step, &upstream));
      if let Some(Err(error)) = outcome {
        panic!("upstream termination failed: {error:?}");
      }
      self.settle();
    }
    self
  }

  /// Returns the number of times the first operator pulled the upstream probe so far.
  #[must_use]
  pub fn upstream_requests(&self) -> u64 {
    lock(&self.upstream).requests
  }

  /// Returns whether the upstream probe can take another [`send_next`](Self::send_next).
  #[must_use]
  pub fn upstream_has_room(&self) -> bool {
    let state = lock(&self.upstream);
    state.pulled || state.buffer.len() < state.buffer_size
  }

  /// Asserts the first operator has pulled the upstream probe (`expectRequest`).
  ///
  /// # Panics
  ///
  /// Panics if the upstream probe has not been pulled.
  pub fn expect_request(&mut self) -> &mut Self {
    assert!(lock(&self.upstream).pulled, "expected upstream demand");
    self
  }

  /// Returns the cancellation the upstream probe saw: `Some(None)` for a plain cancel,
  /// `Some(Some(message))` for a cancel with a cause.
  #[must_use]
  pub fn upstream_cancellation(&self) -> Option<Option<String>> {
    lock(&self.upstream).cancelled.clone()
  }

  /// Asserts the upstream probe was cancelled (`expectCancellation`).
  ///
  /// # Panics
  ///
  /// Panics if the upstream probe has not been cancelled.
  pub fn expect_cancellation(&mut self) -> &mut Self {
    assert!(lock(&self.upstream).cancelled.is_some(), "expected upstream cancellation");
    self
  }

  /// Takes the next downstream signal, advancing the clock through due timers for at most
  /// `timeout` while none has arrived (`TestSubscriber.expectEvent(timeout)`).
  pub fn next_signal_within(&mut self, timeout: Duration) -> Option<AsyncTimeSignal<T>> {
    let mut waited = Duration::ZERO;
    loop {
      self.settle();
      if let Some(signal) = lock(&self.signals).pop_front() {
        return Some(signal);
      }
      let remaining = timeout.checked_sub(waited)?;
      if remaining.is_zero() {
        return None;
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
        return lock(&self.signals).pop_front();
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

  /// Collects up to `max` elements arriving while the clock advances by at most `duration`
  /// (`receiveWithin(duration, max)`).
  pub fn receive_within(&mut self, duration: Duration, max: usize) -> Vec<T> {
    let start = self.elapsed();
    let mut elements = DropOneByOne(Vec::new());
    while elements.len() < max {
      let spent = self.elapsed() - start;
      let Some(remaining) = duration.checked_sub(spent) else { break };
      match self.next_signal_within(remaining) {
        | Some(AsyncTimeSignal::Next(element)) => elements.push(element),
        | Some(other) => {
          lock(&self.signals).push_front(other);
          break;
        },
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
