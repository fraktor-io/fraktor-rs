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

//! Linear `Source -> operators -> Sink` harness driving a real `GraphInterpreter`
//! (`TestSource.probe` / `Source(elements)` -> `Flow` -> `TestSink.probe`).

use std::{
  collections::VecDeque,
  fmt,
  marker::PhantomData,
  sync::{Arc, Mutex, MutexGuard},
};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};
use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  operators::{FlowStage, SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  traversal::NotUsed,
};

use super::{ProbeSignal, UpstreamSignal};

const EVENT_LIMIT: usize = 100_000;
const ASYNC_INPUT_LIMIT: usize = 100_000;

type Shared<T> = Arc<Mutex<T>>;

/// What a source still has to send. The test may drop it as it fails.
type Items<S> = DropOneByOne<VecDeque<Result<S, StreamError>>>;

fn lock<T>(shared: &Shared<T>) -> MutexGuard<'_, T> {
  shared.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// What the upstream of the probe hears from the stream.
#[derive(Clone, Default)]
struct UpstreamLog {
  signals: Shared<DropOneByOne<VecDeque<UpstreamSignal>>>,
  cancelled: Shared<bool>,
}

impl UpstreamLog {
  fn requested(&self) {
    lock(&self.signals).push_back(UpstreamSignal::Request);
  }

  fn cancelled(&self, cause: Option<StreamError>) {
    *lock(&self.cancelled) = true;
    lock(&self.signals).push_back(UpstreamSignal::Cancel(cause));
  }
}

struct UpstreamOutHandler<S> {
  script: Option<Items<S>>,
  log: UpstreamLog,
}

impl<S: Send + 'static> OutHandler for UpstreamOutHandler<S> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.log.requested();
    let Some(script) = self.script.as_mut() else {
      return Ok(());
    };
    match script.pop_front() {
      | Some(Ok(element)) => {
        cx.push(OutletId::new(0), element).map_err(StreamError::from_protocol)?;
        // Like `Source(iterable)`, complete eagerly once the last element is pushed.
        if script.is_empty() {
          cx.complete(OutletId::new(0));
        }
        Ok(())
      },
      | Some(Err(error)) => {
        cx.fail(OutletId::new(0), error);
        Ok(())
      },
      | None => {
        cx.complete(OutletId::new(0));
        Ok(())
      },
    }
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    self.log.cancelled(cause);
    Ok(())
  }
}

struct DownstreamInHandler<T> {
  signals: Shared<DropOneByOne<VecDeque<ProbeSignal<T>>>>,
  demand: Shared<u64>,
}

impl<T: Send + 'static> InHandler for DownstreamInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(InletId::new(0))?;
    lock(&self.signals).push_back(ProbeSignal::Next(element));
    let more = {
      let mut demand = lock(&self.demand);
      *demand = demand.saturating_sub(1);
      *demand > 0
    };
    if more {
      cx.pull(InletId::new(0)).map_err(StreamError::from_protocol)?;
    }
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    lock(&self.signals).push_back(ProbeSignal::Complete);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    lock(&self.signals).push_back(ProbeSignal::Error(error));
    Ok(())
  }
}

/// Drives `upstream -> operators -> downstream` on one `GraphInterpreter` with Pekko
/// `TestPublisher` / `TestSubscriber` style expectations.
pub struct LinearStreamProbe<S, T> {
  interpreter: GraphInterpreter,
  upstream_log: UpstreamLog,
  signals: Shared<DropOneByOne<VecDeque<ProbeSignal<T>>>>,
  demand: Shared<u64>,
  has_cancelled: Shared<bool>,
  downstream_stage: Option<usize>,
  _source: PhantomData<fn(S)>,
}

impl<S: Send + 'static, T: fmt::Debug + PartialEq + Send + 'static> LinearStreamProbe<S, T> {
  /// `TestSource.probe ~> operators ~> TestSink.probe`: upstream is driven by `send_*`.
  #[must_use]
  pub fn manual(operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>, attributes: &Attributes) -> Self {
    Self::build_parts(None, None, operators, None, attributes)
  }

  /// `Source(items) ~> operators ~> TestSink.probe`: `Err` fails the source at that position.
  #[must_use]
  pub fn scripted(
    items: Vec<Result<S, StreamError>>,
    operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>,
    attributes: &Attributes,
  ) -> Self {
    Self::build_parts(None, Some(DropOneByOne(items.into())), operators, None, attributes)
  }

  /// `Source(elements) ~> operators ~> TestSink.probe`.
  #[must_use]
  pub fn from_elements(elements: Vec<S>, operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>) -> Self {
    Self::scripted(elements.into_iter().map(Ok).collect(), operators, &Attributes::none())
  }

  /// `TestSource.probe ~> flow ~> TestSink.probe`, returning the flow's materialized value.
  ///
  /// # Panics
  ///
  /// Panics if materializing `flow` fails.
  #[must_use]
  pub fn manual_flow<F: FlowStage>(flow: &F, attributes: &Attributes) -> (Self, F::Mat) {
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(attributes, &env);
    let (logic, mat) = flow.create_logic_and_materialized_value(0, 1, &cx).expect("flow materialization");
    let probe = Self::build_with_logics(None, None, vec![logic], None, attributes);
    (probe, mat)
  }

  /// `Source(items) ~> flow ~> TestSink.probe`, returning the flow's materialized value.
  ///
  /// # Panics
  ///
  /// Panics if materializing `flow` fails.
  #[must_use]
  pub fn scripted_flow<F: FlowStage>(
    items: Vec<Result<S, StreamError>>,
    flow: &F,
    attributes: &Attributes,
  ) -> (Self, F::Mat) {
    let items = DropOneByOne(items.into());
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(attributes, &env);
    let (logic, mat) = flow.create_logic_and_materialized_value(0, 1, &cx).expect("flow materialization");
    let probe = Self::build_with_logics(None, Some(items), vec![logic], None, attributes);
    (probe, mat)
  }

  /// `source ~> operators ~> TestSink.probe`: the upstream is a real source stage, returning its
  /// materialized value.
  ///
  /// # Panics
  ///
  /// Panics if materializing `source` or any operator in `operators` fails.
  #[must_use]
  pub fn from_source_stage<Src: SourceStage>(
    source: &Src,
    operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>,
    attributes: &Attributes,
  ) -> (Self, Src::Mat) {
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(attributes, &env);
    let (source_logic, mat) = source.create_logic_and_materialized_value(0, &cx).expect("source materialization");
    let probe = Self::build_parts(Some(source_logic), None, operators, None, attributes);
    (probe, mat)
  }

  /// `source ~> operators ~> sink`: both ends are real stages; returns both materialized values.
  ///
  /// # Panics
  ///
  /// Panics if materializing `source`, `sink`, or any operator in `operators` fails.
  #[must_use]
  pub fn from_source_stage_to_sink<Src: SourceStage, Snk: SinkStage>(
    source: &Src,
    operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>,
    sink: &Snk,
    attributes: &Attributes,
  ) -> (Self, Src::Mat, Snk::Mat) {
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(attributes, &env);
    let (source_logic, src_mat) = source.create_logic_and_materialized_value(0, &cx).expect("source materialization");
    let last_conn = operators.len();
    let (sink_logic, snk_mat) = sink.create_logic_and_materialized_value(last_conn, &cx).expect("sink materialization");
    let probe = Self::build_parts(Some(source_logic), None, operators, Some(sink_logic), attributes);
    (probe, src_mat, snk_mat)
  }

  /// `TestSource.probe ~> operators ~> sink`: returns the sink's materialized value.
  ///
  /// # Panics
  ///
  /// Panics if materializing `sink` or any operator in `operators` fails.
  #[must_use]
  pub fn manual_to_sink<Snk: SinkStage>(
    operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>,
    sink: &Snk,
    attributes: &Attributes,
  ) -> (Self, Snk::Mat) {
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(attributes, &env);
    let last_conn = operators.len();
    let (sink_logic, mat) = sink.create_logic_and_materialized_value(last_conn, &cx).expect("sink materialization");
    let probe = Self::build_parts(None, None, operators, Some(sink_logic), attributes);
    (probe, mat)
  }

  /// `Source(items) ~> operators ~> sink`: returns the sink's materialized value.
  ///
  /// # Panics
  ///
  /// Panics if materializing `sink` or any operator in `operators` fails.
  #[must_use]
  pub fn scripted_to_sink<Snk: SinkStage>(
    items: Vec<Result<S, StreamError>>,
    operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>,
    sink: &Snk,
    attributes: &Attributes,
  ) -> (Self, Snk::Mat) {
    let items = DropOneByOne(items.into());
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(attributes, &env);
    let last_conn = operators.len();
    let (sink_logic, mat) = sink.create_logic_and_materialized_value(last_conn, &cx).expect("sink materialization");
    let probe = Self::build_parts(None, Some(items), operators, Some(sink_logic), attributes);
    (probe, mat)
  }

  fn build_parts(
    source_logic: Option<StageLogic>,
    script: Option<Items<S>>,
    operators: Vec<Arc<dyn FlowStage<Mat = NotUsed>>>,
    sink_logic: Option<StageLogic>,
    attributes: &Attributes,
  ) -> Self {
    let env = MaterializationEnv::empty();
    let cx = CreateContext::new(attributes, &env);
    let operator_logics = operators
      .iter()
      .enumerate()
      .map(|(index, operator)| {
        operator.create_logic_and_materialized_value(index, index + 1, &cx).expect("operator materialization").0
      })
      .collect();
    Self::build_with_logics(source_logic, script, operator_logics, sink_logic, attributes)
  }

  fn build_with_logics(
    source_logic: Option<StageLogic>,
    script: Option<Items<S>>,
    operator_logics: Vec<StageLogic>,
    sink_logic: Option<StageLogic>,
    attributes: &Attributes,
  ) -> Self {
    let upstream_log = UpstreamLog::default();
    let signals: Shared<DropOneByOne<VecDeque<ProbeSignal<T>>>> = Shared::default();
    let demand = Arc::new(Mutex::new(0));
    let has_cancelled = Arc::new(Mutex::new(false));
    let mut stages = Vec::with_capacity(operator_logics.len() + 2);
    let mut connections = Vec::with_capacity(operator_logics.len() + 1);

    match source_logic {
      | Some(logic) => stages.push(logic),
      | None => {
        let mut script = script;
        let mut source = StageLogic::new(vec![], vec![0]);
        source.set_label("upstream");
        // `Source.empty` and `Source.failed` terminate in `preStart`, before any demand.
        match script.as_mut().map(|items| (items.is_empty(), items.front().is_some_and(Result::is_err))) {
          | Some((true, _)) => source.set_pre_start(|cx| {
            cx.complete(OutletId::new(0));
            Ok(())
          }),
          | Some((false, true)) => {
            if let Some(Err(error)) = script.as_mut().and_then(|items| items.pop_front()) {
              source.set_pre_start(move |cx| {
                cx.fail(OutletId::new(0), error);
                Ok(())
              });
            }
          },
          | _ => {},
        }
        source.set_attributes(attributes);
        // A probe publishes from outside the island, unlike `Source(elements)`. Its boundary cancels it without a
        // cause and then fails the outlet (`onInternalError`, `ActorGraphInterpreter.scala:272-277`).
        if script.is_none() {
          let publisher = upstream_log.clone();
          source.set_input_abort(move |cx, reason| {
            publisher.cancelled(None);
            cx.fail(OutletId::new(0), reason);
            Ok(())
          });
        }
        source.set_out_handler(0, Box::new(UpstreamOutHandler { script, log: upstream_log.clone() }));
        stages.push(source);
      },
    }

    for (index, logic) in operator_logics.into_iter().enumerate() {
      let stage_id = index + 1;
      connections.push(Connection::new(Some((stage_id - 1, 0)), Some((stage_id, 0))));
      stages.push(logic);
    }
    let last_conn = connections.len();
    let last_stage = stages.len();
    connections.push(Connection::new(Some((last_stage - 1, 0)), Some((last_stage, 0))));
    let downstream_stage = match sink_logic {
      | Some(logic) => {
        stages.push(logic);
        None
      },
      | None => {
        let mut probe = StageLogic::new(vec![last_conn], vec![]);
        probe.set_label("downstream");
        probe.set_attributes(attributes);
        probe.set_in_handler(0, Box::new(DownstreamInHandler { signals: signals.clone(), demand: demand.clone() }));
        // `fail` of the output boundary (`ActorGraphInterpreter.scala:527-535`). The hook is gone once the stream has
        // ended, as the stage then stops. A cancellation may wait for a delay, and the stage runs until then.
        let (subscriber, has_cancelled) = (signals.clone(), has_cancelled.clone());
        probe.set_boundary_abort(move |reason| {
          if !*lock(&has_cancelled) {
            lock(&subscriber).push_back(ProbeSignal::Error(reason));
          }
          Ok(())
        });
        stages.push(probe);
        Some(last_stage)
      },
    };
    let mut interpreter = GraphInterpreter::new(stages, connections);
    interpreter.init();
    interpreter.execute(EVENT_LIMIT);
    Self { interpreter, upstream_log, signals, demand, has_cancelled, downstream_stage, _source: PhantomData }
  }

  fn downstream(&self) -> usize {
    self.downstream_stage.expect("this probe ends in a sink stage, not a downstream probe")
  }

  /// `TestSubscriber.request(n)`.
  ///
  /// # Panics
  /// Panics when `n` is zero (Reactive Streams rule 3.9).
  pub fn request(&mut self, n: u64) -> &mut Self {
    assert!(n > 0, "request(0) violates Reactive Streams rule 3.9");
    let mut demand = lock(&self.demand);
    *demand = demand.saturating_add(n);
    drop(demand);
    let stage = self.downstream();
    self.interpreter.with_stage_context(stage, |cx| {
      let inlet = InletId::new(0);
      if !cx.has_been_pulled(inlet) && !cx.is_closed_in(inlet) {
        cx.pull(inlet).expect("downstream pull");
      }
    });
    self.interpreter.execute(EVENT_LIMIT);
    self
  }

  /// `TestSubscriber.cancel(cause)`; `None` is `NoMoreElementsNeeded`.
  pub fn cancel(&mut self, cause: Option<StreamError>) -> &mut Self {
    let stage = self.downstream();
    *lock(&self.has_cancelled) = true;
    self.interpreter.with_stage_context(stage, |cx| cx.cancel(InletId::new(0), cause));
    self.interpreter.execute(EVENT_LIMIT);
    self
  }

  /// Takes the next downstream signal. It belongs to the probe until a public call returns it.
  fn next_signal(&mut self) -> DropOneByOne<Option<ProbeSignal<T>>> {
    self.run_async_inputs();
    DropOneByOne(lock(&self.signals).pop_front())
  }

  /// Takes the next upstream signal, as [`next_signal`](Self::next_signal) does.
  fn next_upstream_signal(&mut self) -> DropOneByOne<Option<UpstreamSignal>> {
    self.run_async_inputs();
    DropOneByOne(lock(&self.upstream_log.signals).pop_front())
  }

  /// Runs a bounded batch of queued async inputs and returns how many handlers ran.
  /// Inputs beyond the limit stay queued for the next call or probe observation.
  pub fn run_async_inputs(&mut self) -> usize {
    self.interpreter.run_async_inputs(ASYNC_INPUT_LIMIT, EVENT_LIMIT)
  }

  /// Pops the next downstream signal without waiting, or returns `None` if none is queued
  /// (one step of `TestSubscriber.receiveWhile`).
  pub fn poll_signal(&mut self) -> Option<ProbeSignal<T>> {
    self.next_signal().into_inner()
  }

  /// Pops the next upstream signal without waiting, or returns `None` if none is queued
  /// (one step of `TestPublisher.receiveWhile`).
  pub fn poll_upstream_signal(&mut self) -> Option<UpstreamSignal> {
    self.next_upstream_signal().into_inner()
  }

  /// `TestSubscriber.expectNext(element)`.
  ///
  /// # Panics
  ///
  /// Panics if no signal is available, the next signal is not `ProbeSignal::Next`, or the
  /// received element does not equal `expected`.
  pub fn expect_next(&mut self, expected: T) -> &mut Self {
    let expected = UserValue::new(expected);
    match self.next_signal().as_ref() {
      | Some(ProbeSignal::Next(actual)) => assert_eq!(*actual, *expected),
      | other => panic!("expected onNext({:?}), got {other:?}", *expected),
    }
    self
  }

  /// `TestSubscriber.requestNext(element)`.
  pub fn request_next(&mut self, expected: T) -> &mut Self {
    let expected = UserValue::new(expected);
    self.request(1);
    self.expect_next(expected.into_inner())
  }

  /// `TestSubscriber.expectNextN(elements)`.
  ///
  /// It pulls one element at a time, and none behind the one that fails. The iterator then drops the rest in
  /// one go, which aborts the process if the drops of two elements panic. A test that has such elements hands
  /// them over in a [`DropOneByOne`].
  pub fn expect_next_n(&mut self, expected: impl IntoIterator<Item = T>) -> &mut Self {
    let mut expected = DropOneByOne(Some(expected.into_iter()));
    while let Some(element) = expected.as_mut().and_then(Iterator::next) {
      self.expect_next(element);
    }
    self
  }

  /// `TestSubscriber.expectComplete()`.
  ///
  /// # Panics
  ///
  /// Panics if no signal is available or the next signal is not `ProbeSignal::Complete`.
  pub fn expect_complete(&mut self) -> &mut Self {
    match self.next_signal().as_ref() {
      | Some(ProbeSignal::Complete) => {},
      | other => panic!("expected onComplete, got {other:?}"),
    }
    self
  }

  /// `TestSubscriber.expectError()`: returns the failure.
  ///
  /// # Panics
  ///
  /// Panics if no signal is available or the next signal is not `ProbeSignal::Error`.
  pub fn expect_error(&mut self) -> StreamError {
    match self.next_signal().as_ref() {
      | Some(ProbeSignal::Error(error)) => error.clone(),
      | other => panic!("expected onError, got {other:?}"),
    }
  }

  /// `TestSubscriber.expectNoMessage()`.
  ///
  /// # Panics
  ///
  /// Panics if any downstream signal is pending.
  pub fn expect_no_message(&mut self) -> &mut Self {
    let pending = self.next_signal();
    assert!(pending.is_none(), "expected no message, got {:?}", pending.0);
    self
  }

  /// Drains every downstream element until a terminal signal (`Sink.seq`): `Ok(elements)` on
  /// completion, `Err` on failure.
  ///
  /// # Errors
  ///
  /// Returns `Err` containing the [`StreamError`] if the stream terminates with a failure signal.
  ///
  /// # Panics
  ///
  /// Panics if this probe ends in a sink stage rather than a downstream probe, or if the stream
  /// neither completes nor fails after the interpreter stops making progress.
  pub fn run_to_seq(&mut self) -> Result<Vec<T>, StreamError> {
    self.request(u64::MAX / 2);
    let mut elements = DropOneByOne(Vec::new());
    loop {
      match self.next_signal().into_inner() {
        | Some(ProbeSignal::Next(element)) => elements.push(element),
        | Some(ProbeSignal::Complete) => return Ok(elements.into_inner()),
        | Some(ProbeSignal::Error(error)) => return Err(error),
        | None if !self.interpreter.is_finished() && self.interpreter.is_suspended() => {
          self.interpreter.execute(EVENT_LIMIT);
        },
        | None => panic!("stream neither completed nor failed after {} elements", elements.len()),
      }
    }
  }

  /// `TestPublisher.sendNext(element)` for a manual upstream.
  ///
  /// # Panics
  ///
  /// Panics if the upstream stage is no longer running or has no demand to accept `element`.
  pub fn send_next(&mut self, element: S) -> &mut Self {
    let element = UserValue::new(element);
    self
      .interpreter
      .with_stage_context(0, |cx| cx.push(OutletId::new(0), element.into_inner()).expect("upstream has demand"))
      .expect("upstream stage is still running");
    self.interpreter.execute(EVENT_LIMIT);
    self
  }

  /// `TestPublisher.sendComplete()`.
  ///
  /// # Panics
  ///
  /// Panics if the upstream stage is no longer running.
  pub fn send_complete(&mut self) -> &mut Self {
    self
      .interpreter
      .with_stage_context(0, |cx| cx.complete(OutletId::new(0)))
      .expect("upstream stage is still running");
    self.interpreter.execute(EVENT_LIMIT);
    self
  }

  /// `TestPublisher.sendError(error)`.
  ///
  /// # Panics
  ///
  /// Panics if the upstream stage is no longer running.
  pub fn send_error(&mut self, error: StreamError) -> &mut Self {
    self
      .interpreter
      .with_stage_context(0, |cx| cx.fail(OutletId::new(0), error))
      .expect("upstream stage is still running");
    self.interpreter.execute(EVENT_LIMIT);
    self
  }

  /// `TestPublisher.expectRequest()`.
  ///
  /// # Panics
  ///
  /// Panics if no upstream signal is queued or the next signal is not `UpstreamSignal::Request`.
  pub fn expect_request(&mut self) -> &mut Self {
    match self.next_upstream_signal().as_ref() {
      | Some(UpstreamSignal::Request) => {},
      | other => panic!("expected upstream request, got {other:?}"),
    }
    self
  }

  /// `TestPublisher.expectNoMessage()`: upstream has received no request or cancellation that
  /// has not been read yet.
  ///
  /// # Panics
  ///
  /// Panics if any upstream signal is queued.
  pub fn expect_no_upstream_message(&mut self) -> &mut Self {
    let pending = self.next_upstream_signal();
    assert!(pending.is_none(), "expected no upstream message, got {:?}", pending.0);
    self
  }

  /// `TestPublisher.expectCancellation()`: skips requests and returns the cancel cause.
  ///
  /// # Panics
  ///
  /// Panics if no `UpstreamSignal::Cancel` signal is present in the upstream log.
  pub fn expect_cancellation(&mut self) -> Option<StreamError> {
    self.run_async_inputs();
    let mut log = lock(&self.upstream_log.signals);
    while let Some(signal) = log.pop_front() {
      if let UpstreamSignal::Cancel(cause) = signal {
        return cause;
      }
    }
    panic!("expected upstream cancellation");
  }

  /// Returns `true` once upstream has been cancelled, whether or not the notice was read.
  #[must_use]
  pub fn upstream_cancelled(&self) -> bool {
    *lock(&self.upstream_log.cancelled)
  }

  /// Fires every elapsed `CancellationStrategy::AfterDelay` timer (virtual time) and returns how many
  /// deferred cancellations reached upstream.
  pub fn fire_cancellation_timers(&mut self) -> usize {
    let mut fired = 0;
    for (stage, inlet) in self.interpreter.pending_cancellation_timers() {
      fired += usize::from(self.interpreter.fire_cancellation_timer(stage, inlet));
    }
    self.interpreter.execute(EVENT_LIMIT);
    fired
  }

  /// Runs queued events until the island suspends or finishes, for graphs that end in a sink stage.
  pub fn run_until_idle(&mut self) -> &mut Self {
    while !self.interpreter.is_finished() && self.interpreter.is_suspended() {
      self.interpreter.execute(EVENT_LIMIT);
    }
    self
  }

  /// Stops the island abruptly (materializer shutdown, `GraphInterpreterShell.tryAbort`).
  ///
  /// A manual upstream is cancelled, and its failure runs through the operators, which may replace it. Then every
  /// stage stops, and a downstream probe that has not seen an end yet fails with an [`AbruptTerminationError`].
  /// A stream that has ended stays as it is.
  pub fn shutdown(&mut self) {
    self.interpreter.try_abort(StreamError::from_error(AbruptTerminationError::new("the materializer was shut down")));
  }
}
