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

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{FlowStage, SinkStage, SourceStage},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};

use super::{ProbeSignal, UpstreamSignal};

const EVENT_LIMIT: usize = 100_000;
const ASYNC_INPUT_LIMIT: usize = 100_000;

type Shared<T> = Arc<Mutex<T>>;

fn lock<T>(shared: &Shared<T>) -> MutexGuard<'_, T> {
  shared.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct UpstreamOutHandler<S> {
  script: Option<VecDeque<Result<S, StreamError>>>,
  log: Shared<VecDeque<UpstreamSignal>>,
  cancelled: Shared<bool>,
}

impl<S: Send + 'static> OutHandler for UpstreamOutHandler<S> {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    lock(&self.log).push_back(UpstreamSignal::Request);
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
    *lock(&self.cancelled) = true;
    lock(&self.log).push_back(UpstreamSignal::Cancel(cause));
    Ok(())
  }
}

struct DownstreamInHandler<T> {
  signals: Shared<VecDeque<ProbeSignal<T>>>,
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
  upstream_log: Shared<VecDeque<UpstreamSignal>>,
  upstream_cancelled: Shared<bool>,
  signals: Shared<VecDeque<ProbeSignal<T>>>,
  demand: Shared<u64>,
  downstream_stage: Option<usize>,
  _source: PhantomData<fn(S)>,
}

impl<S: Send + 'static, T: fmt::Debug + PartialEq + Send + 'static> LinearStreamProbe<S, T> {
  /// `TestSource.probe ~> operators ~> TestSink.probe`: upstream is driven by `send_*`.
  #[must_use]
  pub fn manual(operators: Vec<Box<dyn FlowStage>>, attributes: &Attributes) -> Self {
    Self::build(None, operators, None, attributes)
  }

  /// `Source(items) ~> operators ~> TestSink.probe`: `Err` fails the source at that position.
  #[must_use]
  pub fn scripted(
    items: Vec<Result<S, StreamError>>,
    operators: Vec<Box<dyn FlowStage>>,
    attributes: &Attributes,
  ) -> Self {
    Self::build(Some(items.into_iter().collect()), operators, None, attributes)
  }

  /// `Source(elements) ~> operators ~> TestSink.probe`.
  #[must_use]
  pub fn from_elements(elements: Vec<S>, operators: Vec<Box<dyn FlowStage>>) -> Self {
    Self::scripted(elements.into_iter().map(Ok).collect(), operators, &Attributes::none())
  }

  /// `source ~> operators ~> TestSink.probe`: the upstream is a real source stage.
  #[must_use]
  pub fn from_source_stage(
    source: Box<dyn SourceStage>,
    operators: Vec<Box<dyn FlowStage>>,
    attributes: &Attributes,
  ) -> Self {
    Self::build_with_source(Some(source), None, operators, None, attributes)
  }

  /// `source ~> operators ~> sink`: both ends are real stages; the island runs at once.
  #[must_use]
  pub fn from_source_stage_to_sink(
    source: Box<dyn SourceStage>,
    operators: Vec<Box<dyn FlowStage>>,
    sink: Box<dyn SinkStage>,
    attributes: &Attributes,
  ) -> Self {
    Self::build_with_source(Some(source), None, operators, Some(sink), attributes)
  }

  /// `TestSource.probe ~> operators ~> sink`: the downstream is a real sink stage.
  #[must_use]
  pub fn manual_to_sink(operators: Vec<Box<dyn FlowStage>>, sink: Box<dyn SinkStage>, attributes: &Attributes) -> Self {
    Self::build(None, operators, Some(sink), attributes)
  }

  /// `Source(items) ~> operators ~> sink`.
  #[must_use]
  pub fn scripted_to_sink(
    items: Vec<Result<S, StreamError>>,
    operators: Vec<Box<dyn FlowStage>>,
    sink: Box<dyn SinkStage>,
    attributes: &Attributes,
  ) -> Self {
    Self::build(Some(items.into_iter().collect()), operators, Some(sink), attributes)
  }

  fn build(
    script: Option<VecDeque<Result<S, StreamError>>>,
    operators: Vec<Box<dyn FlowStage>>,
    sink: Option<Box<dyn SinkStage>>,
    attributes: &Attributes,
  ) -> Self {
    Self::build_with_source(None, script, operators, sink, attributes)
  }

  fn build_with_source(
    source_stage: Option<Box<dyn SourceStage>>,
    script: Option<VecDeque<Result<S, StreamError>>>,
    operators: Vec<Box<dyn FlowStage>>,
    sink: Option<Box<dyn SinkStage>>,
    attributes: &Attributes,
  ) -> Self {
    let upstream_log = Arc::new(Mutex::new(VecDeque::new()));
    let upstream_cancelled = Arc::new(Mutex::new(false));
    let signals = Arc::new(Mutex::new(VecDeque::new()));
    let demand = Arc::new(Mutex::new(0));
    let mut stages = Vec::with_capacity(operators.len() + 2);
    let mut connections = Vec::with_capacity(operators.len() + 1);

    match source_stage {
      | Some(stage) => stages.push(stage.create_logic(0, attributes)),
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
            if let Some(Err(error)) = script.as_mut().and_then(VecDeque::pop_front) {
              source.set_pre_start(move |cx| {
                cx.fail(OutletId::new(0), error);
                Ok(())
              });
            }
          },
          | _ => {},
        }
        source.set_cancellation_strategy(attributes.effective_cancellation_strategy());
        source.set_out_handler(
          0,
          Box::new(UpstreamOutHandler { script, log: upstream_log.clone(), cancelled: upstream_cancelled.clone() }),
        );
        stages.push(source);
      },
    }

    for (index, operator) in operators.into_iter().enumerate() {
      let stage_id = index + 1;
      connections.push(Connection::new(Some((stage_id - 1, 0)), Some((stage_id, 0))));
      stages.push(operator.create_logic(index, index + 1, attributes));
    }
    let last_conn = connections.len();
    let last_stage = stages.len();
    connections.push(Connection::new(Some((last_stage - 1, 0)), Some((last_stage, 0))));
    let downstream_stage = match sink {
      | Some(sink) => {
        stages.push(sink.create_logic(last_conn, attributes));
        None
      },
      | None => {
        let mut probe = StageLogic::new(vec![last_conn], vec![]);
        probe.set_label("downstream");
        probe.set_cancellation_strategy(attributes.effective_cancellation_strategy());
        probe.set_in_handler(0, Box::new(DownstreamInHandler { signals: signals.clone(), demand: demand.clone() }));
        stages.push(probe);
        Some(last_stage)
      },
    };
    let mut interpreter = GraphInterpreter::new(stages, connections);
    interpreter.init();
    interpreter.execute(EVENT_LIMIT);
    Self { interpreter, upstream_log, upstream_cancelled, signals, demand, downstream_stage, _source: PhantomData }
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
    self.interpreter.with_stage_context(stage, |cx| cx.cancel(InletId::new(0), cause));
    self.interpreter.execute(EVENT_LIMIT);
    self
  }

  fn next_signal(&mut self) -> Option<ProbeSignal<T>> {
    self.run_async_inputs();
    lock(&self.signals).pop_front()
  }

  /// Runs a bounded batch of queued async inputs and returns how many handlers ran.
  /// Inputs beyond the limit stay queued for the next call or probe observation.
  pub fn run_async_inputs(&mut self) -> usize {
    self.interpreter.run_async_inputs(ASYNC_INPUT_LIMIT, EVENT_LIMIT)
  }

  /// `TestSubscriber.expectNext(element)`.
  pub fn expect_next(&mut self, expected: T) -> &mut Self {
    match self.next_signal() {
      | Some(ProbeSignal::Next(actual)) => assert_eq!(actual, expected),
      | other => panic!("expected onNext({expected:?}), got {other:?}"),
    }
    self
  }

  /// `TestSubscriber.requestNext(element)`.
  pub fn request_next(&mut self, expected: T) -> &mut Self {
    self.request(1).expect_next(expected)
  }

  /// `TestSubscriber.expectNextN(elements)`.
  pub fn expect_next_n(&mut self, expected: impl IntoIterator<Item = T>) -> &mut Self {
    for element in expected {
      self.expect_next(element);
    }
    self
  }

  /// `TestSubscriber.expectComplete()`.
  pub fn expect_complete(&mut self) -> &mut Self {
    match self.next_signal() {
      | Some(ProbeSignal::Complete) => {},
      | other => panic!("expected onComplete, got {other:?}"),
    }
    self
  }

  /// `TestSubscriber.expectError()`: returns the failure.
  pub fn expect_error(&mut self) -> StreamError {
    match self.next_signal() {
      | Some(ProbeSignal::Error(error)) => error,
      | other => panic!("expected onError, got {other:?}"),
    }
  }

  /// `TestSubscriber.expectNoMessage()`.
  pub fn expect_no_message(&mut self) -> &mut Self {
    let pending = self.next_signal();
    assert!(pending.is_none(), "expected no message, got {pending:?}");
    self
  }

  /// Drains every downstream element until a terminal signal (`Sink.seq`): `Ok(elements)` on
  /// completion, `Err` on failure.
  pub fn run_to_seq(&mut self) -> Result<Vec<T>, StreamError> {
    self.request(u64::MAX / 2);
    let mut elements = Vec::new();
    loop {
      match self.next_signal() {
        | Some(ProbeSignal::Next(element)) => elements.push(element),
        | Some(ProbeSignal::Complete) => return Ok(elements),
        | Some(ProbeSignal::Error(error)) => return Err(error),
        | None if !self.interpreter.is_finished() && self.interpreter.is_suspended() => {
          self.interpreter.execute(EVENT_LIMIT);
        },
        | None => panic!("stream neither completed nor failed after {} elements", elements.len()),
      }
    }
  }

  /// `TestPublisher.sendNext(element)` for a manual upstream.
  pub fn send_next(&mut self, element: S) -> &mut Self {
    self
      .interpreter
      .with_stage_context(0, |cx| cx.push(OutletId::new(0), element).expect("upstream has demand"))
      .expect("upstream stage is still running");
    self.interpreter.execute(EVENT_LIMIT);
    self
  }

  /// `TestPublisher.sendComplete()`.
  pub fn send_complete(&mut self) -> &mut Self {
    self
      .interpreter
      .with_stage_context(0, |cx| cx.complete(OutletId::new(0)))
      .expect("upstream stage is still running");
    self.interpreter.execute(EVENT_LIMIT);
    self
  }

  /// `TestPublisher.sendError(error)`.
  pub fn send_error(&mut self, error: StreamError) -> &mut Self {
    self
      .interpreter
      .with_stage_context(0, |cx| cx.fail(OutletId::new(0), error))
      .expect("upstream stage is still running");
    self.interpreter.execute(EVENT_LIMIT);
    self
  }

  /// `TestPublisher.expectRequest()`.
  pub fn expect_request(&mut self) -> &mut Self {
    self.run_async_inputs();
    match lock(&self.upstream_log).pop_front() {
      | Some(UpstreamSignal::Request) => {},
      | other => panic!("expected upstream request, got {other:?}"),
    }
    self
  }

  /// `TestPublisher.expectNoMessage()`: upstream has received no request or cancellation that
  /// has not been read yet.
  pub fn expect_no_upstream_message(&mut self) -> &mut Self {
    self.run_async_inputs();
    let pending = lock(&self.upstream_log).pop_front();
    assert!(pending.is_none(), "expected no upstream message, got {pending:?}");
    self
  }

  /// `TestPublisher.expectCancellation()`: skips requests and returns the cancel cause.
  pub fn expect_cancellation(&mut self) -> Option<StreamError> {
    self.run_async_inputs();
    let mut log = lock(&self.upstream_log);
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
    *lock(&self.upstream_cancelled)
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

  /// Stops the island abruptly (materializer shutdown), finalizing every stage.
  pub fn shutdown(&mut self) {
    self.interpreter.finish();
  }
}
