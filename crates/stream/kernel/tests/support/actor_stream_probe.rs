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

//! One interpreter with a supervisor, running an actor interop stage between a manual upstream
//! and a downstream probe (`TestSource.probe` / `TestSink.probe`).

use std::{
  collections::VecDeque,
  fmt,
  marker::PhantomData,
  sync::{Arc, Mutex, MutexGuard},
  thread,
  time::{Duration, Instant},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  operators::{FlowStage, SinkStage},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
  traversal::NotUsed,
};

use super::TestTime;

const EVENT_LIMIT: usize = 100_000;

/// A downstream or upstream signal in arrival order.
#[derive(Debug)]
pub(crate) enum Signal<T> {
  Next(T),
  Complete,
  Error(StreamError),
  Request,
  Cancel,
}

type Shared<T> = Arc<Mutex<T>>;

fn lock<T>(shared: &Shared<T>) -> MutexGuard<'_, T> {
  shared.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

struct ProbeUpstream {
  log: Shared<VecDeque<Signal<()>>>,
}

impl OutHandler for ProbeUpstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    lock(&self.log).push_back(Signal::Request);
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    _cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    lock(&self.log).push_back(Signal::Cancel);
    Ok(())
  }
}

struct ProbeDownstream<T> {
  signals: Shared<VecDeque<Signal<T>>>,
  demand: Shared<u64>,
}

impl<T: Send + 'static> InHandler for ProbeDownstream<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<T>(InletId::new(0))?;
    lock(&self.signals).push_back(Signal::Next(element));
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
    lock(&self.signals).push_back(Signal::Complete);
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    lock(&self.signals).push_back(Signal::Error(error));
    Ok(())
  }
}

/// `stage ~> TestSink.probe` or `TestSource.probe ~> sink` on one interpreter whose stage actors
/// and async callbacks are pumped by every expectation.
pub(crate) struct ActorStreamProbe<S, T> {
  interpreter: GraphInterpreter,
  supervisor: StreamSupervisor,
  downstream_stage: usize,
  upstream: Shared<VecDeque<Signal<()>>>,
  signals: Shared<VecDeque<Signal<T>>>,
  demand: Shared<u64>,
  _upstream: PhantomData<fn(S)>,
}

impl<S: Send + 'static, T: fmt::Debug + PartialEq + Send + 'static> ActorStreamProbe<S, T> {
  /// `source ~> TestSink.probe`: `build` creates the source logic on outlet connection 0.
  pub(crate) fn source(supervisor: &StreamSupervisor, build: impl FnOnce(usize) -> StageLogic) -> Self {
    let source = build(0);
    let signals = Arc::new(Mutex::new(VecDeque::new()));
    let demand = Arc::new(Mutex::new(0));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_label("downstream");
    sink.set_in_handler(0, Box::new(ProbeDownstream { signals: signals.clone(), demand: demand.clone() }));
    let abort_signals = signals.clone();
    sink.set_boundary_abort(move |error| {
      lock(&abort_signals).push_back(Signal::Error(error));
      Ok(())
    });
    Self::run(vec![source, sink], supervisor, Arc::new(Mutex::new(VecDeque::new())), signals, demand)
  }

  /// `TestSource.probe ~> sink`.
  pub(crate) fn sink(
    supervisor: &StreamSupervisor,
    sink: Box<dyn SinkStage<Mat = NotUsed>>,
    attributes: &Attributes,
  ) -> Self {
    let upstream = Arc::new(Mutex::new(VecDeque::new()));
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_label("upstream");
    source.set_out_handler(0, Box::new(ProbeUpstream { log: upstream.clone() }));
    let env = MaterializationEnv::empty().with_supervisor(supervisor.clone());
    let (logic, _) = sink.create_logic_and_materialized_value(0, &CreateContext::new(attributes, &env)).unwrap();
    Self::run(vec![source, logic], supervisor, upstream, Arc::new(Mutex::new(VecDeque::new())), Arc::new(Mutex::new(0)))
  }

  /// `TestSource.probe ~> flow ~> TestSink.probe`.
  pub(crate) fn flow(
    supervisor: &StreamSupervisor,
    flow: Box<dyn FlowStage<Mat = NotUsed>>,
    attributes: &Attributes,
  ) -> Self {
    let upstream = Arc::new(Mutex::new(VecDeque::new()));
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_label("upstream");
    source.set_out_handler(0, Box::new(ProbeUpstream { log: upstream.clone() }));
    let env = MaterializationEnv::empty().with_supervisor(supervisor.clone());
    let (logic, _) = flow.create_logic_and_materialized_value(0, 1, &CreateContext::new(attributes, &env)).unwrap();
    let signals = Arc::new(Mutex::new(VecDeque::new()));
    let demand = Arc::new(Mutex::new(0));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_label("downstream");
    sink.set_in_handler(0, Box::new(ProbeDownstream { signals: signals.clone(), demand: demand.clone() }));
    let abort_signals = signals.clone();
    sink.set_boundary_abort(move |error| {
      lock(&abort_signals).push_back(Signal::Error(error));
      Ok(())
    });
    let mut interpreter = GraphInterpreter::new(
      vec![source, logic, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    )
    .with_supervisor(supervisor.clone());
    interpreter.init();
    interpreter.execute(EVENT_LIMIT);
    let mut probe = Self {
      interpreter,
      supervisor: supervisor.clone(),
      downstream_stage: 2,
      upstream,
      signals,
      demand,
      _upstream: PhantomData,
    };
    probe.pump();
    probe
  }

  fn run(
    stages: Vec<StageLogic>,
    supervisor: &StreamSupervisor,
    upstream: Shared<VecDeque<Signal<()>>>,
    signals: Shared<VecDeque<Signal<T>>>,
    demand: Shared<u64>,
  ) -> Self {
    let mut interpreter = GraphInterpreter::new(stages, vec![Connection::new(Some((0, 0)), Some((1, 0)))])
      .with_supervisor(supervisor.clone());
    interpreter.init();
    interpreter.execute(EVENT_LIMIT);
    let mut probe = Self {
      interpreter,
      supervisor: supervisor.clone(),
      downstream_stage: 1,
      upstream,
      signals,
      demand,
      _upstream: PhantomData,
    };
    probe.pump();
    probe
  }

  pub(crate) fn interpreter(&self) -> &GraphInterpreter {
    &self.interpreter
  }

  /// Drives the actor system, then runs every queued async input and the interpreter work it caused.
  pub(crate) fn pump(&mut self) {
    loop {
      self.supervisor.system().run_until_idle();
      let ran = self.interpreter.run_async_inputs(usize::MAX, EVENT_LIMIT);
      let executed = self.interpreter.execute(EVENT_LIMIT);
      if ran == 0 && executed == 0 {
        break;
      }
    }
  }

  pub(crate) fn request(&mut self, n: u64) -> &mut Self {
    self.pump();
    *lock(&self.demand) += n;
    self.interpreter.with_stage_context(self.downstream_stage, |cx| {
      let inlet = InletId::new(0);
      if !cx.has_been_pulled(inlet) && !cx.is_closed_in(inlet) {
        cx.pull(inlet).expect("downstream pull");
      }
    });
    self.pump();
    self
  }

  pub(crate) fn cancel(&mut self) -> &mut Self {
    self.pump();
    self.interpreter.with_stage_context(self.downstream_stage, |cx| cx.cancel(InletId::new(0), None));
    self.pump();
    self
  }

  fn next_signal(&mut self, within: Duration) -> Option<Signal<T>> {
    let deadline = Instant::now() + within;
    loop {
      self.pump();
      if let Some(signal) = lock(&self.signals).pop_front() {
        return Some(signal);
      }
      if Instant::now() >= deadline {
        return None;
      }
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
  }

  pub(crate) fn expect_next(&mut self, expected: T) -> &mut Self {
    match self.next_signal(TestTime::dilated(Duration::from_secs(3))) {
      | Some(Signal::Next(actual)) => assert_eq!(actual, expected),
      | other => panic!("expected onNext({expected:?}), got {other:?}"),
    }
    self
  }

  /// `expectNextOrError`: `Ok(element)` or `Err(error)`.
  pub(crate) fn expect_next_or_error(&mut self) -> Result<T, StreamError> {
    match self.next_signal(TestTime::dilated(Duration::from_secs(3))) {
      | Some(Signal::Next(actual)) => Ok(actual),
      | Some(Signal::Error(error)) => Err(error),
      | other => panic!("expected onNext or onError, got {other:?}"),
    }
  }

  pub(crate) fn expect_complete(&mut self) -> &mut Self {
    match self.next_signal(TestTime::dilated(Duration::from_secs(3))) {
      | Some(Signal::Complete) => {},
      | other => panic!("expected onComplete, got {other:?}"),
    }
    self
  }

  pub(crate) fn expect_error(&mut self) -> StreamError {
    match self.next_signal(TestTime::dilated(Duration::from_secs(3))) {
      | Some(Signal::Error(error)) => error,
      | other => panic!("expected onError, got {other:?}"),
    }
  }

  pub(crate) fn expect_no_message(&mut self, within: Duration) -> &mut Self {
    if let Some(signal) = self.next_signal(within) {
      panic!("expected no message, got {signal:?}");
    }
    self
  }

  pub(crate) fn send_next(&mut self, element: S) -> &mut Self {
    self
      .interpreter
      .with_stage_context(0, |cx| cx.push(OutletId::new(0), element).expect("upstream has demand"))
      .expect("upstream stage is still running");
    self.pump();
    self
  }

  pub(crate) fn send_complete(&mut self) -> &mut Self {
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
    self.pump();
    self
  }

  pub(crate) fn send_error(&mut self, error: StreamError) -> &mut Self {
    self.interpreter.with_stage_context(0, |cx| cx.fail(OutletId::new(0), error));
    self.pump();
    self
  }

  /// Waits until upstream has been asked for one more element (`TestPublisher.expectRequest`).
  pub(crate) fn expect_request(&mut self) -> &mut Self {
    let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
    loop {
      self.pump();
      let next = lock(&self.upstream).pop_front();
      match next {
        | Some(Signal::Request) => return self,
        | Some(other) => panic!("expected upstream request, got {other:?}"),
        | None if Instant::now() >= deadline => panic!("timeout waiting for an upstream request"),
        | None => thread::sleep(TestTime::dilated(Duration::from_millis(1))),
      }
    }
  }

  /// Takes a pending upstream request without waiting; `false` when there is none.
  pub(crate) fn try_request(&mut self) -> bool {
    self.pump();
    let next = lock(&self.upstream).pop_front();
    match next {
      | Some(Signal::Request) => true,
      | Some(other) => panic!("expected upstream request, got {other:?}"),
      | None => false,
    }
  }

  /// Waits for upstream cancellation (`TestPublisher.expectCancellation`), skipping requests.
  pub(crate) fn expect_cancellation(&mut self) -> &mut Self {
    let deadline = Instant::now() + TestTime::dilated(Duration::from_secs(3));
    loop {
      self.pump();
      let next = lock(&self.upstream).pop_front();
      match next {
        | Some(Signal::Cancel) => return self,
        | Some(_) => {},
        | None if Instant::now() >= deadline => panic!("timeout waiting for upstream cancellation"),
        | None => thread::sleep(TestTime::dilated(Duration::from_millis(1))),
      }
    }
  }

  /// Pumps until `done` holds or the dilated `within` passes.
  pub(crate) fn pump_until(&mut self, within: Duration, mut done: impl FnMut(&GraphInterpreter) -> bool) -> bool {
    let deadline = Instant::now() + TestTime::dilated(within);
    loop {
      self.pump();
      if done(&self.interpreter) {
        return true;
      }
      if Instant::now() >= deadline {
        return false;
      }
      thread::sleep(TestTime::dilated(Duration::from_millis(1)));
    }
  }

  /// Stops the island abruptly (materializer shutdown), finalizing every stage.
  pub(crate) fn shutdown(&mut self) {
    self.interpreter.finish();
  }
}
