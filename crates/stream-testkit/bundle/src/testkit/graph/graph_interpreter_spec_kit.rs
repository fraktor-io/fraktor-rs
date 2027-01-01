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

//! Single-island test harness mirroring Pekko `GraphInterpreterSpecKit` (#1886).

use std::{
  fmt,
  marker::PhantomData,
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::{drop_one_by_one::DropOneByOne, UserValue};
use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};

use super::InterpreterTestEvent;

use std::mem;

/// Adds `event` to `log`. The caller has made the event, so that no code of the user runs under the lock.
fn record(log: &Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>, event: InterpreterTestEvent) {
  log.lock().unwrap_or_else(|e| e.into_inner()).push(event);
}

struct ProbeOutHandler {
  label: String,
  log: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>,
}

impl OutHandler for ProbeOutHandler {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    record(&self.log, InterpreterTestEvent::RequestOne(self.label.clone()));
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    record(&self.log, InterpreterTestEvent::Cancel(self.label.clone(), cause));
    Ok(())
  }
}

struct ProbeInHandler<T> {
  label: String,
  log: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>,
  _marker: PhantomData<fn() -> T>,
}

impl<T: fmt::Debug + Send + 'static> InHandler for ProbeInHandler<T> {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<T>(InletId::new(0))?;
    record(&self.log, InterpreterTestEvent::OnNext(self.label.clone(), format!("{elem:?}")));
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    record(&self.log, InterpreterTestEvent::OnComplete(self.label.clone()));
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    record(&self.log, InterpreterTestEvent::OnError(self.label.clone(), error));
    Ok(())
  }
}

/// Drives a [`GraphInterpreter`] directly without an `ActorSystem` or `Materializer`
/// (`GraphInterpreterSpecKit.scala`).
pub struct GraphInterpreterSpecKit {
  interpreter: GraphInterpreter,
  events: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>,
}

impl GraphInterpreterSpecKit {
  /// Builds a kit from explicit `stages`, `connections`, and shared `events` log, then runs
  /// `init()`.
  #[must_use]
  pub fn new(
    stages: Vec<StageLogic>,
    connections: Vec<Connection>,
    events: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>,
  ) -> Self {
    let mut interpreter = GraphInterpreter::new(stages, connections);
    interpreter.init();
    Self { interpreter, events }
  }

  /// Wraps an already materialized [`GraphInterpreter`] with `events` and runs `init()`.
  #[must_use]
  pub fn from_interpreter(
    mut interpreter: GraphInterpreter,
    events: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>,
  ) -> Self {
    interpreter.init();
    Self { interpreter, events }
  }

  /// Wraps an already materialized [`GraphInterpreter`] without calling `init()` yet.
  #[must_use]
  pub fn from_uninitialized_interpreter(
    interpreter: GraphInterpreter,
    events: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>,
  ) -> Self {
    Self { interpreter, events }
  }

  /// Builds a kit without calling `init()` yet, allowing chase-limit or fuzzing configuration
  /// first.
  #[must_use]
  pub fn uninitialized(
    stages: Vec<StageLogic>,
    connections: Vec<Connection>,
    events: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>,
  ) -> Self {
    Self { interpreter: GraphInterpreter::new(stages, connections), events }
  }

  /// Builds a linear `UpstreamProbe -> middle... -> DownstreamProbe<T>` setup (`OneBoundedSetup`).
  #[must_use]
  pub fn one_bounded<T: fmt::Debug + Send + 'static>(middle: Vec<StageLogic>) -> Self {
    let events = Arc::new(Mutex::new(DropOneByOne(Vec::new())));
    let mut stages = Vec::with_capacity(middle.len() + 2);
    let mut connections = Vec::with_capacity(middle.len() + 1);
    stages.push(Self::upstream_probe("upstream", 0, events.clone()));
    for (idx, logic) in middle.into_iter().enumerate() {
      let stage_id = idx + 1;
      connections.push(Connection::new(Some((stage_id - 1, 0)), Some((stage_id, 0))));
      stages.push(logic);
    }
    let last_idx = stages.len();
    let last_conn = connections.len();
    connections.push(Connection::new(Some((last_idx - 1, 0)), Some((last_idx, 0))));
    stages.push(Self::downstream_probe::<T>("downstream", last_conn, events.clone()));
    Self::new(stages, connections, events)
  }

  /// Creates an upstream boundary probe `StageLogic` (`UpstreamProbe`).
  #[must_use]
  pub fn upstream_probe(
    label: impl Into<String>,
    out_conn: usize,
    log: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>,
  ) -> StageLogic {
    let label = label.into();
    let mut logic = StageLogic::new(vec![], vec![out_conn]);
    logic.set_label(label.clone());
    logic.set_out_handler(0, Box::new(ProbeOutHandler { label, log }));
    logic
  }

  /// Creates a downstream boundary probe `StageLogic` (`DownstreamProbe`).
  #[must_use]
  pub fn downstream_probe<T: fmt::Debug + Send + 'static>(
    label: impl Into<String>,
    in_conn: usize,
    log: Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>>,
  ) -> StageLogic {
    let label = label.into();
    let mut logic = StageLogic::new(vec![in_conn], vec![]);
    logic.set_label(label.clone());
    logic.set_in_handler(0, Box::new(ProbeInHandler::<T> { label, log, _marker: PhantomData }));
    logic
  }

  /// Overrides `ChaseLimit` before `init()`.
  #[must_use]
  pub fn with_chase_limit(mut self, limit: u32) -> Self {
    self.interpreter = self.interpreter.with_chase_limit(limit);
    self
  }

  /// Enables deterministic fuzzing mode before `init()`.
  #[must_use]
  pub fn with_fuzzing_seed(mut self, seed: u64) -> Self {
    self.interpreter = self.interpreter.with_fuzzing_seed(seed);
    self
  }

  /// Initializes the interpreter (`init()`).
  pub fn init(&mut self) {
    self.interpreter.init();
  }

  /// Pushes `elem` from upstream probe `stage_id` and runs up to `event_limit` events.
  ///
  /// # Panics
  ///
  /// Panics if `stage_id` is not active or pushing to its outlet fails.
  pub fn push_upstream<T: Send + 'static>(&mut self, stage_id: usize, elem: T, event_limit: usize) {
    let elem = UserValue::new(elem);
    self
      .interpreter
      .with_stage_context(stage_id, |cx| cx.push(OutletId::new(0), elem.into_inner()))
      .expect("upstream active")
      .expect("push ok");
    self.interpreter.execute(event_limit);
  }

  /// Completes upstream probe `stage_id` and runs up to `event_limit` events.
  pub fn complete_upstream(&mut self, stage_id: usize, event_limit: usize) {
    self.interpreter.with_stage_context(stage_id, |cx| cx.complete(OutletId::new(0)));
    self.interpreter.execute(event_limit);
  }

  /// Fails upstream probe `stage_id` and runs up to `event_limit` events.
  pub fn fail_upstream(&mut self, stage_id: usize, error: StreamError, event_limit: usize) {
    self.interpreter.with_stage_context(stage_id, |cx| cx.fail(OutletId::new(0), error));
    self.interpreter.execute(event_limit);
  }

  /// Requests one element from downstream probe `stage_id` and runs up to `event_limit` events.
  ///
  /// # Panics
  ///
  /// Panics if `stage_id` is not active or pulling from its inlet fails.
  pub fn request_downstream(&mut self, stage_id: usize, event_limit: usize) {
    self
      .interpreter
      .with_stage_context(stage_id, |cx| cx.pull(InletId::new(0)))
      .expect("downstream active")
      .expect("pull ok");
    self.interpreter.execute(event_limit);
  }

  /// Cancels downstream probe `stage_id` and runs up to `event_limit` events.
  pub fn cancel_downstream(&mut self, stage_id: usize, cause: Option<StreamError>, event_limit: usize) {
    self.interpreter.with_stage_context(stage_id, |cx| cx.cancel(InletId::new(0), cause));
    self.interpreter.execute(event_limit);
  }

  /// Executes 1 event (`step()`).
  pub fn step(&mut self) -> usize {
    self.interpreter.execute(1)
  }

  /// Executes up to `100_000` events (`stepAll()`).
  pub fn step_all(&mut self) -> usize {
    self.interpreter.execute(100_000)
  }

  /// Drains and returns all recorded events since the previous call (`lastEvents()`).
  ///
  /// The events hold errors of the user, whose drops may panic. So they stay in the guard while a test
  /// asserts on them.
  pub fn last_events(&mut self) -> DropOneByOne<Vec<InterpreterTestEvent>> {
    let mut guard = self.events.lock().unwrap_or_else(|e| e.into_inner());
    mem::take(&mut *guard)
  }

  /// Discards all buffered events (`clearEvents()`), once the log is unlocked again: the drop of an error
  /// may look at it.
  pub fn clear_events(&mut self) {
    drop(self.last_events());
  }

  /// Returns a shared handle to the event log.
  #[must_use]
  pub fn event_log(&self) -> Arc<Mutex<DropOneByOne<Vec<InterpreterTestEvent>>>> {
    self.events.clone()
  }

  /// Returns a read-only reference to the underlying [`GraphInterpreter`].
  #[must_use]
  pub const fn interpreter(&self) -> &GraphInterpreter {
    &self.interpreter
  }

  /// Returns a mutable reference to the underlying [`GraphInterpreter`].
  pub fn interpreter_mut(&mut self) -> &mut GraphInterpreter {
    &mut self.interpreter
  }
}
