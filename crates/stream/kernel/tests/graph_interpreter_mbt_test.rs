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

//! Replays Quint at the public call boundaries of `GraphInterpreter`.

extern crate fraktor_actor;

mod support {
  mod stream_mbt;

  pub(super) use stream_mbt::{load, mismatch};
}

use std::sync::{
  atomic::{AtomicUsize, Ordering},
  Arc, Mutex,
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::{InletId, OutletId},
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use serde::Deserialize;
use support::{load, mismatch};

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Action {
  CreateGraph,
  CreateChasedTerminalGraph,
  CreateFailingHandlerGraph,
  CreateFailingPreStartGraph,
  CreateFailingPostStopGraph,
  StartGraph,
  StartWithPreStartFailure,
  QueuePull,
  ExecutePull,
  ExecuteElement,
  ExecutePullAndChasedElement,
  ExecuteCompletion,
  ExecuteFailingPush,
  ExecuteCancellation,
  ExecuteFailure,
  ExecutePullWithPostStopError,
  FinishGraph,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
struct Snapshot {
  state: State,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct State {
  lifecycle: Vec<String>,
  source_pulls: usize,
  received: Vec<i32>,
  completed_signals: usize,
  failed_signals: usize,
  cancellations: usize,
  last_executed: usize,
  suspended: bool,
  completed: bool,
  finished: bool,
  source_released: bool,
  sink_released: bool,
  pending_payload: bool,
  payload_drops: usize,
  post_stop_error_seen: bool,
}

#[derive(Clone, Copy, Eq, PartialEq)]
enum Scenario {
  Ordinary,
  ChasedTerminal,
  HandlerFailure,
  PreStartFailure,
  PostStopFailure,
}

#[derive(Default)]
struct Callbacks {
  lifecycle: Vec<String>,
  source_pulls: usize,
  received: Vec<i32>,
  completed_signals: usize,
  failed_signals: usize,
  cancellations: usize,
}

struct Element {
  value: i32,
  drops: Arc<AtomicUsize>,
}

impl Drop for Element {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
  }
}

struct Source {
  completes_after_push: bool,
  callbacks: Arc<Mutex<Callbacks>>,
  drops: Arc<AtomicUsize>,
}

impl OutHandler for Source {
  fn on_pull(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.callbacks.lock().unwrap().source_pulls += 1;
    let outlet = OutletId::new(0);
    cx.push(outlet, Element { value: 7, drops: self.drops.clone() })
      .map_err(|error| StreamError::from_message(format!("source push failed: {error:?}")))?;
    if self.completes_after_push {
      cx.complete(outlet);
    }
    Ok(())
  }

  fn on_downstream_finish(
    &mut self,
    _cx: &mut StageContext<'_>,
    cause: Option<StreamError>,
  ) -> Result<(), StreamError> {
    assert!(cause.is_some(), "the failing sink must cancel with its error");
    self.callbacks.lock().unwrap().cancellations += 1;
    Ok(())
  }
}

struct Sink {
  fails_on_push: bool,
  callbacks: Arc<Mutex<Callbacks>>,
}

impl InHandler for Sink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element = cx.grab::<Element>(InletId::new(0))?;
    self.callbacks.lock().unwrap().received.push(element.value);
    if self.fails_on_push {
      Err(StreamError::from_message("sink onPush failed"))
    } else {
      Ok(())
    }
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.callbacks.lock().unwrap().completed_signals += 1;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.callbacks.lock().unwrap().failed_signals += 1;
    Ok(())
  }
}

fn configure_lifecycle(stage: &mut StageLogic, callbacks: &Arc<Mutex<Callbacks>>, source: bool, scenario: Scenario) {
  let start_callbacks = callbacks.clone();
  stage.set_pre_start(move |_| {
    let event = if source { "startSource" } else { "startSink" };
    start_callbacks.lock().unwrap().lifecycle.push(event.into());
    if source && scenario == Scenario::PreStartFailure {
      Err(StreamError::from_message("source preStart failed"))
    } else {
      Ok(())
    }
  });
  let stop_callbacks = callbacks.clone();
  stage.set_post_stop_fallible(move || {
    let event = if source { "stopSource" } else { "stopSink" };
    stop_callbacks.lock().unwrap().lifecycle.push(event.into());
    if source && scenario == Scenario::PostStopFailure {
      Err(StreamError::from_message("source postStop failed"))
    } else {
      Ok(())
    }
  });
}

struct Harness {
  interpreter: GraphInterpreter,
  callbacks: Arc<Mutex<Callbacks>>,
  drops: Arc<AtomicUsize>,
  last_executed: usize,
}

impl Harness {
  fn new(scenario: Scenario) -> Self {
    let callbacks = Arc::new(Mutex::new(Callbacks::default()));
    let drops = Arc::new(AtomicUsize::new(0));
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(
      0,
      Box::new(Source {
        completes_after_push: matches!(scenario, Scenario::ChasedTerminal | Scenario::PostStopFailure),
        callbacks: callbacks.clone(),
        drops: drops.clone(),
      }),
    );
    configure_lifecycle(&mut source, &callbacks, true, scenario);
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(
      0,
      Box::new(Sink { fails_on_push: scenario == Scenario::HandlerFailure, callbacks: callbacks.clone() }),
    );
    configure_lifecycle(&mut sink, &callbacks, false, scenario);
    let interpreter = GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    Self { interpreter, callbacks, drops, last_executed: 0 }
  }

  fn apply(&mut self, action: Action) -> Snapshot {
    match action {
      | Action::CreateGraph => *self = Self::new(Scenario::Ordinary),
      | Action::CreateChasedTerminalGraph => *self = Self::new(Scenario::ChasedTerminal),
      | Action::CreateFailingHandlerGraph => *self = Self::new(Scenario::HandlerFailure),
      | Action::CreateFailingPreStartGraph => *self = Self::new(Scenario::PreStartFailure),
      | Action::CreateFailingPostStopGraph => *self = Self::new(Scenario::PostStopFailure),
      | Action::StartGraph | Action::StartWithPreStartFailure => self.interpreter.init(),
      | Action::QueuePull => {
        self
          .interpreter
          .with_stage_context(1, |cx| cx.pull(InletId::new(0)))
          .expect("sink is running")
          .expect("queue pull");
      },
      | Action::ExecutePullAndChasedElement => self.last_executed = self.interpreter.execute(2),
      | Action::ExecutePull
      | Action::ExecuteElement
      | Action::ExecuteCompletion
      | Action::ExecuteFailingPush
      | Action::ExecuteCancellation
      | Action::ExecuteFailure
      | Action::ExecutePullWithPostStopError => self.last_executed = self.interpreter.execute(1),
      | Action::FinishGraph => self.interpreter.finish(),
    }
    self.observe()
  }

  fn observe(&self) -> Snapshot {
    let active = self.interpreter.active_stage();
    assert!(active.is_none_or(|id| !self.interpreter.stage(id).is_finalized()), "stage {active:?} was released");
    let conn = self.interpreter.connection(0);
    let source = self.interpreter.stage(0);
    let sink = self.interpreter.stage(1);
    let callbacks = self.callbacks.lock().unwrap();
    Snapshot {
      state: State {
        lifecycle: callbacks.lifecycle.clone(),
        source_pulls: callbacks.source_pulls,
        received: callbacks.received.clone(),
        completed_signals: callbacks.completed_signals,
        failed_signals: callbacks.failed_signals,
        cancellations: callbacks.cancellations,
        last_executed: self.last_executed,
        suspended: self.interpreter.is_suspended(),
        completed: self.interpreter.is_completed(),
        finished: self.interpreter.is_finished(),
        source_released: conn.out_owner().is_none() && !source.has_out_handler(0),
        sink_released: conn.in_owner().is_none() && !sink.has_in_handler(0),
        pending_payload: conn.has_any_payload(),
        payload_drops: self.drops.load(Ordering::SeqCst),
        post_stop_error_seen: source.post_stop_error_seen(),
      },
    }
  }
}

#[test]
fn graph_interpreter_runs_replay() {
  for (run, rows) in load(include_str!("graph_interpreter_traces.json")) {
    let mut harness = Harness::new(Scenario::Ordinary);
    assert_eq!(mismatch(&rows, |action| harness.apply(action)), None, "{run}");
  }
}

#[test]
fn graph_interpreter_rejects_broken_modes() {
  let traces = load(include_str!("graph_interpreter_lose_terminal_traces.json"));
  let rows = &traces["chasedTerminalReenqueuesReplayTest"];
  let mut harness = Harness::new(Scenario::Ordinary);
  let diff = mismatch(rows, |action| harness.apply(action)).expect("a lost terminal signal must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.state.completed_signals), (4, Action::ExecuteCompletion, 1));
  assert_eq!(diff.expected.state, State { completed_signals: 0, ..diff.actual.state });

  let traces = load(include_str!("graph_interpreter_skip_queued_drop_traces.json"));
  let rows = &traces["postStopFailureAndFinishReplayTest"];
  let mut harness = Harness::new(Scenario::Ordinary);
  let diff = mismatch(rows, |action| harness.apply(action)).expect("retaining an undelivered payload must diverge");
  assert_eq!((diff.step, diff.action, diff.actual.state.payload_drops), (4, Action::FinishGraph, 1));
  assert_eq!(diff.expected.state, State { payload_drops: 0, ..diff.actual.state });
}
