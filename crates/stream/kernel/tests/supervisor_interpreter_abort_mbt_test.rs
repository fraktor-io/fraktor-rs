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

//! Real-path MBT replay of `supervisor_interpreter_abort.qnt` against `GraphInterpreter`,
//! `StreamSupervisor`, `RecoverStage`, and `ActorOutputBoundary` (#1898).

extern crate fraktor_actor;

#[allow(dead_code, reason = "the actor interop tests share these helpers, and each test uses a part of them")]
mod support {
  mod test_system;

  pub(super) use test_system::TestSystem;
}

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_actor_kernel::kernel::actor::{actor_ref::ActorRef, actor_system::ActorSystem};
use fraktor_stream_kernel::kernel::{
  actor_interop::{ActorRefSource, CompletionMatcher, CompletionStrategy, FailureMatcher},
  attributes::Attributes,
  boundary::{ActorOutputBoundary, Publisher, Subscriber, Subscription},
  error::{AbruptTerminationError, StreamError},
  interpreter::{Connection, GraphInterpreter},
  operators::{recover::RecoverStage, FlowStage, OverflowStrategy},
  shape::{InletId, OutletId},
  stage::{CreateContext, InHandler, MaterializationEnv, OutHandler, StageContext, StageLogic},
  stage_actor::StreamSupervisor,
};
use serde::Deserialize;
use support::TestSystem;

const EVENT_LIMIT: usize = 100_000;
const POSITIVE_TRACES: &str = include_str!("supervisor_interpreter_abort_traces.json");
const RECOVER_SWALLOWS_TRACES: &str = include_str!("supervisor_interpreter_abort_recover_swallows_abort_traces.json");

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceStep {
  supervisor_stopped: bool,
  graph_has_actor_ref: bool,
  has_recover_stage: bool,
  interpreter_state: String,
  abort_queued: bool,
  source_post_stop_count: usize,
  recover_post_stop_count: usize,
  recover_saw_failure: bool,
  boundary_terminal: String,
  boundary_abrupt_count: usize,
  last_action: String,
}

#[derive(Debug, PartialEq, Eq)]
struct Observed {
  supervisor_stopped: bool,
  abort_queued: bool,
  source_post_stop_count: usize,
  recover_post_stop_count: usize,
  recover_saw_failure: bool,
  boundary_terminal: String,
  boundary_abrupt_count: usize,
  interpreter_finished_or_completed: bool,
}

struct RecordingSubscriber {
  terminal: Arc<Mutex<String>>,
  abrupt_count: Arc<AtomicUsize>,
}

impl Subscriber<i32> for RecordingSubscriber {
  fn on_subscribe(&self, subscription: Arc<dyn Subscription>) -> Result<(), StreamError> {
    subscription.request(1)
  }

  fn on_next(&self, _element: i32) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_error(&self, error: StreamError) -> Result<(), StreamError> {
    let mut slot = self.terminal.lock().unwrap_or_else(|p| p.into_inner());
    if error.downcast_ref::<AbruptTerminationError>().is_some() {
      *slot = String::from("Abrupt");
      self.abrupt_count.fetch_add(1, Ordering::SeqCst);
    } else {
      *slot = String::from("NormalFailure");
    }
    Ok(())
  }

  fn on_complete(&self) -> Result<(), StreamError> {
    let mut slot = self.terminal.lock().unwrap_or_else(|p| p.into_inner());
    *slot = String::from("Complete");
    Ok(())
  }
}

struct PlainSourceOut;

impl OutHandler for PlainSourceOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct BoundaryBridgeIn {
  boundary: Arc<ActorOutputBoundary<i32>>,
}

impl InHandler for BoundaryBridgeIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let elem = cx.grab::<i32>(InletId::new(0))?;
    self.boundary.offer_upstream(elem);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.boundary.complete_upstream();
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    self.boundary.fail_upstream(error);
    Ok(())
  }
}

struct Harness {
  system: ActorSystem,
  supervisor: StreamSupervisor,
  interpreter: GraphInterpreter,
  actor_ref: Option<ActorRef>,
  _boundary: Arc<ActorOutputBoundary<i32>>,
  source_post_stop: Arc<AtomicUsize>,
  recover_post_stop: Arc<AtomicUsize>,
  recover_saw_failure: Arc<AtomicBool>,
  boundary_terminal: Arc<Mutex<String>>,
  boundary_abrupt_count: Arc<AtomicUsize>,
  supervisor_stopped: bool,
  started: bool,
}

impl Harness {
  fn new(with_ref: bool, with_recover: bool) -> Self {
    let (system, supervisor) = TestSystem::start("SupervisorInterpreterAbortMbt");
    let source_post_stop = Arc::new(AtomicUsize::new(0));
    let recover_post_stop = Arc::new(AtomicUsize::new(0));
    let recover_saw_failure = Arc::new(AtomicBool::new(false));
    let boundary_terminal = Arc::new(Mutex::new(String::from("None")));
    let boundary_abrupt_count = Arc::new(AtomicUsize::new(0));

    let (mut source, actor_ref) = if with_ref {
      let ok = CompletionMatcher::new(|m| (m == "ok").then_some(CompletionStrategy::Immediately));
      let (logic, reference) = ActorRefSource::<i32>::new(ok, FailureMatcher::empty(), 4, OverflowStrategy::Fail)
        .try_create_logic(0, &Attributes::none(), &supervisor)
        .expect("register actor ref source");
      (logic, Some(reference))
    } else {
      let mut logic = StageLogic::new(vec![], vec![0]);
      logic.set_label("plainSource");
      logic.set_out_handler(0, Box::new(PlainSourceOut));
      (logic, None)
    };
    let sps = source_post_stop.clone();
    source.set_post_stop(move || {
      sps.fetch_add(1, Ordering::SeqCst);
    });

    let boundary = ActorOutputBoundary::<i32>::new();
    boundary
      .subscribe(Arc::new(RecordingSubscriber {
        terminal: boundary_terminal.clone(),
        abrupt_count: boundary_abrupt_count.clone(),
      }))
      .expect("subscribe");

    let (stages, connections) = if with_recover {
      let saw = recover_saw_failure.clone();
      let env = MaterializationEnv::empty();
      let attrs = Attributes::none();
      let cx = CreateContext::new(&attrs, &env);
      let (mut recover, _) = RecoverStage::new(move |_| {
        saw.store(true, Ordering::SeqCst);
        Some(999_i32)
      })
      .create_logic_and_materialized_value(0, 1, &cx)
      .expect("recover logic");
      let rps = recover_post_stop.clone();
      recover.set_post_stop(move || {
        rps.fetch_add(1, Ordering::SeqCst);
      });
      let mut sink = StageLogic::new(vec![1], vec![]);
      sink.set_label("outputBoundary");
      sink.set_in_handler(0, Box::new(BoundaryBridgeIn { boundary: boundary.clone() }));
      (
        vec![source, recover, sink],
        vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
      )
    } else {
      let mut sink = StageLogic::new(vec![0], vec![]);
      sink.set_label("outputBoundary");
      sink.set_in_handler(0, Box::new(BoundaryBridgeIn { boundary: boundary.clone() }));
      (vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))])
    };

    let mut interpreter = GraphInterpreter::new(stages, connections).with_supervisor(supervisor.clone());
    interpreter.attach_output_boundary(&boundary);

    Self {
      system,
      supervisor,
      interpreter,
      actor_ref,
      _boundary: boundary,
      source_post_stop,
      recover_post_stop,
      recover_saw_failure,
      boundary_terminal,
      boundary_abrupt_count,
      supervisor_stopped: false,
      started: false,
    }
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "initWith" => {},
      | "startInterpreter" => {
        self.interpreter.init();
        self.interpreter.execute(EVENT_LIMIT);
        let sink_idx = if self.interpreter.stage(1).label() == "outputBoundary" { 1 } else { 2 };
        self.interpreter.with_stage_context(sink_idx, |cx| {
          if !cx.has_been_pulled(InletId::new(0)) && !cx.is_closed_in(InletId::new(0)) {
            cx.pull(InletId::new(0)).expect("pull");
          }
        });
        self.interpreter.execute(EVENT_LIMIT);
        self.started = true;
      },
      | "stopSupervisor" => {
        self.system.stop(self.supervisor.actor_ref());
        self.system.run_until_idle();
        self.supervisor_stopped = true;
      },
      | "deliverAbort" => {
        let _ = self.interpreter.run_async_inputs(usize::MAX, EVENT_LIMIT);
        let _ = self.interpreter.execute(EVENT_LIMIT);
      },
      | "completeNormally" => {
        if let Some(actor) = &self.actor_ref {
          actor.tell("ok", actor.no_sender());
          self.system.run_until_idle();
          let _ = self.interpreter.run_async_inputs(usize::MAX, EVENT_LIMIT);
          let _ = self.interpreter.execute(EVENT_LIMIT);
        } else {
          self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
          let _ = self.interpreter.execute(EVENT_LIMIT);
        }
      },
      | other => panic!("unsupported action in trace: {other}"),
    }
  }

  fn observe(&self) -> Observed {
    Observed {
      supervisor_stopped: self.supervisor_stopped,
      abort_queued: !self.interpreter.async_inputs().is_empty(),
      source_post_stop_count: self.source_post_stop.load(Ordering::SeqCst),
      recover_post_stop_count: self.recover_post_stop.load(Ordering::SeqCst),
      recover_saw_failure: self.recover_saw_failure.load(Ordering::SeqCst),
      boundary_terminal: self.boundary_terminal.lock().unwrap_or_else(|p| p.into_inner()).clone(),
      boundary_abrupt_count: self.boundary_abrupt_count.load(Ordering::SeqCst),
      interpreter_finished_or_completed: self.interpreter.is_finished() || self.interpreter.is_completed(),
    }
  }
}

fn expected_from_step(step: &TraceStep) -> Observed {
  Observed {
    supervisor_stopped: step.supervisor_stopped,
    abort_queued: step.abort_queued,
    source_post_stop_count: step.source_post_stop_count,
    recover_post_stop_count: step.recover_post_stop_count,
    recover_saw_failure: step.recover_saw_failure,
    boundary_terminal: step.boundary_terminal.clone(),
    boundary_abrupt_count: step.boundary_abrupt_count,
    interpreter_finished_or_completed: step.interpreter_state == "Completed" || step.interpreter_state == "Finished",
  }
}

fn replay_run(steps: &[TraceStep]) -> Result<(), (usize, Observed, Observed)> {
  assert!(!steps.is_empty());
  let first = &steps[0];
  let mut harness = Harness::new(first.graph_has_actor_ref, first.has_recover_stage);
  for (idx, step) in steps.iter().enumerate() {
    if idx > 0 {
      // Skip trailing assertion-only step whose last_action repeats the previous action.
      let prev = &steps[idx - 1];
      let is_assert_tail = idx + 1 == steps.len() && step.last_action == prev.last_action;
      if !is_assert_tail {
        harness.apply(&step.last_action);
      }
    }
    let actual = harness.observe();
    let expected = expected_from_step(step);
    if actual != expected {
      return Err((idx, expected, actual));
    }
  }
  Ok(())
}

#[test]
fn supervisor_interpreter_abort_traces_replay_on_real_interpreter() {
  let runs: BTreeMap<String, Vec<TraceStep>> =
    serde_json::from_str(POSITIVE_TRACES).expect("parse positive supervisor_interpreter_abort traces");
  assert_eq!(runs.len(), 4);
  for (name, steps) in &runs {
    if let Err((step, expected, actual)) = replay_run(steps) {
      panic!("run {name} diverged at step {step}:\n  expected: {expected:?}\n  actual:   {actual:?}");
    }
  }
}

#[test]
fn supervisor_interpreter_abort_rejects_recover_swallowing_abort_mutant() {
  let runs: BTreeMap<String, Vec<TraceStep>> =
    serde_json::from_str(RECOVER_SWALLOWS_TRACES).expect("parse mutant traces");
  let steps = runs.get("supervisorStopWithRecoverAbortsBoundaryTest").expect("required mutant run present");
  let (step, expected, actual) = replay_run(steps).expect_err("mutant must diverge from real interpreter");
  assert_eq!(step, 3, "must diverge at deliverAbort step");
  assert_eq!(expected.boundary_terminal, "Complete");
  assert!(expected.recover_saw_failure);
  assert_eq!(actual.boundary_terminal, "Abrupt");
  assert!(!actual.recover_saw_failure);
  assert_eq!(actual.boundary_abrupt_count, 1);
}
