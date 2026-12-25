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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/async_callback_lifecycle_contract.qnt`
//! (`handlerFailureFailsFeedbackAndStageTest`, `stopWithQueuedInputsTest`) against an
//! `AsyncCallback` of a stage on `GraphInterpreter`.
//!
//! Each spec input is one `invoke_with_feedback` whose payload invokes the callback again from its
//! `Drop` unless the handler ran it. `runOk` and `runFails` run one queued input, the latter with a
//! handler that panics; `stopWithQueued` completes the stage while inputs are queued.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  panic,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
  },
};

use fraktor_stream_kernel::kernel::{
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  stage::{
    callback::{AsyncCallback, AsyncFeedback},
    InHandler, OutHandler, StageContext, StageLogic,
  },
};
use fraktor_stream_kernel_domain::async_slots::AsyncCallbackPhase;
use serde::Deserialize;

const EVENT_LIMIT: usize = 1_000;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TraceRow {
  action: String,
  phase: u8,
  invoked: usize,
  queued: usize,
  pending: usize,
  done: usize,
  failed: usize,
  handler_runs: usize,
  ran_after_stop: bool,
  stage_failed: bool,
  reentries_rejected: usize,
  reentry_accepted: bool,
}

#[derive(Default)]
struct Observed {
  handler_runs: AtomicUsize,
  ran_after_stop: AtomicBool,
  stopped: AtomicBool,
  fail_next: AtomicBool,
  reentries_rejected: AtomicUsize,
  reentry_accepted: AtomicBool,
}

type Slot = Arc<Mutex<Option<AsyncCallback<Payload>>>>;

/// A spec input. Unless the handler disarms it, its `Drop` invokes the callback once more.
struct Payload {
  reenter: Option<(Slot, Arc<Observed>)>,
}

impl Drop for Payload {
  fn drop(&mut self) {
    let Some((slot, observed)) = self.reenter.take() else {
      return;
    };
    let callback = slot.lock().expect("slot").clone();
    if let Some(callback) = callback {
      match callback.invoke_with_feedback(Payload { reenter: None }).value() {
        | Some(Err(_)) => {
          observed.reentries_rejected.fetch_add(1, Ordering::SeqCst);
        },
        | _ => observed.reentry_accepted.store(true, Ordering::SeqCst),
      }
    }
  }
}

struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Sink(Arc<AtomicBool>);

impl InHandler for Sink {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.0.store(true, Ordering::SeqCst);
    Ok(())
  }
}

struct Harness {
  interpreter: GraphInterpreter,
  callback: AsyncCallback<Payload>,
  slot: Slot,
  observed: Arc<Observed>,
  stage_failed: Arc<AtomicBool>,
  feedbacks: Vec<AsyncFeedback>,
}

impl Harness {
  fn new() -> Self {
    let observed = Arc::new(Observed::default());
    let seen = observed.clone();
    let mut source = StageLogic::new(vec![], vec![0]);
    let callback = source.async_callback(move |_cx: &mut StageContext<'_>, mut payload: Payload| {
      payload.reenter = None;
      seen.handler_runs.fetch_add(1, Ordering::SeqCst);
      if seen.stopped.load(Ordering::SeqCst) {
        seen.ran_after_stop.store(true, Ordering::SeqCst);
      }
      assert!(!seen.fail_next.swap(false, Ordering::SeqCst), "the handler failed");
      Ok(())
    });
    source.set_out_handler(0, Box::new(Silent));
    let stage_failed = Arc::new(AtomicBool::new(false));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(0, Box::new(Sink(stage_failed.clone())));
    let mut interpreter = GraphInterpreter::new(vec![source, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    interpreter.init();
    interpreter.execute(EVENT_LIMIT);
    let slot = Arc::new(Mutex::new(Some(callback.clone())));
    Self { interpreter, callback, slot, observed, stage_failed, feedbacks: Vec::new() }
  }

  /// `invokeWithFeedback`: a queued input whose payload re-enters the callback if it never runs.
  fn invoke(&mut self) {
    let payload = Payload { reenter: Some((self.slot.clone(), self.observed.clone())) };
    self.feedbacks.push(self.callback.invoke_with_feedback(payload));
  }

  /// `invokeAfterStop`: the stopped callback refuses the input at once.
  fn invoke_after_stop(&mut self) {
    self.feedbacks.push(self.callback.invoke_with_feedback(Payload { reenter: None }));
  }

  fn run_one(&mut self, fails: bool) {
    self.observed.fail_next.store(fails, Ordering::SeqCst);
    assert_eq!(self.interpreter.run_async_inputs(1, EVENT_LIMIT), 1, "one queued input ran");
    if fails {
      self.observed.stopped.store(true, Ordering::SeqCst);
    }
  }

  fn stop(&mut self) {
    self.interpreter.invoke_stage_callback(0, |cx| {
      cx.complete_stage();
      Ok(())
    });
    self.interpreter.execute(EVENT_LIMIT);
    self.observed.stopped.store(true, Ordering::SeqCst);
  }

  fn count(&self, pick: impl Fn(&Option<Result<(), StreamError>>) -> bool) -> usize {
    self.feedbacks.iter().filter(|feedback| pick(&feedback.value())).count()
  }
}

fn replay_run(run_name: &str, rows: &[TraceRow]) {
  let mut h = Harness::new();
  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" => {},
      | "invokeWithFeedback" => h.invoke(),
      | "invokeAfterStop" => h.invoke_after_stop(),
      | "runOk" => h.run_one(false),
      | "runFails" => h.run_one(true),
      | "stopWithQueued" => h.stop(),
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }
    let at = format!("{run_name} step {idx} ({})", row.action);
    let expected_phase = match row.phase {
      | 0 => AsyncCallbackPhase::Running,
      | 1 => AsyncCallbackPhase::Stopped,
      | other => panic!("{at} unknown phase {other}"),
    };
    assert_eq!(h.callback.phase(), expected_phase, "{at} phase");
    assert_eq!(h.feedbacks.len(), row.invoked, "{at} invoked");
    assert_eq!(h.interpreter.async_inputs().len(), row.queued, "{at} queued");
    assert_eq!(h.count(Option::is_none), row.pending, "{at} pending");
    assert_eq!(h.count(|value| matches!(value, Some(Ok(())))), row.done, "{at} done");
    assert_eq!(h.count(|value| matches!(value, Some(Err(_)))), row.failed, "{at} failed");
    assert_eq!(h.observed.handler_runs.load(Ordering::SeqCst), row.handler_runs, "{at} handlerRuns");
    assert_eq!(h.observed.ran_after_stop.load(Ordering::SeqCst), row.ran_after_stop, "{at} ranAfterStop");
    assert_eq!(h.stage_failed.load(Ordering::SeqCst), row.stage_failed, "{at} stageFailed");
    assert_eq!(h.observed.reentries_rejected.load(Ordering::SeqCst), row.reentries_rejected, "{at} reentriesRejected");
    assert_eq!(h.observed.reentry_accepted.load(Ordering::SeqCst), row.reentry_accepted, "{at} reentryAccepted");
  }
}

fn traces(source: &str, name: &str) -> BTreeMap<String, Vec<TraceRow>> {
  serde_json::from_str(source).unwrap_or_else(|error| panic!("decode {name}: {error}"))
}

#[test]
fn async_callback_lifecycle_runs_replay_on_interpreter() {
  let traces = traces(include_str!("async_callback_lifecycle_traces.json"), "async_callback_lifecycle_traces.json");
  assert_eq!(traces.len(), 2);
  for (run_name, rows) in &traces {
    replay_run(run_name, rows);
  }
}

/// Replays the single run of a mutant fixture and returns the message of the step the real
/// system disagrees with.
fn rejection(source: &str, name: &str) -> String {
  let mutant = traces(source, name);
  let (run_name, rows) = mutant.iter().next().expect("one mutant run");
  let payload = panic::catch_unwind(|| replay_run(run_name, rows)).expect_err("the replay must reject the mutant");
  payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|message| (*message).to_string()))
    .unwrap_or_default()
}

#[test]
fn async_callback_lifecycle_rejects_a_failure_that_leaves_the_feedback_waiting() {
  // Negative control (bugFailureLeavesFeedback): the mutant fails no feedback when the handler fails.
  let message =
    rejection(include_str!("async_callback_lifecycle_failure_leaves_feedback_traces.json"), "failure_leaves_feedback");
  assert!(message.contains("handlerFailureFailsFeedbackAndStageTest step 5 (runFails) pending"), "{message}");
  // The real system leaves no feedback waiting (0); the mutant leaves both waiting (2).
  assert!(message.contains("left: 0") && message.contains("right: 2"), "{message}");
}

#[test]
fn async_callback_lifecycle_rejects_a_stop_that_drops_the_queued_inputs_silently() {
  // Negative control (bugSilentDiscard): the mutant drops the queued inputs without failing them.
  let message = rejection(include_str!("async_callback_lifecycle_silent_discard_traces.json"), "silent_discard");
  assert!(message.contains("stopWithQueuedInputsTest step 3 (stopWithQueued) failed"), "{message}");
  // The real system failed both queued feedbacks (2); the mutant failed none (0).
  assert!(message.contains("left: 2") && message.contains("right: 0"), "{message}");
}

#[test]
fn async_callback_lifecycle_rejects_callback_revival() {
  let message = rejection(include_str!("async_callback_lifecycle_revive_callback_traces.json"), "revive_callback");
  assert!(message.contains("stopWithQueuedInputsTest step 4 (invokeAfterStop) phase"), "{message}");
  assert!(message.contains("left: Stopped") && message.contains("right: Running"), "{message}");
}
