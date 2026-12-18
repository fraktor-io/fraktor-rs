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

//! 1:1 MBT replay of `crates/fraktor-stream-kernel/specs/async_callback_map.qnt`
//! (`asyncCallbackOrderAndStopTest`, `mapAsyncOrderedAndReversePartitionTest`,
//! `mapAsyncUnorderedAndFailFastTest`) against `AsyncCallback`, `MapAsyncStage` and
//! `MapAsyncUnorderedStage` on `GraphInterpreter` (#1893).
//!
//! The spec's slots are the elements a stage holds (`buffer.used`, `todo`), read from the
//! stage's status; a ready slot is a completed result waiting for demand. An emit step is one
//! downstream pull. Before the trace starts, the harness pushes one already completed element
//! straight through, so that the stage has pulled its upstream with no downstream demand left,
//! as the spec's pushes assume. The ordered run's `completeUpstreamAndFold` is replayed as the
//! upstream completing and the drained stage completing downstream (`onUpstreamFinish`); the
//! ScanAsync run and the partition fields wait for ScanAsync and MapAsyncPartitioned.

extern crate fraktor_actor;

use std::{
  collections::{BTreeMap, VecDeque},
  future::{ready, Future},
  mem, panic,
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Poll, Waker},
};

use fraktor_stream_kernel::{
  async_map::{
    map_async::{MapAsyncStage, MapAsyncStatus},
    map_async_unordered::{MapAsyncUnorderedStage, MapAsyncUnorderedStatus},
    StageFuture,
  },
  kernel::{
    error::{StreamDetachedError, StreamError},
    interpreter::{Connection, GraphInterpreter},
    shape::{InletId, OutletId},
    stage::{callback::AsyncCallback, InHandler, OutHandler, StageContext, StageLogic},
    supervision::SupervisionDecider,
  },
};
use fraktor_stream_kernel_domain::async_slots::{AsyncCallbackPhase, HeadSlot};
use serde::Deserialize;

const EVENT_LIMIT: usize = 1_000;

/// Delivers the queued async inputs until none is left, one batch at a time.
fn settle_async_inputs(interpreter: &mut GraphInterpreter) {
  loop {
    let queued = interpreter.async_inputs().len();
    if queued == 0 {
      return;
    }
    interpreter.run_async_inputs(queued, EVENT_LIMIT);
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  cb_phase: u8,
  pre_start_queued: usize,
  pre_start_delivered: usize,
  running_delivered: usize,
  handler_called_after_stop: bool,
  running_delivered_before_pre_start: bool,
  detached_feedback_count: usize,
  op_mode: u8,
  in_flight: usize,
  head_ready: bool,
  second_ready: bool,
  last_ordered_emitted_seq: i32,
  decider_evaluations_for_head: usize,
  stage_failed: bool,
  upstream_done: bool,
  fold_final_emitted: bool,
}

/// A future the harness completes: the spec's `complete*Slot` and `failSlotStop`.
#[derive(Default)]
struct Slot {
  outcome: Option<Result<i32, StreamError>>,
  waker: Option<Waker>,
}

#[derive(Clone, Default)]
struct SlotHandle(Arc<Mutex<Slot>>);

impl SlotHandle {
  fn complete(&self, outcome: Result<i32, StreamError>) {
    let waker = {
      let mut slot = self.0.lock().expect("slot");
      slot.outcome = Some(outcome);
      slot.waker.take()
    };
    waker.expect("the stage polled the future").wake();
  }
}

impl Future for SlotHandle {
  type Output = Result<i32, StreamError>;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
    let mut slot = self.0.lock().expect("slot");
    match slot.outcome.take() {
      | Some(outcome) => Poll::Ready(outcome),
      | None => {
        slot.waker = Some(cx.waker().clone());
        Poll::Pending
      },
    }
  }
}

#[derive(Default)]
struct Upstream {
  pulled: bool,
}

struct UpstreamOut(Arc<Mutex<Upstream>>);

impl OutHandler for UpstreamOut {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("upstream").pulled = true;
    Ok(())
  }
}

#[derive(Default)]
struct Downstream {
  received: Vec<i32>,
  completed: bool,
  failed: bool,
}

struct DownstreamIn(Arc<Mutex<Downstream>>);

impl InHandler for DownstreamIn {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: i32 = cx.grab(InletId::new(0))?;
    self.0.lock().expect("downstream").received.push(element);
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("downstream").completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("downstream").failed = true;
    Ok(())
  }
}

enum Status {
  Ordered(MapAsyncStatus),
  Unordered(MapAsyncUnorderedStatus),
}

/// `upstream -> mapAsync(2) or mapAsyncUnordered(2) -> downstream`, with the futures in `slots`.
struct MapHarness {
  op_mode: u8,
  interpreter: GraphInterpreter,
  upstream: Arc<Mutex<Upstream>>,
  downstream: Arc<Mutex<Downstream>>,
  slots: Arc<Mutex<BTreeMap<i32, SlotHandle>>>,
  decider_calls: Arc<AtomicUsize>,
  status: Status,
  next_seq: i32,
  upstream_done: bool,
  // Values whose futures completed and are not emitted yet, in completion order.
  completed: VecDeque<i32>,
}

impl MapHarness {
  fn new(op_mode: u8) -> Self {
    let slots: Arc<Mutex<BTreeMap<i32, SlotHandle>>> = Arc::default();
    let decider_calls = Arc::new(AtomicUsize::new(0));
    let calls = decider_calls.clone();
    let decider = SupervisionDecider::on_error_continue(
      move |_error| {
        calls.fetch_add(1, Ordering::SeqCst);
        false
      },
      |_error| {},
    );
    let futures = slots.clone();
    let f = move |seq: i32| -> Result<StageFuture<i32>, StreamError> {
      if seq == 0 {
        return Ok(Box::pin(ready(Ok(0))));
      }
      let slot = SlotHandle::default();
      futures.lock().expect("slots").insert(seq, slot.clone());
      Ok(Box::pin(slot))
    };
    let (map_logic, status) = if op_mode == 1 {
      let stage = MapAsyncUnorderedStage::new(2, f).with_supervision_decider(decider);
      let (logic, status) = stage.build_stage_logic(0, 1);
      (logic, Status::Unordered(status))
    } else {
      let stage = MapAsyncStage::new(2, f).with_supervision_decider(decider);
      let (logic, status) = stage.build_stage_logic(0, 1);
      (logic, Status::Ordered(status))
    };
    let upstream: Arc<Mutex<Upstream>> = Arc::default();
    let downstream: Arc<Mutex<Downstream>> = Arc::default();
    let mut source = StageLogic::new(vec![], vec![0]);
    source.set_out_handler(0, Box::new(UpstreamOut(upstream.clone())));
    let mut sink = StageLogic::new(vec![1], vec![]);
    sink.set_in_handler(0, Box::new(DownstreamIn(downstream.clone())));
    let mut interpreter = GraphInterpreter::new(
      vec![source, map_logic, sink],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    interpreter.init();
    interpreter.execute(EVENT_LIMIT);
    let mut harness = Self {
      op_mode,
      interpreter,
      upstream,
      downstream,
      slots,
      decider_calls,
      status,
      next_seq: 1,
      upstream_done: false,
      completed: VecDeque::new(),
    };
    // Warm-up: one completed element goes straight through and takes the downstream demand.
    harness.pull_downstream();
    harness.push(0);
    harness.downstream.lock().expect("downstream").received.clear();
    harness
  }

  fn settle(&mut self) {
    self.interpreter.execute(EVENT_LIMIT);
    settle_async_inputs(&mut self.interpreter);
  }

  fn pull_downstream(&mut self) {
    self.interpreter.with_stage_context(2, |cx| cx.pull(InletId::new(0))).expect("downstream").expect("pull");
    self.settle();
  }

  fn push(&mut self, seq: i32) {
    let pulled = mem::take(&mut self.upstream.lock().expect("upstream").pulled);
    assert!(pulled, "the stage pulled before the push of {seq}");
    self.interpreter.with_stage_context(0, |cx| cx.push(OutletId::new(0), seq)).expect("upstream").expect("push");
    self.settle();
  }

  fn push_next(&mut self) {
    let seq = self.next_seq;
    self.next_seq += 1;
    self.push(seq);
  }

  /// Completes the future of the oldest (`head`) or the newest (`second`) held element.
  fn complete(&mut self, head: bool, outcome: Result<i32, StreamError>) {
    let slot = {
      let slots = self.slots.lock().expect("slots");
      let (seq, slot) = if head { slots.iter().next() } else { slots.iter().next_back() }.expect("a held element");
      let (seq, slot) = (*seq, slot.clone());
      drop(slots);
      self.slots.lock().expect("slots").remove(&seq);
      slot
    };
    if let Ok(value) = &outcome {
      self.completed.push_back(*value);
    }
    slot.complete(outcome);
    self.settle();
  }

  fn complete_upstream(&mut self) {
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0))).expect("upstream");
    self.upstream_done = true;
    self.settle();
  }

  fn held_and_ready(&self) -> (usize, usize) {
    match &self.status {
      | Status::Ordered(status) => {
        let slots = status.slots();
        (slots.len(), slots.iter().filter(|slot| **slot == HeadSlot::Succeeded).count())
      },
      | Status::Unordered(status) => (status.held(), status.buffered()),
    }
  }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum CbEvent {
  Early,
  Running,
}

#[derive(Default)]
struct CbLog {
  early_invoked: usize,
  early_delivered: usize,
  running_delivered: usize,
  running_before_early: bool,
  stopped: bool,
  called_after_stop: bool,
}

/// One stage holding an `AsyncCallback`, not started until `cbOnStartFlush`.
struct CallbackHarness {
  interpreter: GraphInterpreter,
  callback: AsyncCallback<CbEvent>,
  log: Arc<Mutex<CbLog>>,
  detached: usize,
}

struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl InHandler for Silent {
  fn on_push(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

impl CallbackHarness {
  fn new() -> Self {
    let log: Arc<Mutex<CbLog>> = Arc::default();
    let handler_log = log.clone();
    let mut logic = StageLogic::new(vec![], vec![0]);
    let callback = logic.async_callback(move |_cx: &mut StageContext<'_>, event: CbEvent| {
      let mut log = handler_log.lock().expect("log");
      if log.stopped {
        log.called_after_stop = true;
      }
      match event {
        | CbEvent::Early => log.early_delivered += 1,
        | CbEvent::Running => {
          if log.early_delivered < log.early_invoked {
            log.running_before_early = true;
          }
          log.running_delivered += 1;
        },
      }
      Ok(())
    });
    logic.set_out_handler(0, Box::new(Silent));
    let mut sink = StageLogic::new(vec![0], vec![]);
    sink.set_in_handler(0, Box::new(Silent));
    let interpreter = GraphInterpreter::new(vec![logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    Self { interpreter, callback, log, detached: 0 }
  }

  fn settle(&mut self) {
    self.interpreter.execute(EVENT_LIMIT);
    settle_async_inputs(&mut self.interpreter);
  }
}

fn phase_code(phase: AsyncCallbackPhase) -> u8 {
  match phase {
    | AsyncCallbackPhase::PreStart => 0,
    | AsyncCallbackPhase::Running => 1,
    | AsyncCallbackPhase::Stopped => 2,
  }
}

fn replay_callback_run(run_name: &str, rows: &[TraceRow]) {
  let mut h = CallbackHarness::new();
  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" => {},
      | "cbInvokePreStart" => {
        h.log.lock().expect("log").early_invoked += 1;
        h.callback.invoke(CbEvent::Early);
      },
      | "cbOnStartFlush" => {
        h.interpreter.init();
        h.settle();
      },
      | "cbInvokeRunning" => {
        h.callback.invoke(CbEvent::Running);
        h.settle();
      },
      | "cbStop" => {
        h.interpreter.invoke_stage_callback(0, |cx| {
          cx.complete_stage();
          Ok(())
        });
        h.settle();
        h.log.lock().expect("log").stopped = true;
      },
      | "cbInvokeAfterStopFeedback" => {
        let feedback = h.callback.invoke_with_feedback(CbEvent::Running);
        h.settle();
        if let Some(Err(error)) = feedback.value() {
          assert!(error.downcast_ref::<StreamDetachedError>().is_some(), "{error}");
          h.detached += 1;
        }
      },
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }
    let at = format!("{run_name} step {idx} ({})", row.action);
    let log = h.log.lock().expect("log");
    assert_eq!(phase_code(h.callback.phase()), row.cb_phase, "{at} cbPhase");
    assert_eq!(h.callback.queued_before_start(), row.pre_start_queued, "{at} preStartQueued");
    assert_eq!(log.early_delivered, row.pre_start_delivered, "{at} preStartDelivered");
    assert_eq!(log.running_delivered, row.running_delivered, "{at} runningDelivered");
    assert_eq!(log.called_after_stop, row.handler_called_after_stop, "{at} handlerCalledAfterStop");
    assert_eq!(log.running_before_early, row.running_delivered_before_pre_start, "{at} runningDeliveredBeforePreStart");
    assert_eq!(h.detached, row.detached_feedback_count, "{at} detachedFeedbackCount");
  }
}

fn replay_map_run(run_name: &str, rows: &[TraceRow]) {
  let mut h = MapHarness::new(0);
  let mut decider_base = 0;
  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" => {},
      | "selectUnorderedMode" => h = MapHarness::new(1),
      | "mapPushPartition0" | "mapPushPartition1" => h.push_next(),
      | "completeSecondSlot" => h.complete(false, Ok(h.next_seq - 1)),
      | "completeHeadSlot" => {
        let seq = *h.slots.lock().expect("slots").keys().next().expect("a held element");
        h.complete(true, Ok(seq));
      },
      | "emitHeadOrdered" | "emitUnordered" | "emitHeadUnordered" => {
        let before = h.downstream.lock().expect("downstream").received.len();
        h.pull_downstream();
        decider_base = h.decider_calls.load(Ordering::SeqCst);
        if h.op_mode == 1 {
          // Unordered: one element, the value of the future the stage saw complete first.
          let received = h.downstream.lock().expect("downstream").received.clone();
          assert_eq!(received.len(), before + 1, "{run_name} step {idx} ({}): one element emitted", row.action);
          assert_eq!(
            received.last().copied(),
            h.completed.pop_front(),
            "{run_name} step {idx} ({}): emitted value",
            row.action
          );
        }
      },
      | "failSlotStop" => h.complete(true, Err(StreamError::from_message("boom"))),
      | "completeUpstreamAndFold" => h.complete_upstream(),
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }
    let at = format!("{run_name} step {idx} ({})", row.action);
    let downstream = h.downstream.lock().expect("downstream");
    assert_eq!(h.op_mode, row.op_mode, "{at} opMode");
    assert_eq!(downstream.failed, row.stage_failed, "{at} stageFailed");
    if !row.stage_failed {
      // A failed stage dropped its slots; the spec leaves them as they were.
      let (held, ready) = h.held_and_ready();
      assert_eq!(held, row.in_flight, "{at} inFlight");
      assert_eq!(ready, usize::from(row.head_ready) + usize::from(row.second_ready), "{at} ready slots");
    }
    if h.op_mode == 0 {
      assert_eq!(
        downstream.received.last().copied().unwrap_or(0),
        row.last_ordered_emitted_seq,
        "{at} lastOrderedEmittedSeq"
      );
    }
    assert_eq!(
      h.decider_calls.load(Ordering::SeqCst) - decider_base,
      row.decider_evaluations_for_head,
      "{at} deciderEvaluationsForHead"
    );
    assert_eq!(h.upstream_done, row.upstream_done, "{at} upstreamDone");
    assert_eq!(downstream.completed, row.fold_final_emitted, "{at} foldFinalEmitted");
  }
}

fn replay_run(run_name: &str, rows: &[TraceRow]) {
  if run_name.starts_with("asyncCallback") {
    replay_callback_run(run_name, rows);
  } else {
    replay_map_run(run_name, rows);
  }
}

fn traces(source: &str, name: &str) -> BTreeMap<String, Vec<TraceRow>> {
  serde_json::from_str(source).unwrap_or_else(|error| panic!("decode {name}: {error}"))
}

#[test]
fn async_callback_map_runs_replay_on_interpreter() {
  let traces = traces(include_str!("async_callback_map_traces.json"), "async_callback_map_traces.json");
  assert_eq!(traces.len(), 3);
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
fn async_callback_map_rejects_a_flush_that_loses_the_early_events() {
  // Negative control (skip_flush): the mutant's `onStart` flush delivers nothing.
  let message = rejection(include_str!("async_callback_map_skip_flush_traces.json"), "skip_flush");
  assert!(message.contains("asyncCallbackOrderAndStopTest step 2 (cbOnStartFlush) preStartDelivered"), "{message}");
  // The real system delivered the early event (1); the mutant's state says it did not (0).
  assert!(message.contains("left: 1") && message.contains("right: 0"), "{message}");
}

#[test]
fn async_callback_map_rejects_a_decider_asked_twice_for_one_failure() {
  // Negative control (bugCallDeciderTwice): the mutant asks the decider twice for one failure.
  let message = rejection(include_str!("async_callback_map_decider_twice_traces.json"), "decider_twice");
  assert!(
    message.contains("mapAsyncUnorderedAndFailFastTest step 9 (failSlotStop) deciderEvaluationsForHead"),
    "{message}"
  );
  // The real system asked the decider once (1); the mutant's state says twice (2).
  assert!(message.contains("left: 1") && message.contains("right: 2"), "{message}");
}

#[test]
fn a_stopped_stage_releases_its_callback_and_the_waker_does_not_keep_it_alive() {
  let mut h = MapHarness::new(0);
  h.push_next();
  let slot = h.slots.lock().expect("slots").values().next().cloned().expect("a held element");
  let waker = slot.0.lock().expect("slot").waker.clone().expect("the stage polled the future");
  let weak_slots = Arc::downgrade(&h.slots);
  h.interpreter.finish();
  // The future still holds the stage's waker; waking it after the stop is a no-op.
  waker.wake_by_ref();
  assert_eq!(h.interpreter.async_inputs().len(), 0, "a stopped callback queues nothing");
  drop(h);
  drop(slot);
  drop(waker);
  assert!(weak_slots.upgrade().is_none(), "no reference cycle keeps the stage's function alive");
}
