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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/async_callback_map_contract.qnt`
//! (`asyncCallbackOrderAndStopTest`, `mapAsyncOrderedAndReversePartitionTest`,
//! `scanAsyncZeroBeforeElemsTest`, `mapAsyncUnorderedAndFailFastTest`) against `AsyncCallback`,
//! `MapAsyncStage`, `ScanAsyncStage` and `MapAsyncUnorderedStage` on `GraphInterpreter`.
//!
//! The harness holds both halves of the spec at once: one stage with an `AsyncCallback` and
//! one `upstream -> mapAsync(2), scanAsync or mapAsyncUnordered(2) -> downstream` graph. Every
//! step observes both and compares all 25 spec fields with the trace row. The slots are the
//! elements the stage passed to its function and has not emitted downstream, oldest first:
//! `inFlight`, `headSeq`, `secondSeq` and `nextSeq` come from the function's calls and the
//! downstream's elements. A pushed element carries the partition of the spec action that pushed
//! it; the stages take no partition, so `headPart`, `secondPart` and `samePartConcurrent` are
//! the labels of the elements the stage holds in each slot.
//!
//! mapAsync: the ready flags come from the stage's status, a ready slot is a completed result
//! waiting for demand, and an emit step is one downstream pull. Before the trace starts, the
//! harness pushes one already completed element straight through, so that the stage has pulled
//! its upstream with no downstream demand left, as the spec's pushes assume. The ordered run's
//! `completeUpstreamAndFold` is replayed as the upstream completing and the drained stage
//! completing downstream (`onUpstreamFinish`).
//!
//! scanAsync (`Ops.scala:468-585`) pulls its upstream only under downstream demand and pushes a
//! result from its future callback, so it never holds a result waiting for demand. Its zero is
//! `emitScanZero`, one downstream pull. A push gives the demand first. Completing the future
//! queues the stage's callback, and that queued callback is the ready slot; `emitHeadOrdered`
//! delivers it and the stage pushes the result.

extern crate fraktor_actor;

mod support {
  mod stream_mbt;

  pub(super) use stream_mbt::{load, mismatch, Mismatch, Row};
}

use std::{
  collections::BTreeMap,
  future::{ready, Future},
  mem,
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
    ScanAsyncStage, StageFuture,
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
use serde_json::{Map, Value};
use support::{load, mismatch, Mismatch, Row};

const EVENT_LIMIT: usize = 1_000;
const ORDERED: u8 = 0;
const UNORDERED: u8 = 1;
const SCAN: u8 = 2;
/// The scan's zero; the pushed elements are 1, 2, ...
const ZERO: i32 = 0;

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

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
enum Action {
  Init,
  SelectUnorderedMode,
  SelectScanMode,
  CbInvokePreStart,
  CbOnStartFlush,
  CbInvokeRunning,
  CbStop,
  CbInvokeAfterStopFeedback,
  MapPushPartition0,
  MapPushPartition1,
  CompleteSecondSlot,
  CompleteHeadSlot,
  EmitHeadOrdered,
  EmitUnordered,
  EmitHeadUnordered,
  EmitScanZero,
  FailSlotStop,
  CompleteUpstreamAndFold,
  BugScanEmitBeforeZero,
}

#[derive(Clone, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct State {
  cb_phase: u8,
  pre_start_queued: usize,
  pre_start_delivered: usize,
  running_delivered: usize,
  handler_called_after_stop: bool,
  running_delivered_before_pre_start: bool,
  detached_feedback_count: usize,
  op_mode: u8,
  in_flight: usize,
  head_part: i32,
  second_part: i32,
  head_seq: i32,
  second_seq: i32,
  next_seq: i32,
  last_ordered_emitted_seq: i32,
  head_ready: bool,
  second_ready: bool,
  same_part_concurrent: bool,
  emitted_out_of_order: bool,
  decider_evaluations_for_head: usize,
  stage_failed: bool,
  scan_zero_emitted: bool,
  scan_elem_before_zero: bool,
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
  Scan,
}

/// `upstream -> mapAsync(2), scanAsync or mapAsyncUnordered(2) -> downstream`, with the futures
/// in `slots`.
struct MapHarness {
  op_mode: u8,
  interpreter: GraphInterpreter,
  upstream: Arc<Mutex<Upstream>>,
  downstream: Arc<Mutex<Downstream>>,
  // The futures the stage's function returned and the harness has not completed, by element.
  slots: Arc<Mutex<BTreeMap<i32, SlotHandle>>>,
  // The elements the stage passed to its function, in call order.
  invoked: Arc<Mutex<Vec<i32>>>,
  decider_calls: Arc<AtomicUsize>,
  decider_base: usize,
  status: Status,
  next_seq: i32,
  upstream_done: bool,
  // Elements whose futures the harness completed successfully.
  succeeded: Vec<i32>,
  // The partition of the spec action that pushed each element.
  partitions: BTreeMap<i32, i32>,
  // Whether the stage ever held two elements of one partition.
  same_part_seen: bool,
}

impl MapHarness {
  fn new(op_mode: u8) -> Self {
    let slots: Arc<Mutex<BTreeMap<i32, SlotHandle>>> = Arc::default();
    let invoked: Arc<Mutex<Vec<i32>>> = Arc::default();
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
    let calls_seen = invoked.clone();
    let start = move |seq: i32| -> SlotHandle {
      calls_seen.lock().expect("invoked").push(seq);
      let slot = SlotHandle::default();
      futures.lock().expect("slots").insert(seq, slot.clone());
      slot
    };
    let f = move |seq: i32| -> Result<StageFuture<i32>, StreamError> {
      if seq == 0 {
        return Ok(Box::pin(ready(Ok(0))));
      }
      Ok(Box::pin(start(seq)))
    };
    let (map_logic, status) = match op_mode {
      | UNORDERED => {
        let stage = MapAsyncUnorderedStage::new(2, f).unwrap().with_supervision_decider(decider);
        let (logic, status) = stage.build_stage_logic(0, 1);
        (logic, Status::Unordered(status))
      },
      | SCAN => {
        let stage = ScanAsyncStage::new(ZERO, move |_current: i32, seq: i32| f(seq)).with_supervision_decider(decider);
        (stage.build_stage_logic(0, 1), Status::Scan)
      },
      | _ => {
        let stage = MapAsyncStage::new(2, f).unwrap().with_supervision_decider(decider);
        let (logic, status) = stage.build_stage_logic(0, 1);
        (logic, Status::Ordered(status))
      },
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
      invoked,
      decider_calls,
      decider_base: 0,
      status,
      next_seq: 1,
      upstream_done: false,
      succeeded: Vec::new(),
      partitions: BTreeMap::new(),
      same_part_seen: false,
    };
    if op_mode != SCAN {
      // Warm-up: one completed element goes straight through and takes the downstream demand.
      harness.pull_downstream();
      harness.push(0);
      harness.downstream.lock().expect("downstream").received.clear();
    }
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

  /// Completes the future of the oldest (`head`) or the newest (`second`) pending element.
  fn complete(&mut self, head: bool, success: bool) {
    let (seq, slot) = {
      let mut slots = self.slots.lock().expect("slots");
      let seq = *if head { slots.keys().next() } else { slots.keys().next_back() }.expect("a pending future");
      (seq, slots.remove(&seq).expect("the pending future"))
    };
    if success {
      self.succeeded.push(seq);
      slot.complete(Ok(seq));
    } else {
      slot.complete(Err(StreamError::from_message("boom")));
    }
    if self.op_mode == SCAN {
      // The completion waits in the stage's async queue until `emitHeadOrdered` delivers it.
      self.interpreter.execute(EVENT_LIMIT);
    } else {
      self.settle();
    }
  }

  fn apply(&mut self, action: Action) {
    match action {
      | Action::MapPushPartition0 | Action::MapPushPartition1 => {
        let seq = self.next_seq;
        self.next_seq += 1;
        self.partitions.insert(seq, i32::from(action == Action::MapPushPartition1));
        if self.op_mode == SCAN {
          // The scan pulls its upstream only under demand, and the first pull takes its zero.
          for _ in 0..2 {
            if self.upstream.lock().expect("upstream").pulled {
              break;
            }
            self.pull_downstream();
          }
        }
        self.push(seq);
      },
      | Action::EmitScanZero => self.pull_downstream(),
      | Action::EmitHeadOrdered | Action::BugScanEmitBeforeZero if self.op_mode == SCAN => self.settle(),
      | Action::CompleteHeadSlot => self.complete(true, true),
      | Action::CompleteSecondSlot => self.complete(false, true),
      | Action::FailSlotStop => self.complete(true, false),
      | Action::EmitHeadOrdered | Action::EmitUnordered | Action::EmitHeadUnordered => {
        self.pull_downstream();
        self.decider_base = self.decider_calls.load(Ordering::SeqCst);
      },
      | Action::CompleteUpstreamAndFold => {
        self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0))).expect("upstream");
        self.upstream_done = true;
        self.settle();
      },
      | other => panic!("{other:?} is not a map action"),
    }
  }

  /// The elements the stage took and has not emitted, oldest first, and which of them are ready.
  fn slots(&self, received: &[i32]) -> (Vec<i32>, [bool; 2]) {
    let held: Vec<i32> =
      self.invoked.lock().expect("invoked").iter().copied().filter(|seq| !received.contains(seq)).collect();
    let ready = match &self.status {
      | Status::Ordered(status) => {
        let slots = status.slots();
        [0, 1].map(|index| slots.get(index) == Some(&HeadSlot::Succeeded))
      },
      | Status::Unordered(status) => {
        // The status counts the buffered results, and a buffered result belongs to a slot whose
        // future succeeded. When the count disagrees, the flags follow the count, so they differ
        // from the trace's.
        let buffered = status.buffered();
        let positional = [0, 1].map(|index| held.get(index).is_some_and(|seq| self.succeeded.contains(seq)));
        if positional.iter().filter(|ready| **ready).count() == buffered {
          positional
        } else {
          [buffered >= 1, buffered >= 2]
        }
      },
      // The scan holds one element; it is ready while its completion waits in the async queue.
      | Status::Scan => [!held.is_empty() && !self.interpreter.async_inputs().is_empty(), false],
    };
    (held, ready)
  }

  /// Records whether the elements the stage now holds share a partition.
  fn track_partitions(&mut self) {
    let received = self.downstream.lock().expect("downstream").received.clone();
    let (held, _) = self.slots(&received);
    let parts: Vec<i32> = held.iter().map(|seq| self.partitions[seq]).collect();
    self.same_part_seen |= parts.iter().enumerate().any(|(index, part)| parts[..index].contains(part));
  }

  fn observe(&self, state: &mut State) {
    let downstream = self.downstream.lock().expect("downstream");
    let received = &downstream.received;
    let (held, [head_ready, second_ready]) = self.slots(received);
    let ordered = self.op_mode != UNORDERED;
    let scan = self.op_mode == SCAN;
    let part = |index: usize| held.get(index).map_or(-1, |seq| self.partitions[seq]);
    state.op_mode = self.op_mode;
    state.in_flight = held.len();
    state.head_part = part(0);
    state.second_part = part(1);
    state.same_part_concurrent = self.same_part_seen;
    state.scan_zero_emitted = scan && received.first() == Some(&ZERO);
    state.scan_elem_before_zero = scan && received.first().is_some_and(|first| *first != ZERO);
    state.head_seq = held.first().copied().unwrap_or(0);
    state.second_seq = held.get(1).copied().unwrap_or(0);
    state.next_seq = i32::try_from(self.invoked.lock().expect("invoked").len()).expect("small trace") + 1;
    state.last_ordered_emitted_seq = if ordered { received.last().copied().unwrap_or(0) } else { 0 };
    state.head_ready = head_ready;
    state.second_ready = second_ready;
    state.emitted_out_of_order = ordered && received.windows(2).any(|pair| pair[1] <= pair[0]);
    state.decider_evaluations_for_head = self.decider_calls.load(Ordering::SeqCst) - self.decider_base;
    state.stage_failed = downstream.failed;
    state.upstream_done = self.upstream_done;
    state.fold_final_emitted = downstream.completed;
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

  fn apply(&mut self, action: Action) {
    match action {
      | Action::CbInvokePreStart => {
        self.log.lock().expect("log").early_invoked += 1;
        self.callback.invoke(CbEvent::Early);
      },
      | Action::CbOnStartFlush => {
        self.interpreter.init();
        self.settle();
      },
      | Action::CbInvokeRunning => {
        self.callback.invoke(CbEvent::Running);
        self.settle();
      },
      | Action::CbStop => {
        self.interpreter.invoke_stage_callback(0, |cx| {
          cx.complete_stage();
          Ok(())
        });
        self.settle();
        self.log.lock().expect("log").stopped = true;
      },
      | Action::CbInvokeAfterStopFeedback => {
        let feedback = self.callback.invoke_with_feedback(CbEvent::Running);
        self.settle();
        if let Some(Err(error)) = feedback.value() {
          assert!(error.downcast_ref::<StreamDetachedError>().is_some(), "{error}");
          self.detached += 1;
        }
      },
      | other => panic!("{other:?} is not a callback action"),
    }
  }

  fn observe(&self, state: &mut State) {
    let log = self.log.lock().expect("log");
    state.cb_phase = match self.callback.phase() {
      | AsyncCallbackPhase::PreStart => 0,
      | AsyncCallbackPhase::Running => 1,
      | AsyncCallbackPhase::Stopped => 2,
    };
    state.pre_start_queued = self.callback.queued_before_start();
    state.pre_start_delivered = log.early_delivered;
    state.running_delivered = log.running_delivered;
    state.handler_called_after_stop = log.called_after_stop;
    state.running_delivered_before_pre_start = log.running_before_early;
    state.detached_feedback_count = self.detached;
  }
}

/// The two halves of the spec: a callback stage and a mapAsync graph, both always observed.
struct Harness {
  callback: CallbackHarness,
  map: MapHarness,
}

impl Harness {
  fn new() -> Self {
    Self { callback: CallbackHarness::new(), map: MapHarness::new(ORDERED) }
  }

  fn apply(&mut self, action: Action) -> State {
    match action {
      | Action::Init => *self = Self::new(),
      | Action::SelectUnorderedMode => self.map = MapHarness::new(UNORDERED),
      | Action::SelectScanMode => self.map = MapHarness::new(SCAN),
      | Action::CbInvokePreStart
      | Action::CbOnStartFlush
      | Action::CbInvokeRunning
      | Action::CbStop
      | Action::CbInvokeAfterStopFeedback => self.callback.apply(action),
      | _ => {
        self.map.apply(action);
        self.map.track_partitions();
      },
    }
    let mut state = State::default();
    self.callback.observe(&mut state);
    self.map.observe(&mut state);
    state
  }
}

/// Loads a fixture whose rows carry exactly the fields of `State` besides `action`.
fn traces(fixture: &str) -> BTreeMap<String, Vec<Row<Action, State>>> {
  let rows: BTreeMap<String, Vec<Map<String, Value>>> = serde_json::from_str(fixture).expect("decode Quint fixture");
  for mut row in rows.into_values().flatten() {
    row.remove("action");
    serde_json::from_value::<State>(Value::Object(row)).expect("every fixture field is a State field");
  }
  load(fixture)
}

#[test]
fn async_callback_map_runs_replay_on_interpreter() {
  let traces = traces(include_str!("async_callback_map_traces.json"));
  assert_eq!(traces.len(), 4);
  let diverged: Vec<(String, Mismatch<Action, State>)> = traces
    .into_iter()
    .filter_map(|(run, rows)| {
      let mut harness = Harness::new();
      mismatch(&rows, |action| harness.apply(action)).map(|diff| (run, diff))
    })
    .collect();
  assert_eq!(diverged, Vec::new());
}

/// The first step at which the real stages disagree with the single run of a mutant fixture.
fn first_divergence(fixture: &str, run: &str) -> Mismatch<Action, State> {
  let traces = traces(fixture);
  let mut harness = Harness::new();
  mismatch(&traces[run], |action| harness.apply(action)).expect("the mutant must diverge")
}

#[test]
fn async_callback_map_rejects_a_flush_that_loses_the_early_events() {
  // Negative control (skip_flush): the mutant's `onStart` flush delivers nothing.
  let diff =
    first_divergence(include_str!("async_callback_map_skip_flush_traces.json"), "asyncCallbackOrderAndStopTest");
  assert_eq!((diff.step, diff.action, diff.actual.pre_start_delivered), (2, Action::CbOnStartFlush, 1));
  assert_eq!(diff.expected, State { pre_start_delivered: 0, ..diff.actual });
}

#[test]
fn async_callback_map_rejects_a_decider_asked_twice_for_one_failure() {
  // Negative control (bugCallDeciderTwice): the mutant asks the decider twice for one failure.
  let diff =
    first_divergence(include_str!("async_callback_map_decider_twice_traces.json"), "mapAsyncUnorderedAndFailFastTest");
  assert_eq!((diff.step, diff.action, diff.actual.decider_evaluations_for_head), (9, Action::FailSlotStop, 1));
  assert_eq!(diff.expected, State { decider_evaluations_for_head: 2, ..diff.actual });
}

#[test]
fn async_callback_map_rejects_an_element_emitted_before_the_zero() {
  let diff =
    first_divergence(include_str!("async_callback_map_scan_emit_before_zero_traces.json"), "bugScanEmitBeforeZeroTest");
  assert_eq!((diff.step, diff.action), (5, Action::BugScanEmitBeforeZero));
  assert_eq!((diff.actual.scan_zero_emitted, diff.actual.scan_elem_before_zero), (true, false));
  assert_eq!(diff.expected, State { scan_zero_emitted: false, scan_elem_before_zero: true, ..diff.actual });
}

#[test]
fn a_stopped_stage_releases_its_callback_and_the_waker_does_not_keep_it_alive() {
  let mut h = MapHarness::new(ORDERED);
  h.apply(Action::MapPushPartition0);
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

#[test]
fn async_callback_map_rejects_callback_revival() {
  let diff =
    first_divergence(include_str!("async_callback_map_revive_callback_traces.json"), "asyncCallbackOrderAndStopTest");
  assert_eq!((diff.step, diff.action, diff.actual.cb_phase), (5, Action::CbInvokeAfterStopFeedback, 2));
  assert_eq!(diff.expected, State { cb_phase: 1, ..diff.actual });
}
