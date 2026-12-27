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

//! Real-runtime 1:1 MBT replay for `crates/stream/kernel/specs/interface/bounded_queue_contract.qnt`.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  future::Future,
  panic::catch_unwind,
  pin::Pin,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  task::{Context, Wake, Waker},
};

use fraktor_stream_kernel::kernel::{
  attributes::Attributes,
  error::{AbruptTerminationError, StreamError},
  flow_control::queue::{
    BoundedQueueStage, BoundedSourceQueue, OfferFuture, QueueError, QueueOfferResult, QueueSourceStage,
    SourceQueueWithComplete,
  },
  interpreter::{Connection, GraphInterpreter},
  operators::{OverflowStrategy, SourceStage},
  shape::InletId,
  stage::{callback::AsyncFeedback, CreateContext, InHandler, MaterializationEnv, StageContext, StageLogic},
};
use serde::Deserialize;

const IN: InletId = InletId::new(0);

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  b_state: usize,
  b_queued: usize,
  b_demand: bool,
  b_activation: bool,
  b_stopped: bool,
  b_cancelled: bool,
  b_enqueued: usize,
  b_delivered: usize,
  b_discarded: usize,
  b_dropped: usize,
  b_done_sets: usize,
  b_errors: usize,
  q_mode: usize,
  q_buf: usize,
  q_pend: usize,
  q_inbox: usize,
  q_demand: bool,
  q_terminating: bool,
  q_done: usize,
  q_watch: usize,
  q_delivered: usize,
  q_depth: usize,
  q_rejected: usize,
  q_offered: usize,
  q_resolved: usize,
  q_dropped_res: usize,
}

#[derive(Deserialize)]
struct TraceRow {
  action: String,
  st: ModelState,
}

type TraceMap = BTreeMap<String, Vec<TraceRow>>;

struct RecordingSink(Arc<Mutex<Vec<usize>>>);

impl InHandler for RecordingSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("sink").push(cx.grab(IN)?);
    Ok(())
  }
}

struct ReentrantOfferWaker {
  queue: SourceQueueWithComplete<usize>,
  offers: Arc<Mutex<Vec<OfferFuture>>>,
  next_elem: Arc<AtomicUsize>,
}

impl Wake for ReentrantOfferWaker {
  fn wake(self: Arc<Self>) {
    let fut = self.queue.offer(self.next_elem.fetch_add(1, Ordering::Relaxed));
    self.offers.lock().expect("offers").push(fut);
  }
}

fn build_graph<S: SourceStage>(stage: &S) -> (GraphInterpreter, S::Mat, Arc<Mutex<Vec<usize>>>) {
  let (attrs, env) = (Attributes::none(), MaterializationEnv::empty());
  let (logic, mat) =
    stage.create_logic_and_materialized_value(0, &CreateContext::new(&attrs, &env)).expect("materialize");
  let received = Arc::new(Mutex::new(Vec::new()));
  let mut sink = StageLogic::new(vec![0], vec![]);
  sink.set_in_handler(0, Box::new(RecordingSink(received.clone())));
  let mut graph = GraphInterpreter::new(vec![logic, sink], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  graph.init();
  (graph, mat, received)
}

struct ReplayHarness {
  b_graph: GraphInterpreter,
  b_queue: BoundedSourceQueue<usize>,
  b_rx: Arc<Mutex<Vec<usize>>>,
  q_graph: GraphInterpreter,
  q_queue: SourceQueueWithComplete<usize>,
  q_watch: AsyncFeedback,
  q_rx: Arc<Mutex<Vec<usize>>>,
  offers: Arc<Mutex<Vec<OfferFuture>>>,
  next_elem: Arc<AtomicUsize>,
  s: ModelState,
}

impl ReplayHarness {
  fn new() -> Self {
    let (b_graph, b_queue, b_rx) = build_graph(&BoundedQueueStage::<usize>::new(2));
    let (q_graph, q_queue, q_rx) = build_graph(&QueueSourceStage::<usize>::new(1, OverflowStrategy::Backpressure, 1));
    let q_watch = q_queue.watch_completion();
    Self {
      b_graph,
      b_queue,
      b_rx,
      q_graph,
      q_queue,
      q_watch,
      q_rx,
      offers: Arc::default(),
      next_elem: Arc::new(AtomicUsize::new(1)),
      s: ModelState::default(),
    }
  }

  fn observe(&self) -> ModelState {
    let mut out = self.s.clone();
    (out.b_queued, out.b_delivered, out.b_stopped) =
      (self.b_queue.size(), self.b_rx.lock().expect("b_rx").len(), self.b_graph.is_completed());
    let offers = self.offers.lock().expect("offers");
    let (mut resolved, mut rejected, mut dropped_res) = (0, 0, 0);
    for outcome in offers.iter().filter_map(OfferFuture::value) {
      resolved += 1;
      dropped_res += usize::from(matches!(outcome, Ok(QueueOfferResult::Dropped)));
      rejected +=
        usize::from(matches!(outcome, Err(ref e) if e.downcast_ref() == Some(&QueueError::PreviousOfferPending)));
    }
    out.q_offered = offers.len();
    drop(offers);
    let watch = self.q_watch.value().map_or(0, |r| if r.is_ok() { 1 } else { 2 });
    (out.q_inbox, out.q_watch, out.q_delivered) =
      (self.q_graph.async_inputs().len(), watch, self.q_rx.lock().expect("q_rx").len());
    out.q_done = if !self.q_graph.is_completed() && !self.q_graph.stage(0).is_finalized() { 0 } else { watch };
    (out.q_rejected, out.q_resolved, out.q_dropped_res) = (rejected, resolved, dropped_res);
    out
  }

  fn step(&mut self, action: &str, next: Option<&str>) -> Result<(), String> {
    match action {
      | "init" | "idle" | "queueReentrantOffer" => {},
      | "boundedOffer" | "boundedOfferRejected" | "bugOfferBeyondCapacity" | "bugOfferKeepsNeedsActivation" => {
        let res = self.b_queue.offer(self.next_elem.fetch_add(1, Ordering::Relaxed));
        if matches!(res, QueueOfferResult::Enqueued) {
          assert_ne!(action, "boundedOfferRejected", "expected rejected offer, got Enqueued");
          self.s.b_enqueued += 1;
          if self.s.b_state == 1 {
            (self.s.b_state, self.s.b_activation) = (0, true);
          }
        } else {
          assert_ne!(action, "boundedOffer", "expected Enqueued, got {res:?}");
          self.s.b_dropped += 1;
        }
      },
      | "boundedDownstreamPull" => {
        self.b_graph.with_stage_context(1, |cx| cx.pull(IN)).ok_or("sink")?.map_err(|e| format!("{e:?}"))?;
        self.s.b_demand = true;
      },
      | "boundedPark" => {
        self.b_graph.execute(16);
        self.s.b_state = usize::from(self.b_queue.size() == 0 && !self.b_graph.is_completed());
      },
      | "boundedActivate" | "bugCompleteDiscardsQueued" => {
        self.s.b_activation = false;
        if !(action == "boundedActivate" && next == Some("boundedEmit")) {
          let before = self.b_queue.size();
          self.b_graph.run_async_inputs(1, 16);
          if self.b_graph.is_completed() && self.s.b_state == 3 {
            self.s.b_discarded += before.saturating_sub(self.b_queue.size());
          }
        }
      },
      | "boundedEmit" => {
        let before = self.b_rx.lock().expect("b_rx").len();
        if !self.b_graph.async_inputs().is_empty() {
          self.b_graph.run_async_inputs(1, 16);
        } else {
          self.b_graph.execute(16);
        }
        if self.b_rx.lock().expect("b_rx").len() > before {
          self.s.b_demand = false;
        }
      },
      | "boundedComplete" | "boundedFail" => {
        if action == "boundedComplete" {
          self.b_queue.complete().map_err(|e| format!("{e:?}"))?;
          self.s.b_state = 2;
        } else {
          self.b_queue.fail(StreamError::from_message("boom")).map_err(|e| format!("{e:?}"))?;
          self.s.b_state = 3;
        }
        (self.s.b_done_sets, self.s.b_activation) = (self.s.b_done_sets + 1, true);
      },
      | "boundedCompleteTwice" | "bugSecondCompleteOverrides" => {
        let res = if action == "boundedCompleteTwice" {
          self.b_queue.complete()
        } else {
          self.b_queue.fail(StreamError::from_message("override"))
        };
        assert!(!(res.is_ok() && action == "boundedCompleteTwice"), "second complete succeeded");
        self.s.b_errors +=
          usize::from(res.is_err_and(|error| error.downcast_ref() == Some(&QueueError::AlreadyCompleted)));
      },
      | "boundedCompleteStage" => {
        self.b_graph.execute(16);
        assert!(self.b_graph.is_completed(), "bounded stage did not complete after drain");
      },
      | "boundedStopOnFailure" | "bugStopKeepsQueue" => {
        self.s.b_discarded += self.b_queue.size();
        self.b_graph.run_async_inputs(1, 16);
      },
      | "boundedDownstreamCancel" => {
        self.s.b_discarded += self.b_queue.size();
        self.b_graph.with_stage_context(1, |cx| cx.cancel(IN, None)).ok_or("sink")?;
        self.b_graph.execute(16);
        self.s.b_cancelled = true;
        if self.s.b_state <= 1 {
          (self.s.b_state, self.s.b_done_sets) = (3, self.s.b_done_sets + 1);
        }
      },
      | "queueSelectFailMode" => {
        let (g, q, rx) = build_graph(&QueueSourceStage::<usize>::new(1, OverflowStrategy::Fail, 1));
        (self.q_watch, self.q_graph, self.q_queue, self.q_rx, self.s.q_mode) = (q.watch_completion(), g, q, rx, 1);
      },
      | "queueOffer" | "bugReentrantOfferProcessedInline" => {
        let fut = self.q_queue.offer(self.next_elem.fetch_add(1, Ordering::Relaxed));
        self.offers.lock().expect("offers").push(fut);
      },
      | "queueProcessOffer" | "bugSecondConcurrentOfferAccepted" | "bugTerminatingOfferVanishes" => {
        if next == Some("queueReentrantOffer") {
          if let Some(last) = self.offers.lock().expect("offers").last_mut() {
            let waker = Waker::from(Arc::new(ReentrantOfferWaker {
              queue: self.q_queue.clone(),
              offers: self.offers.clone(),
              next_elem: self.next_elem.clone(),
            }));
            drop(Pin::new(last).poll(&mut Context::from_waker(&waker)));
          }
        }
        let resolved = || self.offers.lock().expect("offers").iter().filter(|f| f.value().is_some()).count();
        let (del_b, res_b) = (self.q_rx.lock().expect("q_rx").len(), resolved());
        self.q_graph.run_async_inputs(1, 16);
        self.s.q_depth = 1;
        let (del_a, res_a) = (self.q_rx.lock().expect("q_rx").len(), resolved());
        if del_a > del_b {
          self.s.q_demand = false;
        } else if !self.s.q_terminating && !self.q_graph.is_completed() {
          if res_a > res_b && self.s.q_buf < 1 {
            self.s.q_buf += 1;
          } else if res_a == res_b {
            self.s.q_pend += 1;
          }
        }
      },
      | "queueEndProcess" => self.s.q_depth = 0,
      | "queueDownstreamPull" => {
        let before = self.q_rx.lock().expect("q_rx").len();
        self.q_graph.with_stage_context(1, |cx| cx.pull(IN)).ok_or("sink")?.map_err(|e| format!("{e:?}"))?;
        self.q_graph.execute(16);
        if self.q_rx.lock().expect("q_rx").len() == before {
          self.s.q_demand = true;
        } else if self.s.q_pend > 0 {
          self.s.q_pend -= 1;
        } else {
          self.s.q_buf = self.s.q_buf.saturating_sub(1);
        }
      },
      | "queueComplete" | "bugCompleteWithBuffered" => {
        self.q_queue.complete();
        self.q_graph.run_async_inputs(1, 16);
        self.s.q_terminating = !self.q_graph.is_completed();
      },
      | "queueFail" => {
        if !self.q_graph.async_inputs().is_empty() {
          self.q_graph.try_abort(StreamError::from_message("queue failed"));
        } else {
          self.q_queue.fail(StreamError::from_message("queue failed"));
          self.q_graph.run_async_inputs(1, 16);
        }
      },
      | "queueDownstreamCancel" | "bugStopLeavesInbox" => {
        self.q_graph.with_stage_context(1, |cx| cx.cancel(IN, None)).ok_or("sink")?;
        self.q_graph.execute(16);
        (self.s.q_buf, self.s.q_pend) = (0, 0);
      },
      | "queueAbruptStop" | "bugAbruptStopLeavesWatchPending" => {
        self.q_graph.try_abort(StreamError::from_error(AbruptTerminationError::new("materializer shutdown")));
      },
      | other => return Err(format!("unsupported action: {other}")),
    }
    Ok(())
  }
}

fn replay_run(
  run: &str,
  rows: &[TraceRow],
  is_completed: impl Fn(&BoundedSourceQueue<usize>) -> bool,
) -> Result<(), String> {
  let mut h = ReplayHarness::new();
  for (idx, row) in rows.iter().enumerate() {
    let (a, next) = (row.action.as_str(), rows.get(idx + 1).map(|r| r.action.as_str()));
    h.step(a, next)?;
    // Both Done states close the queue immediately, even while the stage is still draining.
    let expected = matches!(row.st.b_state, 2 | 3);
    let actual = is_completed(&h.b_queue);
    if actual != expected {
      return Err(format!("{run} step {idx} ({a}) diverged: is_completed expected {expected}, observed {actual}"));
    }
    let defer = matches!(
      (a, next),
      ("boundedActivate", Some("boundedEmit"))
        | ("boundedEmit", Some("boundedCompleteStage"))
        | ("boundedStopOnFailure", Some("boundedActivate"))
        | ("queueProcessOffer", Some("queueReentrantOffer"))
    );
    if !defer {
      let actual = h.observe();
      if actual != row.st {
        return Err(format!("{run} step {idx} ({a}) diverged:\n  expected: {:?}\n  actual:   {actual:?}", row.st));
      }
    }
  }
  Ok(())
}

#[test]
fn replays_bounded_queue_positive_traces() {
  assert!(catch_unwind(|| BoundedQueueStage::<usize>::new(0)).is_err());
  assert!(catch_unwind(|| QueueSourceStage::<usize>::new(1, OverflowStrategy::Backpressure, 0)).is_err());
  let traces: TraceMap = serde_json::from_str(include_str!("bounded_queue_traces.json")).expect("trace JSON");
  assert_eq!(traces.len(), 11);
  for (run, rows) in &traces {
    replay_run(run, rows, BoundedSourceQueue::is_completed)
      .unwrap_or_else(|err| panic!("positive trace failed: {err}"));
  }
}

#[test]
fn rejects_bounded_queue_defect_traces() {
  let defects: TraceMap = serde_json::from_str(include_str!("bounded_queue_defects_traces.json")).expect("defect JSON");
  let expected: [(&str, usize); 11] = [
    ("bugAbruptStopLeavesWatchPendingTest", 1),
    ("bugCompleteDiscardsQueuedTest", 3),
    ("bugCompleteWithBufferedTest", 4),
    ("bugOfferBeyondCapacityTest", 3),
    ("bugOfferKeepsNeedsActivationTest", 3),
    ("bugReentrantOfferProcessedInlineTest", 3),
    ("bugSecondCompleteOverridesTest", 2),
    ("bugSecondConcurrentOfferAcceptedTest", 8),
    ("bugStopKeepsQueueTest", 3),
    ("bugStopLeavesInboxTest", 2),
    ("bugTerminatingOfferVanishesTest", 6),
  ];
  assert_eq!(defects.len(), expected.len());
  for (run, step) in expected {
    let needle = format!("step {step} ({}) diverged:", run.trim_end_matches("Test"));
    let divergence =
      replay_run(run, &defects[run], BoundedSourceQueue::is_completed).expect_err("defect trace matched real runtime");
    assert!(divergence.contains(&needle), "expected `{needle}` for {run}, got: {divergence}");
  }

  let traces: TraceMap = serde_json::from_str(include_str!("bounded_queue_traces.json")).expect("trace JSON");
  let run = "boundedCompleteDrainsQueueTest";
  let rows = &traces[run];
  let early = replay_run(run, rows, |q| q.is_completed() || q.size() > 0).expect_err("reported completion on offer");
  assert_eq!(early, format!("{run} step 1 (boundedOffer) diverged: is_completed expected false, observed true"));
  let stale = replay_run(run, rows, |q| q.is_completed() && q.size() == 0).expect_err("waited for drain");
  assert_eq!(stale, format!("{run} step 2 (boundedComplete) diverged: is_completed expected true, observed false"));
}

#[test]
fn regression_abrupt_stop_and_zero_buffer_overflow() {
  let (mut bg, bq, _) = build_graph(&BoundedQueueStage::<usize>::new(2));
  assert!(matches!(bq.offer(1), QueueOfferResult::Enqueued));
  bg.try_abort(StreamError::from_error(AbruptTerminationError::new("abrupt")));
  assert!(bq.is_completed() && bq.size() == 0 && matches!(bq.offer(2), QueueOfferResult::Failure(_)));

  for (strategy, drop_first) in
    [(OverflowStrategy::DropHead, true), (OverflowStrategy::DropBuffer, true), (OverflowStrategy::DropTail, false)]
  {
    let (mut g, q, _) = build_graph(&QueueSourceStage::<usize>::new(0, strategy, 1));
    let (f1, f2) = (q.offer(1), q.offer(2));
    g.run_async_inputs(2, 16);
    assert_eq!(matches!(f1.value(), Some(Ok(QueueOfferResult::Dropped))), drop_first);
    assert_eq!(matches!(f2.value(), Some(Ok(QueueOfferResult::Dropped))), !drop_first);
  }
  let (mut fg, fq, _) = build_graph(&QueueSourceStage::<usize>::new(0, OverflowStrategy::Fail, 1));
  let (f1, f2, w) = (fq.offer(1), fq.offer(2), fq.watch_completion());
  fg.run_async_inputs(2, 16);
  assert!(
    f1.value().is_none()
      && matches!(f2.value(), Some(Ok(QueueOfferResult::Failure(_))))
      && matches!(w.value(), Some(Err(_)))
  );
}
