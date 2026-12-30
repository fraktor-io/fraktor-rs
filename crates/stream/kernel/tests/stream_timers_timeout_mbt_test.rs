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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/stream_timers_timeout_contract.qnt`
//! (`timerScheduleCancelDeliverTest`) against `StageTimerRegistry`, `StageTimers` and
//! `KeepAliveStage` on `GraphInterpreter` (#1893).
//!
//! The spec's in-flight timer message is a `TimerFiring` taken with `take_due` and not yet
//! delivered; `pendingMsgGen` is the generation of the oldest one.

extern crate fraktor_actor;

use std::{
  collections::{BTreeMap, VecDeque},
  sync::{
    atomic::{AtomicU64, AtomicUsize, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_port::Clock;
use fraktor_stream_kernel::kernel::{
  async_time::{
    timers::KeepAliveStage, SharedClock, StageTimerRegistry, StageTimers, TimerFiring, TimerHandler, TimerKey,
  },
  error::StreamError,
  interpreter::{Connection, GraphInterpreter},
  shape::InletId,
  stage::{InHandler, OutHandler, StageContext, StageLogic},
};
use serde::Deserialize;

const KEY: TimerKey = TimerKey::new(7);
const TIMED_STAGE: usize = 1;
const KEEP_ALIVE: Duration = Duration::from_millis(100);

#[derive(Deserialize)]
struct TraceRow {
  action: String,
  #[serde(flatten)]
  state: Snapshot,
}

/// The state variables of the model that the replay compares at every step.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Snapshot {
  timer_gen: u64,
  active_gen: u64,
  timer_active: bool,
  pending_msg_gen: u64,
  on_timer_calls: usize,
  injected_keep_alive_count: usize,
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  actual: Snapshot,
  expected: Snapshot,
}

struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

struct CountingTimer(Arc<AtomicUsize>);

impl TimerHandler for CountingTimer {
  fn on_timer(&mut self, _cx: &mut StageContext<'_>, _key: TimerKey) -> Result<(), StreamError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

struct Silent;

impl OutHandler for Silent {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Counting(Arc<AtomicUsize>);

impl InHandler for Counting {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _element: i32 = cx.grab(InletId::new(0))?;
    self.0.fetch_add(1, Ordering::SeqCst);
    cx.pull(InletId::new(0)).map_err(|e| StreamError::from_message(format!("{e:?}")))
  }
}

struct Harness {
  clock: Arc<ManualClock>,
  timer_interpreter: GraphInterpreter,
  timer_registry: StageTimerRegistry,
  timers: StageTimers,
  on_timer_calls: Arc<AtomicUsize>,
  in_flight: VecDeque<TimerFiring>,
  keep_alive_interpreter: GraphInterpreter,
  keep_alive_registry: StageTimerRegistry,
  injected: Arc<AtomicUsize>,
}

impl Harness {
  fn new() -> Self {
    let clock = Arc::new(ManualClock(AtomicU64::new(1_000_000_000)));
    let timer_registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let on_timer_calls = Arc::new(AtomicUsize::new(0));
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Silent));
    let mut timed = StageLogic::new(vec![0], vec![]);
    timed.set_in_handler(0, Box::new(Counting(Arc::new(AtomicUsize::new(0)))));
    timer_registry.install(&mut timed, TIMED_STAGE, Box::new(CountingTimer(on_timer_calls.clone())));
    let mut timer_interpreter =
      GraphInterpreter::new(vec![upstream, timed], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
    timer_interpreter.init();
    let timers = timer_registry.stage_timers(TIMED_STAGE);

    let keep_alive_registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let injected = Arc::new(AtomicUsize::new(0));
    let mut silent = StageLogic::new(vec![], vec![0]);
    silent.set_out_handler(0, Box::new(Silent));
    let keep_alive = KeepAliveStage::new(KEEP_ALIVE, || 0_i32).build_stage_logic(1, 0, 1, &keep_alive_registry);
    let mut downstream = StageLogic::new(vec![1], vec![]);
    downstream.set_in_handler(0, Box::new(Counting(injected.clone())));
    let mut keep_alive_interpreter = GraphInterpreter::new(
      vec![silent, keep_alive, downstream],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    keep_alive_interpreter.init();
    keep_alive_interpreter.with_stage_context(2, |cx| cx.pull(InletId::new(0))).expect("downstream").expect("pull");
    keep_alive_interpreter.execute(1_000);
    Self {
      clock,
      timer_interpreter,
      timer_registry,
      timers,
      on_timer_calls,
      in_flight: VecDeque::new(),
      keep_alive_interpreter,
      keep_alive_registry,
      injected,
    }
  }

  fn advance(&self, by: Duration) {
    self.clock.0.fetch_add(u64::try_from(by.as_nanos()).expect("short"), Ordering::SeqCst);
  }
}

fn replay_run(run_name: &str, rows: &[TraceRow]) -> Result<(), Box<Divergence>> {
  let mut h = Harness::new();
  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" => {},
      | "scheduleTimer" => {
        h.timers.schedule_once(KEY, Duration::ZERO).expect("the timer is scheduled");
        let due = h.timer_registry.take_due();
        h.in_flight.extend(due);
      },
      | "cancelTimer" => h.timers.cancel(KEY),
      | "deliverTimerMsg" => {
        let firing = h.in_flight.pop_front().expect("a timer message in flight");
        h.timer_registry.deliver(firing, &mut h.timer_interpreter, 1_000);
      },
      | "keepAliveInject" => {
        h.advance(KEEP_ALIVE);
        h.keep_alive_registry.fire_due(&mut h.keep_alive_interpreter, 1_000);
      },
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }
    let slot = h.timer_registry.slot(TIMED_STAGE, KEY).unwrap_or_default();
    let actual = Snapshot {
      timer_gen: slot.generation(),
      active_gen: slot.active_generation(),
      timer_active: h.timers.is_active(KEY),
      pending_msg_gen: h.in_flight.front().map_or(0, |firing| firing.generation()),
      on_timer_calls: h.on_timer_calls.load(Ordering::SeqCst),
      injected_keep_alive_count: h.injected.load(Ordering::SeqCst),
    };
    if actual != row.state {
      return Err(Box::new(Divergence { step: idx, action: row.action.clone(), actual, expected: row.state.clone() }));
    }
  }
  Ok(())
}

fn first_divergence(original: &[TraceRow], mutant: &[TraceRow]) -> usize {
  original
    .iter()
    .zip(mutant)
    .position(|(original, mutant)| original.action != mutant.action || original.state != mutant.state)
    .expect("the mutant run departs from the original model")
}

#[test]
fn stream_timers_timeout_runs_replay_on_registry() {
  let traces: BTreeMap<String, Vec<TraceRow>> = serde_json::from_str(include_str!("stream_timers_timeout_traces.json"))
    .expect("decode stream_timers_timeout_traces.json");
  assert_eq!(traces.len(), 1);
  for (run_name, rows) in &traces {
    if let Err(divergence) = replay_run(run_name, rows) {
      panic!("{run_name}: {divergence:?}");
    }
  }
}

#[test]
fn stream_timers_timeout_rejects_stale_generation_mutant() {
  // Negative control (bugAcceptStaleTimerGen): the mutant spec runs onTimer for a cancelled
  // timer's in-flight message; the registry drops it, so the replay must reject the trace.
  let original: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("stream_timers_timeout_traces.json"))
      .expect("decode stream_timers_timeout_traces.json");
  let mutant: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("stream_timers_timeout_accept_stale_traces.json"))
      .expect("decode stream_timers_timeout_accept_stale_traces.json");
  assert!(!mutant.is_empty());
  for (run_name, rows) in &mutant {
    let model = &original[run_name];
    let step = first_divergence(model, rows);
    let divergence = replay_run(run_name, rows).expect_err("the registry follows the accept_stale mutant");
    assert_eq!((divergence.step, divergence.action.as_str()), (step, "deliverTimerMsg"), "{run_name}");
    assert_eq!(divergence.actual, model[step].state, "{run_name}: state of the original model");
    assert_eq!(divergence.expected, rows[step].state, "{run_name}: state of the mutant");
    assert_eq!(
      divergence.actual,
      Snapshot { on_timer_calls: divergence.expected.on_timer_calls - 1, ..divergence.expected.clone() },
      "{run_name}: the registry drops the stale firing"
    );
  }

  // Negative control: once the stage stops, its timers are released and its handler is dropped.
  let mut h = Harness::new();
  h.timers.schedule_once(KEY, Duration::from_millis(5)).expect("the timer is scheduled");
  assert_eq!(h.timer_registry.queued(), 1);
  h.timer_interpreter.finish();
  assert_eq!(h.timer_registry.queued(), 0, "postStop cancels the stage's timers");
  assert!(!h.timer_registry.has_handler(TIMED_STAGE), "postStop drops the onTimer handler");
  assert_eq!(Arc::strong_count(&h.on_timer_calls), 1, "no reference cycle keeps the handler alive");
  let weak = Arc::downgrade(&h.on_timer_calls);
  drop(h);
  assert!(weak.upgrade().is_none(), "dropping the stream frees the timed stage's state");
}

struct ResubmitAtOnce {
  timers: StageTimers,
  fired: Arc<AtomicUsize>,
}

impl TimerHandler for ResubmitAtOnce {
  fn on_timer(&mut self, _cx: &mut StageContext<'_>, key: TimerKey) -> Result<(), StreamError> {
    self.fired.fetch_add(1, Ordering::SeqCst);
    self.timers.schedule_once(key, Duration::ZERO).map_err(StreamError::from_error)
  }
}

#[test]
fn fire_due_returns_after_one_batch_when_a_callback_resubmits_a_due_timer() {
  // Review of #2345: a callback that schedules a timer already due must not keep `fire_due`
  // from returning; the resubmitted timer fires on the next call.
  let clock = Arc::new(ManualClock(AtomicU64::new(1_000_000_000)));
  let registry = StageTimerRegistry::new(SharedClock::new(clock));
  let fired = Arc::new(AtomicUsize::new(0));
  let mut upstream = StageLogic::new(vec![], vec![0]);
  upstream.set_out_handler(0, Box::new(Silent));
  let mut timed = StageLogic::new(vec![0], vec![]);
  timed.set_in_handler(0, Box::new(Counting(Arc::new(AtomicUsize::new(0)))));
  let timers = registry.stage_timers(TIMED_STAGE);
  registry.install(&mut timed, TIMED_STAGE, Box::new(ResubmitAtOnce { timers: timers.clone(), fired: fired.clone() }));
  let mut interpreter = GraphInterpreter::new(vec![upstream, timed], vec![Connection::new(Some((0, 0)), Some((1, 0)))]);
  interpreter.init();
  timers.schedule_once(KEY, Duration::ZERO).expect("the timer is scheduled");
  assert_eq!(registry.fire_due(&mut interpreter, 1_000), 1);
  assert_eq!(registry.fire_due(&mut interpreter, 1_000), 1);
  assert_eq!(fired.load(Ordering::SeqCst), 2);
}
