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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/throttle_token_bucket_contract.qnt`
//! against `ThrottleStage`, `StageTimerRegistry` and `GraphInterpreter` (#1893).
//!
//! The spec's `tokens` is the bucket's private balance; the replay checks it through what
//! it decides: an element pushed with a token left is emitted at once, one pushed with none
//! waits for the timer (shaping) or fails the stage (enforcing), and `refillToken` is one
//! token period on the clock.

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  mem,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_port::Clock;
use fraktor_stream_kernel::{
  async_time::{
    throttle::{ThrottleMode, ThrottleStage},
    SharedClock, StageTimerRegistry,
  },
  kernel::{
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    shape::{InletId, OutletId},
    stage::{InHandler, OutHandler, StageContext, StageLogic},
    supervision::SupervisionDecider,
  },
};
use serde::Deserialize;

const TOKEN_PERIOD: Duration = Duration::from_millis(100);
const BURST_CAP: i32 = 2;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  mode: i64,
  tokens: i64,
  timer_active: bool,
  has_delayed_elem: bool,
  upstream_closed: bool,
  stage_failed: bool,
  stage_completed: bool,
  emitted_count: i64,
}

/// The state variables of the model that the stage shows; `tokens` stays inside the token bucket.
#[derive(Debug, PartialEq, Eq)]
struct Snapshot {
  mode: i64,
  emitted_count: i64,
  timer_active: bool,
  has_delayed_elem: bool,
  upstream_closed: bool,
  stage_failed: bool,
  stage_completed: bool,
}

impl Snapshot {
  fn of(row: &TraceRow) -> Self {
    Self {
      mode: row.mode,
      emitted_count: row.emitted_count,
      timer_active: row.timer_active,
      has_delayed_elem: row.has_delayed_elem,
      upstream_closed: row.upstream_closed,
      stage_failed: row.stage_failed,
      stage_completed: row.stage_completed,
    }
  }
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

#[derive(Default)]
struct Observed {
  pulled: bool,
  emitted: i64,
  completed: bool,
  failed: bool,
}

struct Upstream(Arc<Mutex<Observed>>);

impl OutHandler for Upstream {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("observed").pulled = true;
    Ok(())
  }
}

struct Downstream(Arc<Mutex<Observed>>);

impl InHandler for Downstream {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _element: i32 = cx.grab(InletId::new(0))?;
    self.0.lock().expect("observed").emitted += 1;
    cx.pull(InletId::new(0)).map_err(|e| StreamError::from_message(format!("{e:?}")))
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("observed").completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, _error: StreamError) -> Result<(), StreamError> {
    self.0.lock().expect("observed").failed = true;
    Ok(())
  }
}

struct Harness {
  interpreter: GraphInterpreter,
  registry: StageTimerRegistry,
  clock: Arc<ManualClock>,
  observed: Arc<Mutex<Observed>>,
}

impl Harness {
  fn new(mode: ThrottleMode) -> Self {
    let clock = Arc::new(ManualClock(AtomicU64::new(1_000_000_000)));
    let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let observed = Arc::new(Mutex::new(Observed::default()));
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream(observed.clone())));
    let throttle = ThrottleStage::new(
      1,
      TOKEN_PERIOD,
      BURST_CAP,
      |n: &i32| if *n < 0 { Err(StreamError::from_message("cost")) } else { Ok(1) },
      mode,
    )
    .expect("valid rate")
    .with_supervision_decider(SupervisionDecider::resuming())
    .build_stage_logic(1, 0, 1, &registry)
    .expect("throttle logic");
    let mut downstream = StageLogic::new(vec![1], vec![]);
    downstream.set_in_handler(0, Box::new(Downstream(observed.clone())));
    let mut interpreter = GraphInterpreter::new(
      vec![upstream, throttle, downstream],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    interpreter.init();
    interpreter.with_stage_context(2, |cx| cx.pull(InletId::new(0))).expect("downstream").expect("pull");
    interpreter.execute(1_000);
    Self { interpreter, registry, clock, observed }
  }

  fn push(&mut self, element: i32) {
    let pulled = mem::take(&mut self.observed.lock().expect("observed").pulled);
    assert!(pulled, "throttle must have pulled before the push");
    self.interpreter.with_stage_context(0, |cx| cx.push(OutletId::new(0), element)).expect("upstream").expect("push");
    self.interpreter.execute(1_000);
  }

  fn advance(&mut self, by: Duration) {
    self.clock.0.fetch_add(u64::try_from(by.as_nanos()).expect("small"), Ordering::SeqCst);
    self.registry.fire_due(&mut self.interpreter, 1_000);
  }

  fn timer_active(&self) -> bool {
    self.registry.queued() > 0
  }
}

fn replay_run(run_name: &str, rows: &[TraceRow]) -> Result<(), Box<Divergence>> {
  let mode = if rows.iter().any(|row| row.action == "selectEnforcingMode") {
    ThrottleMode::Enforcing
  } else {
    ThrottleMode::Shaping
  };
  let mut h = Harness::new(mode);
  // The mode is a construction parameter; `selectEnforcingMode` happens before any element,
  // where both modes behave alike, so the replay builds the stage in the run's final mode.
  let mut selected = ThrottleMode::Shaping;
  let mut next_element = 1;
  let mut upstream_finished = false;
  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" => {},
      | "selectEnforcingMode" => {
        assert_eq!(h.observed.lock().expect("observed").emitted, 0, "mode is chosen before any element");
        selected = mode;
      },
      | "pushWithinBudget" | "pushOverBudget" => {
        h.push(next_element);
        next_element += 1;
      },
      | "costFnResumeSkip" => h.push(-1),
      | "refillToken" => h.advance(TOKEN_PERIOD),
      | "onUpstreamFinish" => {
        upstream_finished = h.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0))).is_some();
        h.interpreter.execute(1_000);
      },
      | "onTimerEmit" => {
        let deadline = h.registry.next_deadline().expect("timer queued");
        let now = h.registry.clock().now_nanos();
        h.advance(Duration::from_nanos(deadline.wrapping_sub(now).max(0).unsigned_abs()));
      },
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }
    assert!((0..=i64::from(BURST_CAP)).contains(&row.tokens), "{run_name} step {idx}: tokens within the burst");
    let observed = h.observed.lock().expect("observed");
    let actual = Snapshot {
      mode: i64::from(selected == ThrottleMode::Enforcing),
      emitted_count: observed.emitted,
      timer_active: h.timer_active(),
      has_delayed_elem: h.timer_active(),
      upstream_closed: upstream_finished,
      stage_failed: observed.failed,
      stage_completed: observed.completed,
    };
    drop(observed);
    let expected = Snapshot::of(row);
    if actual != expected {
      return Err(Box::new(Divergence { step: idx, action: row.action.clone(), actual, expected }));
    }
  }
  Ok(())
}

fn first_divergence(original: &[TraceRow], mutant: &[TraceRow]) -> usize {
  original
    .iter()
    .zip(mutant)
    .position(|(original, mutant)| original.action != mutant.action || Snapshot::of(original) != Snapshot::of(mutant))
    .expect("the mutant run departs from the original model")
}

#[test]
fn throttle_token_bucket_runs_replay_on_interpreter() {
  let traces: BTreeMap<String, Vec<TraceRow>> = serde_json::from_str(include_str!("throttle_token_bucket_traces.json"))
    .expect("decode throttle_token_bucket_traces.json");
  assert_eq!(traces.len(), 2);
  for (run_name, rows) in &traces {
    if let Err(divergence) = replay_run(run_name, rows) {
      panic!("{run_name}: {divergence:?}");
    }
  }
}

#[test]
fn throttle_token_bucket_rejects_enforcing_delay_mutant() {
  // Negative control: the mutant spec delays in enforcing mode instead of failing
  // (`bugEnforcingDelaysInsteadOfFail`); the real stage fails, so the replay must reject it.
  let original: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("throttle_token_bucket_traces.json"))
      .expect("decode throttle_token_bucket_traces.json");
  let mutant: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("throttle_token_bucket_enforcing_delays_traces.json"))
      .expect("decode throttle_token_bucket_enforcing_delays_traces.json");
  assert!(!mutant.is_empty());
  for (run_name, rows) in &mutant {
    let model = &original[run_name];
    let step = first_divergence(model, rows);
    let divergence = replay_run(run_name, rows).expect_err("the stage follows the enforcing_delays mutant");
    assert_eq!((divergence.step, divergence.action.as_str()), (step, "pushOverBudget"), "{run_name}");
    assert_eq!(divergence.actual, Snapshot::of(&model[step]), "{run_name}: state of the original model");
    assert_eq!(divergence.expected, Snapshot::of(&rows[step]), "{run_name}: state of the mutant");
    assert_eq!(
      divergence.actual,
      Snapshot { timer_active: false, has_delayed_elem: false, stage_failed: true, ..divergence.expected },
      "{run_name}: the enforcing stage fails instead of delaying"
    );
  }

  // Negative control (bugCompleteBeforeDelayedElemEmitted): an upstream finish while an
  // element is delayed does not complete the stage until the timer pushes the element.
  let mut h = Harness::new(ThrottleMode::Shaping);
  h.push(1);
  h.push(2);
  h.push(3);
  assert!(h.timer_active());
  h.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0)));
  h.interpreter.execute(1_000);
  assert!(!h.observed.lock().expect("observed").completed, "must wait for the delayed element");
  h.advance(TOKEN_PERIOD);
  let observed = h.observed.lock().expect("observed");
  assert_eq!(observed.emitted, 3);
  assert!(observed.completed);
}
