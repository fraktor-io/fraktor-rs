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

//! 1:1 MBT replay of `crates/stream/kernel/specs/interface/stream_timeout_stages_contract.qnt` against
//! `InitialTimeoutStage`, `CompletionTimeoutStage`, `IdleTimeoutStage`,
//! `BackpressureTimeoutStage` and `InitialDelayStage` on the real `GraphInterpreter` and
//! `StageTimerRegistry` (#1272).
//!
//! One model tick is one check interval of the 300 ms timeout (100 ms), so the replay moves
//! the manual clock by 100 ms and fires the due timers once per `tick`. Downstream demand is
//! a model action: the downstream stage pulls only on `downstreamPull`. The replay sees what
//! the stages show: the elements downstream received, the tick at which downstream saw the
//! failure and its `StreamTimeoutKind`, the completion, and whether upstream was pulled.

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
    timers::{
      BackpressureTimeoutStage, CompletionTimeoutStage, IdleTimeoutStage, InitialDelayStage, InitialTimeoutStage,
      StreamTimeoutError, StreamTimeoutKind,
    },
    SharedClock, StageTimerRegistry,
  },
  kernel::{
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    shape::{InletId, OutletId},
    stage::{InHandler, OutHandler, StageContext, StageLogic},
  },
};
use serde::Deserialize;

const TIMEOUT: Duration = Duration::from_millis(300);
const TICK: Duration = Duration::from_millis(100);
const START_NANOS: u64 = 1_000_000_000;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TraceRow {
  action: String,
  stage: i64,
  now: i64,
  emitted: i64,
  failed_at: i64,
  completed: bool,
  upstream_pulled: bool,
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
struct Snapshot {
  now: i64,
  emitted: i64,
  failed_at: i64,
  failure_stage: Option<i64>,
  completed: bool,
  upstream_pulled: bool,
}

impl Snapshot {
  fn of(row: &TraceRow) -> Self {
    Self {
      now: row.now,
      emitted: row.emitted,
      failed_at: row.failed_at,
      failure_stage: (row.failed_at >= 0).then_some(row.stage),
      completed: row.completed,
      upstream_pulled: row.upstream_pulled,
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
  failure: Option<StreamTimeoutKind>,
  other_failure: Option<String>,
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
    Ok(())
  }

  fn on_upstream_finish(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    self.0.lock().expect("observed").completed = true;
    Ok(())
  }

  fn on_upstream_failure(&mut self, _cx: &mut StageContext<'_>, error: StreamError) -> Result<(), StreamError> {
    let mut observed = self.0.lock().expect("observed");
    match error.downcast_ref::<StreamTimeoutError>() {
      | Some(timeout) => observed.failure = Some(timeout.kind()),
      | None => observed.other_failure = Some(format!("{error:?}")),
    }
    Ok(())
  }
}

/// The model's stage index of a timeout kind.
fn stage_of(kind: StreamTimeoutKind) -> i64 {
  match kind {
    | StreamTimeoutKind::Initial => 0,
    | StreamTimeoutKind::Completion => 1,
    | StreamTimeoutKind::Idle => 2,
    | StreamTimeoutKind::Backpressure => 3,
  }
}

fn build_stage(stage: i64, registry: &StageTimerRegistry) -> StageLogic {
  match stage {
    | 0 => InitialTimeoutStage::new(TIMEOUT).build_stage_logic(1, 0, 1, registry),
    | 1 => CompletionTimeoutStage::new(TIMEOUT).build_stage_logic(1, 0, 1, registry),
    | 2 => IdleTimeoutStage::new(TIMEOUT).build_stage_logic(1, 0, 1, registry),
    | 3 => BackpressureTimeoutStage::new(TIMEOUT).build_stage_logic(1, 0, 1, registry),
    | 4 => InitialDelayStage::new(TIMEOUT).build_stage_logic(1, 0, 1, registry),
    | other => panic!("unknown model stage {other}"),
  }
}

struct Harness {
  interpreter: GraphInterpreter,
  registry: StageTimerRegistry,
  clock: Arc<ManualClock>,
  observed: Arc<Mutex<Observed>>,
  ticks: i64,
  failed_at: i64,
}

impl Harness {
  fn new(stage: i64) -> Self {
    assert_eq!(IdleTimeoutStage::check_interval(TIMEOUT), TICK, "one model tick is one check interval");
    let clock = Arc::new(ManualClock(AtomicU64::new(START_NANOS)));
    let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let observed = Arc::new(Mutex::new(Observed::default()));
    let mut upstream = StageLogic::new(vec![], vec![0]);
    upstream.set_out_handler(0, Box::new(Upstream(observed.clone())));
    let timed = build_stage(stage, &registry);
    let mut downstream = StageLogic::new(vec![1], vec![]);
    downstream.set_in_handler(0, Box::new(Downstream(observed.clone())));
    let mut interpreter = GraphInterpreter::new(
      vec![upstream, timed, downstream],
      vec![Connection::new(Some((0, 0)), Some((1, 0))), Connection::new(Some((1, 0)), Some((2, 0)))],
    );
    interpreter.init();
    interpreter.execute(1_000);
    Self { interpreter, registry, clock, observed, ticks: 0, failed_at: -1 }
  }

  fn downstream_pull(&mut self) {
    self.interpreter.with_stage_context(2, |cx| cx.pull(InletId::new(0))).expect("downstream").expect("pull");
    self.interpreter.execute(1_000);
  }

  fn upstream_push(&mut self, element: i32) {
    let pulled = mem::take(&mut self.observed.lock().expect("observed").pulled);
    assert!(pulled, "the stage must have pulled upstream before the push");
    self.interpreter.with_stage_context(0, |cx| cx.push(OutletId::new(0), element)).expect("upstream").expect("push");
    self.interpreter.execute(1_000);
  }

  fn upstream_finish(&mut self) {
    self.interpreter.with_stage_context(0, |cx| cx.complete(OutletId::new(0))).expect("upstream");
    self.interpreter.execute(1_000);
  }

  fn tick(&mut self) {
    self.clock.0.fetch_add(u64::try_from(TICK.as_nanos()).expect("small"), Ordering::SeqCst);
    self.ticks += 1;
    self.registry.fire_due(&mut self.interpreter, 1_000);
  }

  fn snapshot(&mut self) -> Snapshot {
    let observed = self.observed.lock().expect("observed");
    assert_eq!(observed.other_failure, None, "the stages fail only with a StreamTimeoutError");
    if observed.failure.is_some() && self.failed_at < 0 {
      self.failed_at = self.ticks;
    }
    Snapshot {
      now: self.ticks,
      emitted: observed.emitted,
      failed_at: self.failed_at,
      failure_stage: observed.failure.map(stage_of),
      completed: observed.completed,
      upstream_pulled: observed.pulled,
    }
  }
}

fn start_stage(action: &str) -> i64 {
  action
    .strip_prefix("start(")
    .and_then(|rest| rest.strip_suffix(')'))
    .and_then(|stage| stage.parse().ok())
    .unwrap_or_else(|| panic!("the first action starts a stage: {action}"))
}

fn replay_run(run_name: &str, rows: &[TraceRow]) -> Result<(), Box<Divergence>> {
  let stage = start_stage(&rows[0].action);
  let mut h = Harness::new(stage);
  let mut next_element = 1;
  for (idx, row) in rows.iter().enumerate() {
    assert_eq!(row.stage, stage, "{run_name} step {idx}: the stage stays the one the run started");
    match row.action.as_str() {
      | action if action.starts_with("start(") => assert_eq!(idx, 0, "{run_name}: start is the first step"),
      | "downstreamPull" => h.downstream_pull(),
      | "upstreamPush" => {
        h.upstream_push(next_element);
        next_element += 1;
      },
      | "upstreamFinish" => h.upstream_finish(),
      | "tick" => h.tick(),
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }
    let actual = h.snapshot();
    let expected = Snapshot::of(row);
    if actual != expected {
      return Err(Box::new(Divergence { step: idx, action: row.action.clone(), actual, expected }));
    }
  }
  Ok(())
}

fn load(json: &str, name: &str) -> BTreeMap<String, Vec<TraceRow>> {
  serde_json::from_str(json).unwrap_or_else(|error| panic!("decode {name}: {error}"))
}

fn first_divergence(original: &[TraceRow], mutant: &[TraceRow]) -> usize {
  original
    .iter()
    .zip(mutant)
    .position(|(original, mutant)| original.action != mutant.action || Snapshot::of(original) != Snapshot::of(mutant))
    .expect("the mutant run departs from the original model")
}

#[test]
fn stream_timeout_stages_replay_on_interpreter() {
  let traces = load(include_str!("stream_timeout_stages_traces.json"), "stream_timeout_stages_traces.json");
  assert_eq!(traces.len(), 8);
  let mut stages: Vec<i64> = traces.values().map(|rows| start_stage(&rows[0].action)).collect();
  stages.sort_unstable();
  stages.dedup();
  assert_eq!(stages.len(), 5, "every stage has a run");
  for (run_name, rows) in &traces {
    if let Err(divergence) = replay_run(run_name, rows) {
      panic!("{run_name}: {divergence:?}");
    }
  }
}

/// Replays `mutant` and checks that the real stage departs from it at the step where the
/// mutant departs from the original model, showing the original model's state there.
fn assert_rejects(mutant_name: &str, mutant: &BTreeMap<String, Vec<TraceRow>>, action: &str) -> Vec<Divergence> {
  let original = load(include_str!("stream_timeout_stages_traces.json"), "stream_timeout_stages_traces.json");
  assert_eq!(mutant.len(), 1, "{mutant_name}: one run per mutant");
  let mut divergences = Vec::new();
  for (run_name, rows) in mutant {
    let model = &original[run_name];
    let step = first_divergence(model, rows);
    let divergence = *replay_run(run_name, rows).expect_err("the real stage does not follow the mutant");
    assert_eq!(
      (divergence.step, divergence.action.as_str()),
      (step, action),
      "{mutant_name}/{run_name}: the replay departs at the mutant's step"
    );
    assert_eq!(divergence.actual, Snapshot::of(&model[step]), "{mutant_name}/{run_name} step {step}: original model");
    assert_eq!(divergence.expected, Snapshot::of(&rows[step]), "{mutant_name}/{run_name} step {step}: mutant");
    divergences.push(divergence);
  }
  divergences
}

#[test]
fn stream_timeout_stages_rejects_each_mutant() {
  // initial_early: the mutant fails the initial timeout at tick 2; the stage fails at tick 3.
  let initial = load(
    include_str!("stream_timeout_stages_initial_early_traces.json"),
    "stream_timeout_stages_initial_early_traces.json",
  );
  for d in assert_rejects("initial_early", &initial, "tick") {
    assert_eq!((d.step, d.actual.now), (3, 2), "initial_early: departs at tick 2");
    assert_eq!(
      (d.actual.failed_at, d.actual.failure_stage, d.expected.failed_at, d.expected.failure_stage),
      (-1, None, 2, Some(0)),
      "initial_early step 3 tick: failedAt is -1 on the stage, 2 on the mutant"
    );
  }

  // completion_early: the mutant fails the completion timeout at tick 2; the stage fails at tick 3.
  let completion = load(
    include_str!("stream_timeout_stages_completion_early_traces.json"),
    "stream_timeout_stages_completion_early_traces.json",
  );
  for d in assert_rejects("completion_early", &completion, "tick") {
    assert_eq!((d.step, d.actual.now), (5, 2), "completion_early: departs at tick 2");
    assert_eq!(
      (d.actual.failed_at, d.actual.failure_stage, d.expected.failed_at, d.expected.failure_stage),
      (-1, None, 2, Some(1)),
      "completion_early step 5 tick: failedAt is -1 on the stage, 2 on the mutant"
    );
  }

  // idle_at_deadline: the mutant fails at the idle deadline (tick 4); the stage waits until it passed.
  let idle = load(
    include_str!("stream_timeout_stages_idle_at_deadline_traces.json"),
    "stream_timeout_stages_idle_at_deadline_traces.json",
  );
  for d in assert_rejects("idle_at_deadline", &idle, "tick") {
    assert_eq!((d.step, d.actual.now), (7, 4), "idle_at_deadline: departs at tick 4, the deadline");
    assert_eq!(
      (d.actual.failed_at, d.actual.failure_stage, d.expected.failed_at, d.expected.failure_stage),
      (-1, None, 4, Some(2)),
      "idle_at_deadline step 7 tick: failedAt is -1 on the stage, 4 on the mutant"
    );
  }

  // backpressure_ignores_pull: the mutant keeps waiting for demand after the pull and fails at
  // tick 4; the pull stops the stage from waiting, so it never fails.
  let backpressure = load(
    include_str!("stream_timeout_stages_backpressure_ignores_pull_traces.json"),
    "stream_timeout_stages_backpressure_ignores_pull_traces.json",
  );
  for d in assert_rejects("backpressure_ignores_pull", &backpressure, "tick") {
    assert_eq!((d.step, d.actual.now), (7, 4), "backpressure_ignores_pull: departs at tick 4");
    assert_eq!(
      (d.actual.failed_at, d.actual.failure_stage, d.expected.failed_at, d.expected.failure_stage),
      (-1, None, 4, Some(3)),
      "backpressure_ignores_pull step 7 tick: failedAt is -1 on the stage, 4 on the mutant"
    );
  }

  // delay_opens_early: the mutant pulls upstream on the first downstream pull; the stage holds
  // the pull until its delay passed.
  let delay = load(
    include_str!("stream_timeout_stages_delay_opens_early_traces.json"),
    "stream_timeout_stages_delay_opens_early_traces.json",
  );
  for d in assert_rejects("delay_opens_early", &delay, "downstreamPull") {
    assert_eq!((d.step, d.actual.now), (1, 0), "delay_opens_early: departs at the first pull");
    assert_eq!(
      (d.actual.upstream_pulled, d.expected.upstream_pulled),
      (false, true),
      "delay_opens_early step 1 downstreamPull: upstreamPulled is false on the stage, true on the mutant"
    );
  }
}
