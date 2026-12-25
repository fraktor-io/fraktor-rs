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

//! 1:1 MBT replay of the RetryFlow runs of
//! `crates/stream/kernel/specs/interface/restart_retry_backoff_contract.qnt` against `RetryFlowCoordinator`
//! between four probes on `GraphInterpreter` (#1893).
//!
//! The replay observes the coordinator from outside: an element is in progress from the
//! push into the inner flow until its result leaves externally, and `retryNo` counts the
//! retries planned for it (pushes into the inner flow after the first, plus a pending retry
//! timer). The restart runs of the spec wait for `RestartSource` / `RestartFlow` /
//! `RestartSink` (#1895).

extern crate fraktor_actor;

use std::{
  collections::BTreeMap,
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc, Mutex,
  },
  time::Duration,
};

use fraktor_actor_port::Clock;
use fraktor_stream_kernel::{
  async_time::{RetryFlowCoordinator, SharedClock, StageTimerRegistry},
  kernel::{
    error::StreamError,
    interpreter::{Connection, GraphInterpreter},
    shape::{InletId, OutletId},
    stage::{InHandler, OutHandler, StageContext, StageLogic},
  },
};
use serde::Deserialize;

const MAX_RETRIES: i32 = 2;
const EXTERNAL_IN: usize = 0;
const COORDINATOR: usize = 1;
const INTERNAL_OUT: usize = 2;
const INTERNAL_IN: usize = 3;
const EXTERNAL_OUT: usize = 4;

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
  elem_in_progress: bool,
  retry_no: i64,
  ext_upstream_closed: bool,
  retry_stage_failed: bool,
  retry_stage_completed: bool,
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
  internal_pushes: Vec<&'static str>,
  external_results: usize,
  failed: bool,
  completed: bool,
}

struct Publisher;

impl OutHandler for Publisher {
  fn on_pull(&mut self, _cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    Ok(())
  }
}

struct InternalSink(Arc<Mutex<Observed>>);

impl InHandler for InternalSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let element: &'static str = cx.grab(InletId::new(0))?;
    self.0.lock().expect("observed").internal_pushes.push(element);
    cx.pull(InletId::new(0)).map_err(|e| StreamError::from_message(format!("{e:?}")))
  }
}

struct ExternalSink(Arc<Mutex<Observed>>);

impl InHandler for ExternalSink {
  fn on_push(&mut self, cx: &mut StageContext<'_>) -> Result<(), StreamError> {
    let _result: &'static str = cx.grab(InletId::new(0))?;
    self.0.lock().expect("observed").external_results += 1;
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

struct Bench {
  interpreter: GraphInterpreter,
  registry: StageTimerRegistry,
  clock: Arc<ManualClock>,
  observed: Arc<Mutex<Observed>>,
  accepted: usize,
}

impl Bench {
  fn new() -> Self {
    let clock = Arc::new(ManualClock(AtomicU64::new(1_000_000_000)));
    let registry = StageTimerRegistry::new(SharedClock::new(clock.clone()));
    let observed = Arc::new(Mutex::new(Observed::default()));
    let mut external_in = StageLogic::new(vec![], vec![0]);
    external_in.set_out_handler(0, Box::new(Publisher));
    let coordinator = RetryFlowCoordinator::new(
      Duration::from_millis(10),
      Duration::from_secs(1),
      0.0,
      MAX_RETRIES,
      |_: &&'static str, result: &&'static str| if *result == "retry" { Some("again") } else { None },
    )
    .build_stage_logic(COORDINATOR, [0, 2], [1, 3], &registry);
    let mut internal_out = StageLogic::new(vec![1], vec![]);
    internal_out.set_in_handler(0, Box::new(InternalSink(observed.clone())));
    let mut internal_in = StageLogic::new(vec![], vec![2]);
    internal_in.set_out_handler(0, Box::new(Publisher));
    let mut external_out = StageLogic::new(vec![3], vec![]);
    external_out.set_in_handler(0, Box::new(ExternalSink(observed.clone())));
    let mut interpreter = GraphInterpreter::new(
      vec![external_in, coordinator, internal_out, internal_in, external_out],
      vec![
        Connection::new(Some((EXTERNAL_IN, 0)), Some((COORDINATOR, 0))),
        Connection::new(Some((COORDINATOR, 0)), Some((INTERNAL_OUT, 0))),
        Connection::new(Some((INTERNAL_IN, 0)), Some((COORDINATOR, 1))),
        Connection::new(Some((COORDINATOR, 1)), Some((EXTERNAL_OUT, 0))),
      ],
    );
    interpreter.init();
    for sink in [INTERNAL_OUT, EXTERNAL_OUT] {
      interpreter.with_stage_context(sink, |cx| cx.pull(InletId::new(0))).expect("sink").expect("pull");
    }
    interpreter.execute(1_000);
    Self { interpreter, registry, clock, observed, accepted: 0 }
  }

  fn send(&mut self, stage: usize, element: &'static str) {
    self
      .interpreter
      .with_stage_context(stage, |cx| cx.push(OutletId::new(0), element))
      .expect("publisher")
      .expect("push");
    self.interpreter.execute(1_000);
  }

  fn fire_retry_timer(&mut self) {
    if let Some(deadline) = self.registry.next_deadline() {
      let now = self.registry.clock().now_nanos();
      self.clock.0.fetch_add(deadline.wrapping_sub(now).max(0).unsigned_abs(), Ordering::SeqCst);
      self.registry.fire_due(&mut self.interpreter, 1_000);
    }
  }

  fn in_progress(&self) -> bool {
    let observed = self.observed.lock().expect("observed");
    self.accepted > observed.external_results && !observed.failed
  }

  fn retry_no(&self) -> i64 {
    if !self.in_progress() {
      return 0;
    }
    let pushes = self.observed.lock().expect("observed").internal_pushes.len() as i64;
    let timer_pending = i64::from(self.registry.queued() > 0);
    let first_push_of_current = self.accepted as i64 - 1;
    pushes - first_push_of_current - 1 + timer_pending
  }
}

fn replay_run(run_name: &str, rows: &[TraceRow]) -> Result<(), Box<Divergence>> {
  let mut bench = Bench::new();
  let mut external_closed = false;
  for (idx, row) in rows.iter().enumerate() {
    match row.action.as_str() {
      | "init" => {},
      | "retryPushExternal" => {
        bench.accepted += 1;
        bench.send(EXTERNAL_IN, "element");
      },
      | "retryPlanAnother" => bench.send(INTERNAL_IN, "retry"),
      | "retryEmitResult" => {
        bench.fire_retry_timer();
        bench.send(INTERNAL_IN, "result");
      },
      | "retryExternalUpstreamFinish" => {
        external_closed = true;
        bench.interpreter.with_stage_context(EXTERNAL_IN, |cx| cx.complete(OutletId::new(0)));
        bench.interpreter.execute(1_000);
      },
      | "retrySpuriousInnerPush" => bench.send(INTERNAL_IN, "spurious"),
      | other => panic!("{run_name} step {idx}: unexpected Quint action: {other}"),
    }
    assert!(row.state.retry_no <= i64::from(MAX_RETRIES), "{run_name} step {idx}: retryNo within maxRetries");
    let observed = bench.observed.lock().expect("observed");
    let (failed, completed) = (observed.failed, observed.completed);
    drop(observed);
    let actual = Snapshot {
      elem_in_progress: bench.in_progress(),
      retry_no: bench.retry_no(),
      ext_upstream_closed: external_closed,
      retry_stage_failed: failed,
      retry_stage_completed: completed,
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
fn restart_retry_backoff_runs_replay_on_retry_coordinator() {
  let traces: BTreeMap<String, Vec<TraceRow>> = serde_json::from_str(include_str!("restart_retry_backoff_traces.json"))
    .expect("decode restart_retry_backoff_traces.json");
  assert_eq!(traces.len(), 2);
  for (run_name, rows) in &traces {
    if let Err(divergence) = replay_run(run_name, rows) {
      panic!("{run_name}: {divergence:?}");
    }
  }
}

#[test]
fn restart_retry_backoff_rejects_complete_in_progress_mutant() {
  // Negative control (bugCompleteWhileRetryInProgress): the mutant spec completes when
  // external upstream finishes during a retry; the coordinator waits for the result.
  let original: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("restart_retry_backoff_traces.json"))
      .expect("decode restart_retry_backoff_traces.json");
  let mutant: BTreeMap<String, Vec<TraceRow>> =
    serde_json::from_str(include_str!("restart_retry_backoff_complete_in_progress_traces.json"))
      .expect("decode restart_retry_backoff_complete_in_progress_traces.json");
  assert!(!mutant.is_empty());
  for (run_name, rows) in &mutant {
    let model = &original[run_name];
    let step = first_divergence(model, rows);
    let divergence = replay_run(run_name, rows).expect_err("the coordinator follows the complete_in_progress mutant");
    assert_eq!((divergence.step, divergence.action.as_str()), (step, "retryExternalUpstreamFinish"), "{run_name}");
    assert_eq!(divergence.actual, model[step].state, "{run_name}: state of the original model");
    assert_eq!(divergence.expected, rows[step].state, "{run_name}: state of the mutant");
    assert_eq!(
      divergence.actual,
      Snapshot { retry_stage_completed: false, ..divergence.expected.clone() },
      "{run_name}: the coordinator waits for the retry in progress"
    );
  }

  // Negative control (bugRetryBeyondMaxRetries): after maxRetries retries the result is
  // emitted without asking decideRetry again.
  let mut bench = Bench::new();
  bench.accepted += 1;
  bench.send(EXTERNAL_IN, "element");
  for _ in 0..MAX_RETRIES {
    bench.send(INTERNAL_IN, "retry");
    bench.fire_retry_timer();
  }
  bench.send(INTERNAL_IN, "retry");
  assert_eq!(bench.observed.lock().expect("observed").external_results, 1, "the exhausted retry is emitted");
  assert_eq!(bench.registry.queued(), 0, "no retry beyond maxRetries is scheduled");
}
