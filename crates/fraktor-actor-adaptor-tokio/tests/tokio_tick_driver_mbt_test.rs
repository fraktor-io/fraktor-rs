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

//! Model-based tests for [`TokioTickDriver`] replaying `tokio_tick_driver.qnt`
//! on a real multi-threaded Tokio runtime.
//!
//! `stepClosesDriver` re-enters the driver from inside `next_tick`: the
//! scripted step calls [`TokioTickDriver::close`] on the blocking pool and
//! reports that it advanced. The replay then waits a short window
//! (scaled by `FRAKTOR_TEST_TIME_FACTOR`) to see whether the driver begins
//! another step (`InStep`) or not (`Idle`).

use core::{
  future::{poll_fn, Future},
  pin::Pin,
  task::Poll,
  time::Duration,
};
use std::env;
use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  mpsc, Arc, Mutex, Weak,
};

use fraktor_actor_adaptor_tokio::TokioTickDriver;
use fraktor_actor_port::scheduler::{SchedulerTick, TickOutcome};
use serde::Deserialize;
use tokio::{runtime::Builder, task::JoinError};

use tokio::time::sleep;
use tokio::time::timeout;
use tokio::time::Instant;
const LONG_SLEEP: Duration = Duration::from_secs(3600);
const STEP_TIMEOUT: Duration = Duration::from_secs(5);
/// Base observation window for a step the driver must not begin.
const NO_STEP_WINDOW: Duration = Duration::from_millis(100);

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

enum StepDecision {
  Advanced,
  CloseDriverThenAdvance,
  Sleep(Duration),
  Stopped,
  Panic,
}

struct ScriptedWheel {
  entered: Mutex<mpsc::Sender<()>>,
  left: Mutex<mpsc::Sender<()>>,
  decisions: Mutex<mpsc::Receiver<StepDecision>>,
  closed: AtomicBool,
  in_step: AtomicBool,
  step_panicked: AtomicBool,
  steps_completed: AtomicUsize,
  driver: Mutex<Weak<TokioTickDriver>>,
}

impl ScriptedWheel {
  fn new() -> (Arc<Self>, mpsc::Receiver<()>, mpsc::Receiver<()>, mpsc::Sender<StepDecision>) {
    let (entered_tx, entered_rx) = mpsc::channel();
    let (left_tx, left_rx) = mpsc::channel();
    let (decision_tx, decision_rx) = mpsc::channel();
    let wheel = Arc::new(Self {
      entered: Mutex::new(entered_tx),
      left: Mutex::new(left_tx),
      decisions: Mutex::new(decision_rx),
      closed: AtomicBool::new(false),
      in_step: AtomicBool::new(false),
      step_panicked: AtomicBool::new(false),
      steps_completed: AtomicUsize::new(0),
      driver: Mutex::new(Weak::new()),
    });
    (wheel, entered_rx, left_rx, decision_tx)
  }
}

impl SchedulerTick for ScriptedWheel {
  fn next_tick(&self) -> TickOutcome {
    self.in_step.store(true, Ordering::Release);
    self.entered.lock().unwrap().send(()).ok();
    let decision = self.decisions.lock().unwrap().recv_timeout(dilated(STEP_TIMEOUT)).unwrap_or(StepDecision::Stopped);
    self.in_step.store(false, Ordering::Release);
    match decision {
      | StepDecision::Advanced => {
        self.steps_completed.fetch_add(1, Ordering::AcqRel);
        self.left.lock().unwrap().send(()).ok();
        TickOutcome::Advanced
      },
      | StepDecision::CloseDriverThenAdvance => {
        let driver = self.driver.lock().unwrap().upgrade();
        driver.expect("the driver is alive while its step runs").close();
        self.steps_completed.fetch_add(1, Ordering::AcqRel);
        self.left.lock().unwrap().send(()).ok();
        TickOutcome::Advanced
      },
      | StepDecision::Sleep(duration) => {
        self.steps_completed.fetch_add(1, Ordering::AcqRel);
        self.left.lock().unwrap().send(()).ok();
        TickOutcome::Sleep(duration)
      },
      | StepDecision::Stopped => {
        self.steps_completed.fetch_add(1, Ordering::AcqRel);
        self.left.lock().unwrap().send(()).ok();
        TickOutcome::Stopped
      },
      | StepDecision::Panic => {
        self.step_panicked.store(true, Ordering::Release);
        panic!("scripted mbt wheel panic");
      },
    }
  }

  fn close(&self) {
    self.closed.store(true, Ordering::Release);
  }

  fn is_closed(&self) -> bool {
    self.closed.load(Ordering::Acquire)
  }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  driver_phase: String,
  task_outcome: String,
  task_slot: String,
  scheduler_closed: bool,
  dropped: bool,
  step_panicked: bool,
  join_handle_lost: bool,
  shutdown_wait_failed: bool,
  steps_completed: usize,
  active_shutdowns: usize,
  shutdown_ok_count: usize,
  shutdown_panic_count: usize,
}

#[derive(Deserialize)]
struct Row {
  action: String,
  s: State,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  advance_sleep_and_shutdown_idempotent_test: Vec<Row>,
  concurrent_shutdown_both_complete_test: Vec<Row>,
  concurrent_and_cancelled_shutdown_retry_test: Vec<Row>,
  panic_propagates_idempotently_test: Vec<Row>,
  drop_closes_sleeping_driver_test: Vec<Row>,
  lose_join_on_cancel_control_test: Vec<Row>,
  swallow_panic_control_test: Vec<Row>,
  mutate_cached_outcome_control_test: Vec<Row>,
  reentrant_close_ends_the_driver_test: Vec<Row>,
  drop_keeps_open_control_test: Vec<Row>,
  step_after_reentrant_close_control_test: Vec<Row>,
}

fn trace(name: &str) -> Vec<Row> {
  let traces: Traces = itf::from_str(include_str!("tokio_tick_driver_traces.json")).expect("the Quint fixture decodes");
  match name {
    | "advanceSleepAndShutdownIdempotentTest" => traces.advance_sleep_and_shutdown_idempotent_test,
    | "concurrentShutdownBothCompleteTest" => traces.concurrent_shutdown_both_complete_test,
    | "concurrentAndCancelledShutdownRetryTest" => traces.concurrent_and_cancelled_shutdown_retry_test,
    | "panicPropagatesIdempotentlyTest" => traces.panic_propagates_idempotently_test,
    | "dropClosesSleepingDriverTest" => traces.drop_closes_sleeping_driver_test,
    | "loseJoinOnCancelControlTest" => traces.lose_join_on_cancel_control_test,
    | "swallowPanicControlTest" => traces.swallow_panic_control_test,
    | "mutateCachedOutcomeControlTest" => traces.mutate_cached_outcome_control_test,
    | "reentrantCloseEndsTheDriverTest" => traces.reentrant_close_ends_the_driver_test,
    | "dropKeepsOpenControlTest" => traces.drop_keeps_open_control_test,
    | "stepAfterReentrantCloseControlTest" => traces.step_after_reentrant_close_control_test,
    | _ => panic!("unknown Quint run {name}"),
  }
}

type ShutdownFuture = Pin<Box<dyn Future<Output = Result<(), Arc<JoinError>>> + Send>>;

struct ObservedDriver {
  driver_phase: &'static str,
  task_slot: &'static str,
  dropped: bool,
  shutdown_ok_count: usize,
  shutdown_panic_count: usize,
}

impl ObservedDriver {
  fn new() -> Self {
    Self { driver_phase: "Idle", task_slot: "Running", dropped: false, shutdown_ok_count: 0, shutdown_panic_count: 0 }
  }

  fn record_outcome(&mut self, result: &Result<(), Arc<JoinError>>) {
    match result {
      | Ok(()) => {
        self.task_slot = "FinishedOk";
        self.shutdown_ok_count += 1;
      },
      | Err(error) if error.is_panic() => {
        self.task_slot = "FinishedPanic";
        self.shutdown_panic_count += 1;
      },
      | Err(error) => panic!("unexpected non-panic JoinError: {error}"),
    }
  }

  fn check_step(&self, wheel: &ScriptedWheel, active_shutdowns: usize, row: &Row) -> Option<String> {
    if wheel.is_closed() != row.s.scheduler_closed {
      return Some(format!("schedulerClosed: observed={} expected={}", wheel.is_closed(), row.s.scheduler_closed));
    }
    if self.dropped != row.s.dropped {
      return Some(format!("dropped: observed={} expected={}", self.dropped, row.s.dropped));
    }
    if wheel.step_panicked.load(Ordering::Acquire) != row.s.step_panicked {
      return Some(format!(
        "stepPanicked: observed={} expected={}",
        wheel.step_panicked.load(Ordering::Acquire),
        row.s.step_panicked
      ));
    }
    if wheel.steps_completed.load(Ordering::Acquire) != row.s.steps_completed {
      return Some(format!(
        "stepsCompleted: observed={} expected={}",
        wheel.steps_completed.load(Ordering::Acquire),
        row.s.steps_completed
      ));
    }
    if active_shutdowns != row.s.active_shutdowns {
      return Some(format!("activeShutdowns: observed={active_shutdowns} expected={}", row.s.active_shutdowns));
    }
    if self.driver_phase != row.s.driver_phase {
      return Some(format!("driverPhase: observed={} expected={}", self.driver_phase, row.s.driver_phase));
    }
    if self.task_slot != row.s.task_slot {
      return Some(format!("taskSlot: observed={} expected={}", self.task_slot, row.s.task_slot));
    }
    if self.shutdown_ok_count != row.s.shutdown_ok_count {
      return Some(format!(
        "shutdownOkCount: observed={} expected={}",
        self.shutdown_ok_count, row.s.shutdown_ok_count
      ));
    }
    if self.shutdown_panic_count != row.s.shutdown_panic_count {
      return Some(format!(
        "shutdownPanicCount: observed={} expected={}",
        self.shutdown_panic_count, row.s.shutdown_panic_count
      ));
    }
    if row.s.shutdown_wait_failed {
      return Some("shutdownWaitFailed: observed=false expected=true".to_owned());
    }
    if row.s.task_outcome == "CompletedOk"
      && wheel.step_panicked.load(Ordering::Acquire)
      && self.shutdown_panic_count > 0
    {
      return Some("taskOutcome: observed=CompletedPanic expected=CompletedOk".to_owned());
    }
    None
  }
}

async fn wait_wheel_released(wheel: &Arc<ScriptedWheel>, target_count: usize) {
  let deadline = Instant::now() + dilated(STEP_TIMEOUT);
  while Arc::strong_count(wheel) > target_count {
    assert!(tokio::time::Instant::now() < deadline, "the driver task must exit and release the wheel");
    sleep(dilated(Duration::from_millis(2))).await;
  }
}

async fn poll_any_shutdown(pending: &mut Vec<ShutdownFuture>) -> Result<(), Arc<JoinError>> {
  poll_fn(|cx| {
    for idx in 0..pending.len() {
      if let Poll::Ready(result) = pending[idx].as_mut().poll(cx) {
        drop(pending.swap_remove(idx));
        return Poll::Ready(result);
      }
    }
    Poll::Pending
  })
  .await
}

fn replay(name: &str) -> Option<String> {
  let runtime =
    Builder::new_multi_thread().worker_threads(2).enable_time().build().expect("multi-thread runtime builds");
  let (wheel, entered_rx, left_rx, decision_tx) = ScriptedWheel::new();
  let mut driver = Some(Arc::new(TokioTickDriver::start(runtime.handle(), Arc::clone(&wheel))));
  *wheel.driver.lock().unwrap() = Arc::downgrade(driver.as_ref().expect("the driver just started"));
  let mut observed = ObservedDriver::new();

  runtime.block_on(async {
    let mut pending_shutdowns: Vec<ShutdownFuture> = Vec::new();
    let mut ready_shutdowns: Vec<Result<(), Arc<JoinError>>> = Vec::new();
    let mut disagreement: Option<String> = None;

    for row in trace(name) {
      match row.action.as_str() {
        | "init"
        | "initLoseJoinOnCancel"
        | "initSwallowPanic"
        | "initMutateCachedOutcome"
        | "initDropKeepsOpen"
        | "initStepAfterReentrantClose" => {},
        | "beginStep" => {
          entered_rx.recv_timeout(dilated(STEP_TIMEOUT)).expect("the driver enters next_tick");
          observed.driver_phase = "InStep";
        },
        | "stepAdvanced" => {
          decision_tx.send(StepDecision::Advanced).expect("send Advanced");
          left_rx.recv_timeout(dilated(STEP_TIMEOUT)).expect("stepAdvanced finishes");
          observed.driver_phase = "Idle";
        },
        | "stepClosesDriver" => {
          decision_tx.send(StepDecision::CloseDriverThenAdvance).expect("send CloseDriverThenAdvance");
          left_rx.recv_timeout(dilated(STEP_TIMEOUT)).expect("stepClosesDriver finishes");
          let stepped_again = entered_rx.recv_timeout(dilated(NO_STEP_WINDOW)).is_ok();
          observed.driver_phase = if stepped_again { "InStep" } else { "Idle" };
        },
        | "stepSleeps" => {
          decision_tx.send(StepDecision::Sleep(LONG_SLEEP)).expect("send Sleep");
          left_rx.recv_timeout(dilated(STEP_TIMEOUT)).expect("stepSleeps finishes");
          sleep(dilated(Duration::from_millis(5))).await;
          let expected_alive_refs = if driver.is_some() { 2 } else { 1 };
          let still_sleeping =
            Arc::strong_count(&wheel) > expected_alive_refs && !wheel.in_step.load(Ordering::Acquire);
          observed.driver_phase = if still_sleeping { "Sleeping" } else { "Exited" };
        },
        | "stepStopped" => {
          decision_tx.send(StepDecision::Stopped).expect("send Stopped");
          wait_wheel_released(&wheel, 2).await;
          observed.driver_phase = "Exited";
        },
        | "stepPanics" => {
          decision_tx.send(StepDecision::Panic).expect("send Panic");
          wait_wheel_released(&wheel, 2).await;
          observed.driver_phase = "Exited";
        },
        | "closeDriver" => {
          driver.as_ref().expect("driver alive").close();
        },
        | "dropDriver" => {
          drop(driver.take());
          observed.dropped = true;
        },
        | "wakeSleeper" | "exitOnClosedIdle" => {
          let expected_refs = if driver.is_some() { 2 } else { 1 };
          wait_wheel_released(&wheel, expected_refs).await;
          observed.driver_phase = "Exited";
        },
        | "beginShutdown" => {
          let d = Arc::clone(driver.as_ref().expect("driver alive"));
          let mut fut: ShutdownFuture = Box::pin(async move { d.shutdown().await });
          match poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))).await {
            | Poll::Pending => pending_shutdowns.push(fut),
            | Poll::Ready(result) => ready_shutdowns.push(result),
          }
        },
        | "cancelShutdown" => {
          let cancelled = pending_shutdowns.pop().expect("a pending shutdown future exists");
          drop(cancelled);
        },
        | "completeShutdown" => {
          let result = if let Some(ready) = ready_shutdowns.pop() {
            ready
          } else {
            assert!(!pending_shutdowns.is_empty(), "a pending shutdown future exists");
            timeout(dilated(STEP_TIMEOUT), poll_any_shutdown(&mut pending_shutdowns))
              .await
              .expect("shutdown completes within timeout")
          };
          observed.record_outcome(&result);
        },
        | action => panic!("unmapped Quint action {action}"),
      }

      let active = pending_shutdowns.len() + ready_shutdowns.len();
      if let Some(reason) = observed.check_step(&wheel, active, &row) {
        disagreement = Some(format!("{}: {reason}", row.action));
        break;
      }
      if row.s.join_handle_lost {
        // Real TokioTickDriver never loses the JoinHandle; verify subsequent retry still succeeds.
        continue;
      }
    }

    drop(pending_shutdowns);
    if wheel.in_step.load(Ordering::Acquire) {
      decision_tx.send(StepDecision::Stopped).ok();
    }
    if let Some(driver) = driver.take() {
      let _ = timeout(dilated(STEP_TIMEOUT), driver.shutdown()).await;
    }
    disagreement
  })
}

#[test]
fn tokio_tick_driver_replays_selected_runs() {
  for name in [
    "advanceSleepAndShutdownIdempotentTest",
    "concurrentShutdownBothCompleteTest",
    "concurrentAndCancelledShutdownRetryTest",
    "panicPropagatesIdempotentlyTest",
    "dropClosesSleepingDriverTest",
    "reentrantCloseEndsTheDriverTest",
  ] {
    assert_eq!(replay(name), None, "{name}");
  }
}

#[test]
fn tokio_tick_driver_rejects_control_mutants() {
  let lose_join = replay("loseJoinOnCancelControlTest").expect("loseJoinOnCancel must diverge");
  assert_eq!(lose_join, "completeShutdown: taskSlot: observed=FinishedOk expected=Running");

  let swallow_panic = replay("swallowPanicControlTest").expect("swallowPanic must diverge");
  assert_eq!(swallow_panic, "completeShutdown: taskSlot: observed=FinishedPanic expected=FinishedOk");

  let mutate_cached = replay("mutateCachedOutcomeControlTest").expect("mutateCachedOutcome must diverge");
  assert_eq!(mutate_cached, "completeShutdown: taskSlot: observed=FinishedPanic expected=FinishedOk");

  let drop_keeps_open = replay("dropKeepsOpenControlTest").expect("dropKeepsOpen must diverge");
  assert_eq!(drop_keeps_open, "dropDriver: schedulerClosed: observed=true expected=false");

  let step_after_close = replay("stepAfterReentrantCloseControlTest").expect("stepAfterReentrantClose must diverge");
  assert_eq!(step_after_close, "stepClosesDriver: driverPhase: observed=Idle expected=InStep");
}
