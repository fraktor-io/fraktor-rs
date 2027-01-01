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

//! Model-based tests for [`TokioTickDriver`] replaying `specs/interface/tokio_tick_driver_contract.qnt`
//! through `quint-connect` on a real multi-threaded Tokio runtime (#2594).

use core::{
  future::{poll_fn, Future},
  pin::Pin,
  task::Poll,
  time::Duration,
};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::env;
use std::rc::Rc;
use std::result;
use std::sync::{
  atomic::{AtomicBool, AtomicUsize, Ordering},
  mpsc, Arc, Mutex, Weak,
};

use fraktor_actor_adaptor_tokio::TokioTickDriver;
use fraktor_actor_port::scheduler::{SchedulerCloseError, SchedulerTick, TickOutcome};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Driver, Result, State, Step,
};
use serde::Deserialize;
use tokio::runtime::{Builder, Runtime};
use tokio::task::JoinError;
use tokio::time::{sleep, timeout, Instant};

const SPEC: &str = "specs/interface/tokio_tick_driver_contract.qnt";
const LONG_SLEEP: Duration = Duration::from_secs(3600);
const STEP_TIMEOUT: Duration = Duration::from_secs(5);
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
  ClosedExit,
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
    if self.closed.load(Ordering::Acquire) {
      match self.entered.lock().unwrap().send(()) {
        | Ok(()) | Err(_) => {},
      }
      return TickOutcome::Stopped;
    }
    self.in_step.store(true, Ordering::Release);
    match self.entered.lock().unwrap().send(()) {
      | Ok(()) | Err(_) => {},
    }
    let decision = self.decisions.lock().unwrap().recv_timeout(dilated(STEP_TIMEOUT)).unwrap_or(StepDecision::Stopped);
    self.in_step.store(false, Ordering::Release);
    match decision {
      | StepDecision::Advanced => {
        self.steps_completed.fetch_add(1, Ordering::AcqRel);
        match self.left.lock().unwrap().send(()) {
          | Ok(()) | Err(_) => {},
        }
        TickOutcome::Advanced
      },
      | StepDecision::CloseDriverThenAdvance => {
        let driver = self.driver.lock().unwrap().upgrade();
        driver.expect("the driver is alive while its step runs").close();
        self.steps_completed.fetch_add(1, Ordering::AcqRel);
        match self.left.lock().unwrap().send(()) {
          | Ok(()) | Err(_) => {},
        }
        TickOutcome::Advanced
      },
      | StepDecision::Sleep(duration) => {
        self.steps_completed.fetch_add(1, Ordering::AcqRel);
        match self.left.lock().unwrap().send(()) {
          | Ok(()) | Err(_) => {},
        }
        TickOutcome::Sleep(duration)
      },
      | StepDecision::Stopped => {
        self.steps_completed.fetch_add(1, Ordering::AcqRel);
        match self.left.lock().unwrap().send(()) {
          | Ok(()) | Err(_) => {},
        }
        TickOutcome::Stopped
      },
      | StepDecision::ClosedExit => TickOutcome::Stopped,
      | StepDecision::Panic => {
        self.step_panicked.store(true, Ordering::Release);
        self.steps_completed.fetch_add(1, Ordering::AcqRel);
        match self.left.lock().unwrap().send(()) {
          | Ok(()) | Err(_) => {},
        }
        panic!("scripted mbt wheel panic");
      },
    }
  }

  fn close(&self) -> result::Result<(), SchedulerCloseError> {
    self.closed.store(true, Ordering::Release);
    Ok(())
  }

  fn is_closed(&self) -> bool {
    self.closed.load(Ordering::Acquire)
  }
}

#[derive(Clone, Debug, Default)]
struct Log {
  action: Rc<RefCell<String>>,
  differing: Rc<RefCell<BTreeSet<&'static str>>>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum DriverPhase {
  Idle,
  InStep,
  Sleeping,
  Exited,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Deserialize)]
#[serde(tag = "tag")]
enum TaskSlot {
  Running,
  FinishedOk,
  FinishedPanic,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  driver_phase: DriverPhase,
  task_slot: TaskSlot,
  scheduler_closed: bool,
  dropped: bool,
  step_panicked: bool,
  shutdown_wait_failed: bool,
  steps_completed: usize,
  active_shutdowns: usize,
  shutdown_ok_count: usize,
  shutdown_panic_count: usize,
}

#[derive(Debug, Deserialize)]
struct SpecSnapshot {
  s: ModelState,
  #[serde(skip)]
  log: Option<Log>,
}

impl PartialEq for SpecSnapshot {
  fn eq(&self, other: &Self) -> bool {
    let mut differing = BTreeSet::new();
    let mut note = |field: &'static str, same: bool| {
      if !same {
        differing.insert(field);
      }
    };
    note("schedulerClosed", self.s.scheduler_closed == other.s.scheduler_closed);
    note("dropped", self.s.dropped == other.s.dropped);
    note("stepPanicked", self.s.step_panicked == other.s.step_panicked);
    note("stepsCompleted", self.s.steps_completed == other.s.steps_completed);
    note("activeShutdowns", self.s.active_shutdowns == other.s.active_shutdowns);
    note("driverPhase", self.s.driver_phase == other.s.driver_phase);
    note("taskSlot", self.s.task_slot == other.s.task_slot);
    note("shutdownOkCount", self.s.shutdown_ok_count == other.s.shutdown_ok_count);
    note("shutdownPanicCount", self.s.shutdown_panic_count == other.s.shutdown_panic_count);
    note("shutdownWaitFailed", self.s.shutdown_wait_failed == other.s.shutdown_wait_failed);
    let agrees = differing.is_empty();
    if let Some(log) = self.log.as_ref().or(other.log.as_ref()) {
      *log.differing.borrow_mut() = differing;
    }
    agrees
  }
}

type ShutdownFuture = Pin<Box<dyn Future<Output = result::Result<(), Arc<JoinError>>> + Send>>;

async fn wait_wheel_released(
  wheel: &Arc<ScriptedWheel>,
  decision_tx: &mpsc::Sender<StepDecision>,
  target_count: usize,
) {
  let deadline = Instant::now() + dilated(STEP_TIMEOUT);
  while Arc::strong_count(wheel) > target_count {
    if wheel.in_step.load(Ordering::Acquire) {
      drop(decision_tx.send(StepDecision::ClosedExit));
    }
    assert!(Instant::now() < deadline, "the driver task must exit and release the wheel");
    sleep(dilated(Duration::from_millis(2))).await;
  }
}

async fn poll_any_shutdown(pending: &mut Vec<ShutdownFuture>) -> result::Result<(), Arc<JoinError>> {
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

struct TickDriverHarness {
  runtime: Runtime,
  wheel: Arc<ScriptedWheel>,
  entered_rx: mpsc::Receiver<()>,
  left_rx: mpsc::Receiver<()>,
  decision_tx: mpsc::Sender<StepDecision>,
  driver: Option<Arc<TokioTickDriver>>,
  pending_shutdowns: Vec<ShutdownFuture>,
  ready_shutdowns: Vec<result::Result<(), Arc<JoinError>>>,
  driver_phase: DriverPhase,
  task_slot: TaskSlot,
  dropped: bool,
  shutdown_wait_failed: bool,
  shutdown_ok_count: usize,
  shutdown_panic_count: usize,
}

impl TickDriverHarness {
  fn new() -> Self {
    let runtime =
      Builder::new_multi_thread().worker_threads(2).enable_time().build().expect("multi-thread runtime builds");
    let (wheel, entered_rx, left_rx, decision_tx) = ScriptedWheel::new();
    let driver = Arc::new(TokioTickDriver::start(runtime.handle(), Arc::clone(&wheel)));
    *wheel.driver.lock().unwrap() = Arc::downgrade(&driver);
    Self {
      runtime,
      wheel,
      entered_rx,
      left_rx,
      decision_tx,
      driver: Some(driver),
      pending_shutdowns: Vec::new(),
      ready_shutdowns: Vec::new(),
      driver_phase: DriverPhase::Idle,
      task_slot: TaskSlot::Running,
      dropped: false,
      shutdown_wait_failed: false,
      shutdown_ok_count: 0,
      shutdown_panic_count: 0,
    }
  }

  fn record_outcome(&mut self, result: &result::Result<(), Arc<JoinError>>) {
    match result {
      | Ok(()) => {
        self.task_slot = TaskSlot::FinishedOk;
        self.shutdown_ok_count += 1;
      },
      | Err(error) if error.is_panic() => {
        self.task_slot = TaskSlot::FinishedPanic;
        self.shutdown_panic_count += 1;
      },
      | Err(error) => panic!("unexpected non-panic JoinError: {error}"),
    }
  }

  fn snapshot(&self, log: Log) -> SpecSnapshot {
    SpecSnapshot {
      s: ModelState {
        driver_phase: self.driver_phase,
        task_slot: self.task_slot,
        scheduler_closed: self.wheel.is_closed(),
        dropped: self.dropped,
        step_panicked: self.wheel.step_panicked.load(Ordering::Acquire),
        shutdown_wait_failed: self.shutdown_wait_failed,
        steps_completed: self.wheel.steps_completed.load(Ordering::Acquire),
        active_shutdowns: self.pending_shutdowns.len() + self.ready_shutdowns.len(),
        shutdown_ok_count: self.shutdown_ok_count,
        shutdown_panic_count: self.shutdown_panic_count,
      },
      log: Some(log),
    }
  }
}

impl Drop for TickDriverHarness {
  fn drop(&mut self) {
    self.pending_shutdowns.clear();
    if self.wheel.in_step.load(Ordering::Acquire) {
      drop(self.decision_tx.send(StepDecision::Stopped));
    }
    if let Some(driver) = self.driver.take() {
      let _ = self.runtime.block_on(async { timeout(dilated(STEP_TIMEOUT), driver.shutdown()).await });
    }
  }
}

struct TickDriverMbt {
  harness: Option<TickDriverHarness>,
  log: Log,
}

impl State<TickDriverMbt> for SpecSnapshot {
  fn from_driver(driver: &TickDriverMbt) -> Result<Self> {
    Ok(driver.harness.as_ref().expect("harness initialized").snapshot(driver.log.clone()))
  }
}

impl ReplayDriver for TickDriverMbt {
  type State = SpecSnapshot;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    action.clone_into(&mut self.log.action.borrow_mut());
    match action {
      | _ if action.starts_with("init") => {
        self.harness = Some(TickDriverHarness::new());
      },
      | _ => {
        let h = self.harness.as_mut().unwrap_or_else(|| panic!("harness not initialized before action `{action}`"));
        match action {
          | "beginStep" => {
            h.entered_rx.recv_timeout(dilated(STEP_TIMEOUT)).expect("the driver enters next_tick");
            h.driver_phase = DriverPhase::InStep;
          },
          | "stepAdvanced" => {
            h.decision_tx.send(StepDecision::Advanced).expect("send Advanced");
            h.left_rx.recv_timeout(dilated(STEP_TIMEOUT)).expect("stepAdvanced finishes");
            h.driver_phase = DriverPhase::Idle;
          },
          | "stepClosesDriver" => {
            h.decision_tx.send(StepDecision::CloseDriverThenAdvance).expect("send CloseDriverThenAdvance");
            h.left_rx.recv_timeout(dilated(STEP_TIMEOUT)).expect("stepClosesDriver finishes");
            let stepped_again = h.entered_rx.recv_timeout(dilated(NO_STEP_WINDOW)).is_ok();
            h.driver_phase = if stepped_again { DriverPhase::InStep } else { DriverPhase::Idle };
          },
          | "stepSleeps" => {
            let was_closed = h.wheel.is_closed();
            h.decision_tx.send(StepDecision::Sleep(LONG_SLEEP)).expect("send Sleep");
            h.left_rx.recv_timeout(dilated(STEP_TIMEOUT)).expect("stepSleeps finishes");
            let expected_alive_refs = if h.driver.is_some() { 2 } else { 1 };
            let wheel = &h.wheel;
            let still_sleeping = h.runtime.block_on(async {
              sleep(dilated(Duration::from_millis(5))).await;
              Arc::strong_count(wheel) > expected_alive_refs && !wheel.in_step.load(Ordering::Acquire)
            });
            h.driver_phase = if still_sleeping || was_closed { DriverPhase::Sleeping } else { DriverPhase::Exited };
          },
          | "stepStopped" => {
            h.decision_tx.send(StepDecision::Stopped).expect("send Stopped");
            h.runtime.block_on(wait_wheel_released(&h.wheel, &h.decision_tx, 2));
            h.driver_phase = DriverPhase::Exited;
          },
          | "stepPanics" => {
            let was_closed = h.wheel.is_closed();
            h.decision_tx.send(StepDecision::Panic).expect("send Panic");
            h.left_rx.recv_timeout(dilated(STEP_TIMEOUT)).expect("stepPanics finishes");
            let expected_alive_refs = if h.driver.is_some() { 2 } else { 1 };
            let wheel = &h.wheel;
            let still_alive = h.runtime.block_on(async {
              sleep(dilated(Duration::from_millis(20))).await;
              Arc::strong_count(wheel) > expected_alive_refs
            });
            h.driver_phase = if still_alive || was_closed { DriverPhase::Idle } else { DriverPhase::Exited };
          },
          | "sleepElapsed" | "stutter" => {},
          | "closeDriver" => {
            h.driver.as_ref().expect("driver alive").close();
          },
          | "dropDriver" => {
            drop(h.driver.take());
            h.dropped = true;
          },
          | "wakeSleeper" | "exitOnClosedIdle" => {
            let expected_refs = if h.driver.is_some() { 2 } else { 1 };
            h.runtime.block_on(wait_wheel_released(&h.wheel, &h.decision_tx, expected_refs));
            h.driver_phase = DriverPhase::Exited;
          },
          | "beginShutdown" => {
            let d = Arc::clone(h.driver.as_ref().expect("driver alive"));
            let mut fut: ShutdownFuture = Box::pin(async move { d.shutdown().await });
            let poll = h.runtime.block_on(poll_fn(|cx| Poll::Ready(fut.as_mut().poll(cx))));
            match poll {
              | Poll::Pending => h.pending_shutdowns.push(fut),
              | Poll::Ready(result) => h.ready_shutdowns.push(result),
            }
          },
          | "cancelShutdown" => {
            if h.pending_shutdowns.pop().is_none() {
              drop(h.ready_shutdowns.pop().expect("an active shutdown exists"));
            }
          },
          | "completeShutdown" => {
            if let Some(ready) = h.ready_shutdowns.pop() {
              h.record_outcome(&ready);
            } else {
              assert!(!h.pending_shutdowns.is_empty(), "a pending shutdown future exists");
              let pending = &mut h.pending_shutdowns;
              match h.runtime.block_on(async { timeout(dilated(STEP_TIMEOUT), poll_any_shutdown(pending)).await }) {
                | Ok(result) => h.record_outcome(&result),
                | Err(_) => h.shutdown_wait_failed = true,
              }
            }
          },
          | other => panic!("unmapped Quint action {other}"),
        }
      },
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TickDriverMbt {
  type State = SpecSnapshot;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay(init: &str, step: &str, max_samples: usize, max_steps: usize) -> (Result<()>, Log) {
  let log = Log::default();
  let driver = TickDriverMbt { harness: None, log: log.clone() };
  let config = Config {
    test_name: format!("tokio_tick_driver {init}"),
    gen_config: RunConfig {
      spec: String::from(SPEC),
      main: None,
      init: Some(init.to_owned()),
      step: Some(step.to_owned()),
      max_samples: Some(max_samples),
      max_steps: Some(max_steps),
      seed: String::from("0x2594"),
    },
  };
  (
    {
      if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
        ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
      } else {
        run_test(driver, config)
      }
    },
    log,
  )
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tokio_tick_driver_replays_selected_runs() {
  let (outcome, log) = replay("init", "replayStep", 40, 12);
  if let Err(error) = outcome {
    panic!("TokioTickDriver diverged at `{}` in {:?}: {error:#}", log.action.borrow(), log.differing.borrow());
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn tokio_tick_driver_rejects_control_mutants() {
  for (init, step, expected_action, expected_field) in [
    ("initLoseJoinOnCancel", "replayStep", "completeShutdown", "taskSlot"),
    ("initPanicEndsDriver", "replayStep", "stepPanics", "driverPhase"),
    ("initDropKeepsOpen", "replayStep", "dropDriver", "schedulerClosed"),
    ("initStepAfterReentrantClose", "stepStepAfterReentrantClose", "stepClosesDriver", "driverPhase"),
  ] {
    let (outcome, log) = replay(init, step, 60, 12);
    assert!(outcome.is_err(), "{init} mutant must diverge from real TokioTickDriver");
    assert_eq!(log.action.borrow().as_str(), expected_action, "{init} diverged at unexpected action");
    assert!(
      log.differing.borrow().contains(expected_field),
      "{init} diverged in {:?}, expected {expected_field}",
      log.differing.borrow()
    );
  }
}
