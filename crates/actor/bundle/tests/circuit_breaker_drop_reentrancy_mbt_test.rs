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

//! Replays `crates/actor/kernel/specs/interface/circuit_breaker_drop_reentrancy_contract.qnt`
//! (#908) against the public `CircuitBreaker` and `WeakCircuitBreaker`.
//!
//! Verifies Rust-specific ownership and `Drop` reentrancy transitions:
//! - `WeakCircuitBreaker::upgrade` succeeds only while at least one strong
//!   `CircuitBreaker` handle remains alive, and upgraded handles share the
//!   breaker's failure count (`EARS-CBR-005`).
//! - When cancelling the call timer releases the scheduled task during a
//!   synchronous call, the failure judgment's `Drop` and its reentrant
//!   `breaker.fail()` complete outside the lock before the call returns
//!   (`EARS-CBR-006`).
//! - Mutant traces that violate either invariant diverge from the real
//!   `CircuitBreaker` at the exact step and field where the mutant breaks.

use std::mem;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// Links the std execution host used by fraktor-actor-kernel's locks.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  config::CircuitBreakerSettings, error::CircuitBreakerError, CircuitBreaker, WeakCircuitBreaker,
};
use fraktor_actor_port::Clock;
use serde::Deserialize;

const CALL_TIMEOUT: Duration = Duration::from_secs(100);
const RESET_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  strong_owners: usize,
  weak_live: bool,
  failure_count: u32,
  retained_tasks: usize,
  judgment_drops: usize,
  sync_calls_completed: usize,
}

#[derive(Debug, Deserialize)]
struct TraceStep {
  action: String,
  state: ModelState,
}

#[derive(Default, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Traces {
  weak_upgrade_expires_after_last_drop_test: Vec<TraceStep>,
  sync_cancel_releases_judgment_before_return_test: Vec<TraceStep>,
  sync_cancel_retains_until_scheduler_drops_test: Vec<TraceStep>,
  retained_task_dropped_after_last_owner_skips_reentrant_fail_test: Vec<TraceStep>,
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  fields: Vec<&'static str>,
  model: ModelState,
  real: ModelState,
}

fn diff_fields(model: ModelState, real: ModelState) -> Vec<&'static str> {
  let mut fields = Vec::new();
  if model.strong_owners != real.strong_owners {
    fields.push("strong_owners");
  }
  if model.weak_live != real.weak_live {
    fields.push("weak_live");
  }
  if model.failure_count != real.failure_count {
    fields.push("failure_count");
  }
  if model.retained_tasks != real.retained_tasks {
    fields.push("retained_tasks");
  }
  if model.judgment_drops != real.judgment_drops {
    fields.push("judgment_drops");
  }
  if model.sync_calls_completed != real.sync_calls_completed {
    fields.push("sync_calls_completed");
  }
  fields
}

struct Flag(AtomicBool);

impl Cancellable for Flag {
  fn cancel(&self) -> bool {
    !self.0.swap(true, Ordering::AcqRel)
  }

  fn is_cancelled(&self) -> bool {
    self.0.load(Ordering::Acquire)
  }
}

struct ReleaseOnCancel(Mutex<Option<Arc<dyn SchedulerTask>>>);

impl Cancellable for ReleaseOnCancel {
  fn cancel(&self) -> bool {
    let task = self.0.lock().expect("release lock").take();
    task.is_some()
  }

  fn is_cancelled(&self) -> bool {
    self.0.lock().expect("release lock").is_none()
  }
}

#[derive(Default)]
struct CancelModeScheduler {
  release_on_cancel: AtomicBool,
  retained: Mutex<Vec<Arc<dyn SchedulerTask>>>,
}

impl CancelModeScheduler {
  fn set_release_on_cancel(&self, release: bool) {
    self.release_on_cancel.store(release, Ordering::SeqCst);
  }

  fn retained_count(&self) -> usize {
    self.retained.lock().expect("retained lock").len()
  }

  fn release_retained(&self) {
    let tasks = mem::take(&mut *self.retained.lock().expect("retained lock"));
    drop(tasks);
  }
}

impl Scheduler for CancelModeScheduler {
  fn schedule_once(
    &self,
    _delay: Duration,
    task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    if self.release_on_cancel.load(Ordering::SeqCst) {
      return Ok(Arc::new(ReleaseOnCancel(Mutex::new(Some(task)))));
    }
    self.retained.lock().expect("retained lock").push(task);
    Ok(Arc::new(Flag(AtomicBool::new(false))))
  }

  fn schedule_with_fixed_delay(
    &self,
    _initial_delay: Duration,
    _delay: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod(String::from("one-shot only")))
  }

  fn schedule_at_fixed_rate(
    &self,
    _initial_delay: Duration,
    _interval: Duration,
    _task: Arc<dyn SchedulerTask>,
    _executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    Err(ScheduleError::InvalidPeriod(String::from("one-shot only")))
  }

  fn max_frequency(&self) -> f64 {
    1_000.0
  }
}

struct ZeroClock;

impl Clock for ZeroClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

struct DropGuard {
  breaker: WeakCircuitBreaker,
  drops: Arc<AtomicUsize>,
}

impl Drop for DropGuard {
  fn drop(&mut self) {
    self.drops.fetch_add(1, Ordering::SeqCst);
    if let Some(breaker) = self.breaker.upgrade() {
      breaker.fail().unwrap();
    }
  }
}

struct Harness {
  scheduler: Arc<CancelModeScheduler>,
  handles: Vec<CircuitBreaker>,
  weak: WeakCircuitBreaker,
  drops: Arc<AtomicUsize>,
  sync_calls_completed: usize,
  last_failure_count: u32,
}

impl Harness {
  fn new() -> Self {
    let scheduler = Arc::new(CancelModeScheduler::default());
    let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
    let clock: Arc<dyn Clock> = Arc::new(ZeroClock);
    let settings = CircuitBreakerSettings::new(10, CALL_TIMEOUT, RESET_TIMEOUT);
    let breaker = CircuitBreaker::new(Arc::clone(&scheduler) as Arc<dyn Scheduler>, executor, settings, clock);
    let weak = breaker.downgrade();
    Self {
      scheduler,
      handles: vec![breaker],
      weak,
      drops: Arc::new(AtomicUsize::new(0)),
      sync_calls_completed: 0,
      last_failure_count: 0,
    }
  }

  fn observe(&mut self) -> ModelState {
    let live = self.weak.upgrade();
    let weak_live = live.is_some();
    if let Some(breaker) = live {
      self.last_failure_count = breaker.current_failure_count();
    }
    ModelState {
      strong_owners: self.handles.len(),
      weak_live,
      failure_count: self.last_failure_count,
      retained_tasks: self.scheduler.retained_count(),
      judgment_drops: self.drops.load(Ordering::SeqCst),
      sync_calls_completed: self.sync_calls_completed,
    }
  }

  fn run_sync_call(&mut self, release_on_cancel: bool) {
    self.scheduler.set_release_on_cancel(release_on_cancel);
    let guard = DropGuard { breaker: self.weak.clone(), drops: Arc::clone(&self.drops) };
    let define = move |result: &Result<u8, CircuitBreakerError<()>>| {
      let _held = &guard;
      result.is_err()
    };
    let breaker = self.handles.first().expect("at least one strong owner for sync call");
    let outcome = breaker.call_with_sync_circuit_breaker_defining_failure(|| Ok(1_u8), define);
    assert_eq!(outcome, Ok(1_u8));
    self.sync_calls_completed += 1;
  }

  fn apply(&mut self, action: &str) {
    match action {
      | "init" => {},
      | "upgradeAndFail" => {
        if let Some(upgraded) = self.weak.upgrade() {
          upgraded.fail().unwrap();
          self.handles.push(upgraded);
        }
      },
      | "dropStrongOwner" => {
        let dropped = self.handles.pop();
        assert!(dropped.is_some(), "dropStrongOwner requires a live strong owner");
        drop(dropped);
      },
      | "syncCallCancelReleasesTask" => self.run_sync_call(true),
      | "syncCallCancelRetainsTask" => self.run_sync_call(false),
      | "releaseRetainedTasks" => self.scheduler.release_retained(),
      | other => panic!("unknown Quint action: {other}"),
    }
  }
}

fn replay(steps: &[TraceStep]) -> Result<(), Box<Divergence>> {
  let mut harness = Harness::new();
  for (index, step) in steps.iter().enumerate() {
    harness.apply(&step.action);
    let model = step.state;
    let real = harness.observe();
    let fields = diff_fields(model, real);
    if !fields.is_empty() {
      return Err(Box::new(Divergence { step: index, action: step.action.clone(), fields, model, real }));
    }
  }
  Ok(())
}

fn load(text: &str) -> Traces {
  itf::from_str(text).expect("decode circuit breaker drop reentrancy traces")
}

#[test]
fn circuit_breaker_drop_reentrancy_matches_quint_spec() {
  let traces = load(include_str!("circuit_breaker_drop_reentrancy_traces.json"));
  let runs = [
    ("weakUpgradeExpiresAfterLastDropTest", &traces.weak_upgrade_expires_after_last_drop_test),
    ("syncCancelReleasesJudgmentBeforeReturnTest", &traces.sync_cancel_releases_judgment_before_return_test),
    ("syncCancelRetainsUntilSchedulerDropsTest", &traces.sync_cancel_retains_until_scheduler_drops_test),
    (
      "retainedTaskDroppedAfterLastOwnerSkipsReentrantFailTest",
      &traces.retained_task_dropped_after_last_owner_skips_reentrant_fail_test,
    ),
  ];
  for (run, steps) in runs {
    assert!(!steps.is_empty(), "{run} must contain at least one step");
    if let Err(divergence) = replay(steps) {
      panic!(
        "{run} diverged at step {} ({}) on {:?}: model={:?}, real={:?}",
        divergence.step, divergence.action, divergence.fields, divergence.model, divergence.real
      );
    }
  }
}

type Mutant<'a> = (&'a str, usize, &'a str, &'a [&'a str], Vec<TraceStep>);

#[test]
fn circuit_breaker_drop_reentrancy_rejects_broken_mutants() {
  let mutants: [Mutant<'_>; 2] = [
    (
      "upgrade_after_last_drop",
      3,
      "dropStrongOwner",
      &["weak_live"],
      load(include_str!("circuit_breaker_drop_reentrancy_upgrade_after_last_drop_traces.json"))
        .weak_upgrade_expires_after_last_drop_test,
    ),
    (
      "defer_drop_on_cancel_release",
      1,
      "syncCallCancelReleasesTask",
      &["judgment_drops"],
      load(include_str!("circuit_breaker_drop_reentrancy_defer_drop_on_cancel_release_traces.json"))
        .sync_cancel_releases_judgment_before_return_test,
    ),
  ];
  for (name, expected_step, expected_action, expected_fields, steps) in mutants {
    assert!(!steps.is_empty(), "{name} fixture must contain at least one step");
    let divergence = replay(&steps).expect_err("real CircuitBreaker must reject broken mutant");
    assert_eq!(
      (divergence.step, divergence.action.as_str(), divergence.fields.as_slice()),
      (expected_step, expected_action, expected_fields),
      "{name}: model={:?}, real={:?}",
      divergence.model,
      divergence.real
    );
  }
}
