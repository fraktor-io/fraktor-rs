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

//! Replays `crates/fraktor-actor/specs/circuit_breaker_drop_reentrancy.qnt`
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

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

// Links the std execution host used by fraktor-actor-kernel's locks.
use fraktor_actor as _;
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, InlineTaskExecutor, ScheduleError, Scheduler, SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::pattern::circuit_breaker::{
  CircuitBreaker, CircuitBreakerError, CircuitBreakerSettings, WeakCircuitBreaker,
};
use fraktor_actor_port::Clock;
use serde::Deserialize;

const CALL_TIMEOUT: Duration = Duration::from_secs(100);
const RESET_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Debug, Deserialize)]
struct ItfInt {
  #[serde(rename = "#bigint")]
  value: String,
}

impl ItfInt {
  fn as_usize(&self) -> usize {
    self.value.parse().expect("non-negative ITF integer")
  }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  strong_owners: ItfInt,
  weak_live: bool,
  failure_count: ItfInt,
  retained_tasks: ItfInt,
  judgment_drops: ItfInt,
  sync_calls_completed: ItfInt,
}

#[derive(Debug, Deserialize)]
struct TraceStep {
  action: String,
  state: ModelState,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Observed {
  strong_owners: usize,
  weak_live: bool,
  failure_count: usize,
  retained_tasks: usize,
  judgment_drops: usize,
  sync_calls_completed: usize,
}

impl From<&ModelState> for Observed {
  fn from(state: &ModelState) -> Self {
    Self {
      strong_owners: state.strong_owners.as_usize(),
      weak_live: state.weak_live,
      failure_count: state.failure_count.as_usize(),
      retained_tasks: state.retained_tasks.as_usize(),
      judgment_drops: state.judgment_drops.as_usize(),
      sync_calls_completed: state.sync_calls_completed.as_usize(),
    }
  }
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  fields: Vec<&'static str>,
  model: Observed,
  real: Observed,
}

fn diff_fields(model: Observed, real: Observed) -> Vec<&'static str> {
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
    let tasks = std::mem::take(&mut *self.retained.lock().expect("retained lock"));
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
      breaker.fail();
    }
  }
}

struct Harness {
  scheduler: Arc<CancelModeScheduler>,
  handles: Vec<CircuitBreaker>,
  weak: WeakCircuitBreaker,
  drops: Arc<AtomicUsize>,
  sync_calls_completed: usize,
  last_failure_count: usize,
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

  fn observe(&mut self) -> Observed {
    let live = self.weak.upgrade();
    let weak_live = live.is_some();
    if let Some(breaker) = live {
      self.last_failure_count = breaker.current_failure_count() as usize;
    }
    Observed {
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
          upgraded.fail();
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

fn replay(steps: &[TraceStep]) -> Result<(), Divergence> {
  let mut harness = Harness::new();
  for (index, step) in steps.iter().enumerate() {
    harness.apply(&step.action);
    let model = Observed::from(&step.state);
    let real = harness.observe();
    let fields = diff_fields(model, real);
    if !fields.is_empty() {
      return Err(Divergence { step: index, action: step.action.clone(), fields, model, real });
    }
  }
  Ok(())
}

fn load_traces(json: &str) -> BTreeMap<String, Vec<TraceStep>> {
  serde_json::from_str(json).expect("valid Quint trace fixture JSON")
}

#[test]
fn circuit_breaker_drop_reentrancy_matches_quint_spec() {
  let traces = load_traces(include_str!("circuit_breaker_drop_reentrancy_traces.json"));
  assert_eq!(traces.len(), 4);
  for (run, steps) in &traces {
    assert!(!steps.is_empty(), "{run} must contain at least one step");
    if let Err(divergence) = replay(steps) {
      panic!(
        "{run} diverged at step {} ({}) on {:?}: model={:?}, real={:?}",
        divergence.step, divergence.action, divergence.fields, divergence.model, divergence.real
      );
    }
  }
}

#[test]
fn circuit_breaker_drop_reentrancy_rejects_broken_mutants() {
  let mutants: [(&str, &str, usize, &str, &[&str], &str); 2] = [
    (
      "upgrade_after_last_drop",
      "weakUpgradeExpiresAfterLastDropTest",
      3,
      "dropStrongOwner",
      &["weak_live"],
      include_str!("circuit_breaker_drop_reentrancy_upgrade_after_last_drop_traces.json"),
    ),
    (
      "defer_drop_on_cancel_release",
      "syncCancelReleasesJudgmentBeforeReturnTest",
      1,
      "syncCallCancelReleasesTask",
      &["judgment_drops"],
      include_str!("circuit_breaker_drop_reentrancy_defer_drop_on_cancel_release_traces.json"),
    ),
  ];
  for (name, run, expected_step, expected_action, expected_fields, json) in mutants {
    let traces = load_traces(json);
    let steps = traces.get(run).unwrap_or_else(|| panic!("{name} fixture missing run {run}"));
    let divergence = replay(steps).expect_err("real CircuitBreaker must reject broken mutant");
    assert_eq!(
      (divergence.step, divergence.action.as_str(), divergence.fields.as_slice()),
      (expected_step, expected_action, expected_fields),
      "{name}: model={:?}, real={:?}",
      divergence.model,
      divergence.real
    );
  }
}
