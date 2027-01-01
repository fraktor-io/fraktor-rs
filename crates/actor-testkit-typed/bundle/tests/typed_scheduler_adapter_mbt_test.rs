// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays `typed_scheduler_adapter.qnt` through a real actor system's scheduler.

use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use std::collections::{BTreeMap, VecDeque};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::thread::panicking;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, InlineTaskExecutor, ScheduleError, Scheduler as ClassicScheduler, SchedulerTask,
  TaskExecutor,
};
use fraktor_actor_port::{Clock, ExecutionFailure};
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_actor_typed_kernel::adapter::ClassicSchedulerOps;
use fraktor_actor_typed_kernel::behavior::Behaviors;
use fraktor_actor_typed_kernel::scheduler::Scheduler;
use serde::Deserialize;
use serde_json::from_str;

const PERIOD: Duration = Duration::from_millis(100);

#[derive(Default)]
struct ManualClock(AtomicU64);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_millis(self.0.load(Ordering::Relaxed))
  }
}

type Callback = Box<dyn FnOnce() + Send>;

#[derive(Default)]
struct DeferredExecutor {
  ready: Mutex<VecDeque<Callback>>,
  failures: AtomicUsize,
}

impl DeferredExecutor {
  /// Runs the next callback and reports its panic, as the executor of a dispatcher does
  /// (`AbstractDispatcher.scala:58-64`).
  fn run_next(&self) {
    let callback = self.ready.lock().unwrap().pop_front().expect("the executor has submitted work");
    if let Err(payload) = catch_unwind(AssertUnwindSafe(callback)) {
      self.report_failure(payload.downcast_ref::<&str>().copied());
    }
  }
}

impl TaskExecutor for DeferredExecutor {
  fn execute(&self, task: Callback) -> Result<(), ExecutionFailure> {
    self.ready.lock().unwrap().push_back(task);
    Ok(())
  }

  fn report_failure(&self, message: Option<&str>) {
    assert_eq!(message, Some("scheduled task failed"));
    self.failures.fetch_add(1, Ordering::Relaxed);
  }
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum RoundTrip {
  #[default]
  Unchecked,
  Original,
  Different,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
enum Outcome {
  #[default]
  None,
  Scheduled,
  Cancelled,
  Submitted,
  Long,
  Period,
  Closed,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observation {
  round_trip: RoundTrip,
  system_view: bool,
  result: Outcome,
  queued: usize,
  runs: usize,
  failures: usize,
  nested: usize,
  reentry_rejected: bool,
  released: bool,
  cancelled: bool,
}

#[derive(Clone, Copy, Debug)]
enum Mode {
  Once,
  Delay,
  Rate,
}

impl Mode {
  fn from_trace(mode: &str) -> Self {
    match mode {
      | "once" => Self::Once,
      | "delay" => Self::Delay,
      | "rate" => Self::Rate,
      | _ => panic!("unexpected mode {mode}"),
    }
  }
}

enum View {
  Classic(Arc<dyn ClassicScheduler>),
  Typed(Arc<dyn Scheduler>),
}

impl View {
  fn schedule(
    &self,
    mode: Mode,
    initial: Duration,
    period: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    match (self, mode) {
      | (Self::Classic(s), Mode::Once) => s.schedule_once(initial, task, executor),
      | (Self::Classic(s), Mode::Delay) => s.schedule_with_fixed_delay(initial, period, task, executor),
      | (Self::Classic(s), Mode::Rate) => s.schedule_at_fixed_rate(initial, period, task, executor),
      | (Self::Typed(s), Mode::Once) => s.schedule_once(initial, task, executor),
      | (Self::Typed(s), Mode::Delay) => s.schedule_with_fixed_delay(initial, period, task, executor),
      | (Self::Typed(s), Mode::Rate) => s.schedule_at_fixed_rate(initial, period, task, executor),
    }
  }
}

struct World {
  system: ActorSystem<()>,
  view: View,
  clock: Arc<ManualClock>,
  executor: Arc<DeferredExecutor>,
  runs: Arc<AtomicUsize>,
  nested: Arc<AtomicUsize>,
  reentry_rejected: Arc<AtomicBool>,
  task: Option<Weak<dyn SchedulerTask>>,
  handle: Option<Arc<dyn Cancellable>>,
  observed: Observation,
}

impl World {
  fn new(view: impl FnOnce(&ActorSystem<()>) -> View) -> Self {
    let clock = Arc::new(ManualClock::default());
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone()));
    let mut system =
      ActorSystem::with_setup(Behaviors::empty(), "TypedSchedulerAdapter", Arc::new(ChannelBoundary::new()), setup);
    system.run_until_idle();
    Self {
      view: view(&system),
      system,
      clock,
      executor: Arc::new(DeferredExecutor::default()),
      runs: Arc::new(AtomicUsize::new(0)),
      nested: Arc::new(AtomicUsize::new(0)),
      reentry_rejected: Arc::new(AtomicBool::new(false)),
      task: None,
      handle: None,
      observed: Observation::default(),
    }
  }

  fn schedule(&mut self, mode: Mode, delay: Duration, period: Duration, kind: &str) {
    let callback = self.callback(kind);
    let task = Arc::downgrade(&callback);
    let result = self.view.schedule(mode, delay, period, callback, self.executor.clone());
    self.observed.result = match result {
      | Ok(handle) => {
        self.task = Some(task);
        self.handle = Some(handle);
        Outcome::Scheduled
      },
      | Err(ScheduleError::InvalidPeriod(_)) => Outcome::Period,
      | Err(ScheduleError::DelayTooLong(_)) => Outcome::Long,
      | Err(ScheduleError::SchedulerShutDown(_)) => Outcome::Closed,
      | Err(ScheduleError::TaskRefused(message) | ScheduleError::TaskKeptWithoutThread(message)) => {
        panic!("the executor takes every task: {message}")
      },
    };
    self.system.run_until_idle();
  }

  fn callback(&self, kind: &str) -> Arc<dyn SchedulerTask> {
    let runs = Arc::clone(&self.runs);
    let nested = Arc::clone(&self.nested);
    let reentry_rejected = Arc::clone(&self.reentry_rejected);
    let scheduler = Arc::downgrade(&self.system.scheduler());
    let kind = kind.to_owned();
    Arc::new(FnSchedulerTask::new(move || {
      runs.fetch_add(1, Ordering::Relaxed);
      match kind.as_str() {
        | "plain" => {},
        | "panic" => panic!("scheduled task failed"),
        | "reenter" => {
          let nested = Arc::clone(&nested);
          let scheduler = scheduler.upgrade().expect("the system retains its scheduler");
          let result = scheduler.schedule_once(
            Duration::ZERO,
            Arc::new(FnSchedulerTask::new(move || {
              nested.fetch_add(1, Ordering::Relaxed);
            })),
            Arc::new(InlineTaskExecutor::new()),
          );
          match result {
            | Ok(_) => {},
            | Err(ScheduleError::SchedulerShutDown(_)) => reentry_rejected.store(true, Ordering::Relaxed),
            | Err(error) => panic!("unexpected reentry error: {error}"),
          }
        },
        | _ => panic!("unexpected callback {kind}"),
      }
    }))
  }

  fn advance(&mut self, ms: u64) {
    // Ingest work rearmed by the executor at the current time before moving the clock.
    self.system.run_until_idle();
    self.clock.0.fetch_add(ms, Ordering::Relaxed);
    self.system.run_until_idle();
  }

  fn complete(&mut self) {
    self.executor.run_next();
  }

  fn cancel(&mut self) {
    let handle = self.handle.as_ref().expect("scheduled task has a handle");
    self.observed.result = if handle.cancel() { Outcome::Cancelled } else { Outcome::Submitted };
  }

  fn close(&mut self) {
    let termination = self.system.terminate();
    self.system.run_until_idle();
    assert!(termination.is_completed());
  }

  fn observe(&self) -> Observation {
    Observation {
      queued: self.executor.ready.lock().unwrap().len(),
      runs: self.runs.load(Ordering::Relaxed),
      failures: self.executor.failures.load(Ordering::Relaxed),
      nested: self.nested.load(Ordering::Relaxed),
      reentry_rejected: self.reentry_rejected.load(Ordering::Relaxed),
      released: self.task.as_ref().is_some_and(|task| task.upgrade().is_none()),
      cancelled: self.handle.as_ref().is_some_and(|handle| handle.is_cancelled()),
      ..self.observed
    }
  }

  fn apply(&mut self, action: &str) {
    let (name, args) = action.split_once('(').unwrap_or((action, ""));
    let args: Vec<_> = args.trim_end_matches(')').split(',').map(|arg| arg.trim().trim_matches('"')).collect();
    match (name, args.as_slice()) {
      | ("init", _) => {},
      | ("roundTrip", _) => {
        let classic = self.system.classic().scheduler();
        let typed = classic.to_typed();
        self.observed.round_trip =
          if Arc::ptr_eq(&classic, &typed.to_classic()) { RoundTrip::Original } else { RoundTrip::Different };
      },
      | ("systemView", _) => {
        let typed = self.system.scheduler();
        self.observed.system_view = Arc::ptr_eq(&typed, &self.system.scheduler())
          && Arc::ptr_eq(&typed.to_classic(), &self.system.classic().scheduler());
      },
      | ("schedule", [mode, kind]) => self.schedule(Mode::from_trace(mode), PERIOD, PERIOD, kind),
      | ("advance", [ms]) => self.advance(ms.parse().expect("virtual time in milliseconds")),
      | ("complete" | "completeCancellation", _) => self.complete(),
      | ("cancel", _) => self.cancel(),
      | ("close", _) => self.close(),
      | ("reject", [mode, "long"]) => self.schedule(Mode::from_trace(mode), Duration::MAX, PERIOD, "plain"),
      | ("reject", [mode, "period"]) => self.schedule(Mode::from_trace(mode), PERIOD, Duration::ZERO, "plain"),
      | ("reject", [mode, "closed"]) => self.schedule(Mode::from_trace(mode), PERIOD, PERIOD, "plain"),
      | _ => panic!("unexpected step {action}"),
    }
  }
}

impl Drop for World {
  fn drop(&mut self) {
    if !panicking() {
      self.close();
    }
  }
}

#[derive(Deserialize)]
struct Row {
  action: String,
  seen: Observation,
}

type Departure = (usize, String, Observation, Observation);

fn traces(json: &str) -> BTreeMap<String, Vec<Row>> {
  from_str(json).expect("decode Quint scheduler traces")
}

fn replay(rows: Vec<Row>) -> Result<(), Departure> {
  let mut world = World::new(|system| View::Typed(system.classic().scheduler().to_typed()));
  for (index, row) in rows.into_iter().enumerate() {
    world.apply(&row.action);
    let observed = world.observe();
    if observed != row.seen {
      return Err((index, row.action, row.seen, observed));
    }
  }
  Ok(())
}

#[test]
fn typed_scheduler_adapter_replays_quint_runs() {
  let runs = traces(include_str!("typed_scheduler_adapter_traces.json"));
  assert_eq!(runs.len(), 13);
  for (run, rows) in runs {
    assert_eq!(replay(rows), Ok(()), "{run}");
  }
}

#[test]
fn typed_scheduler_adapter_rejects_wrong_classic_instance() {
  let mut runs = traces(include_str!("typed_scheduler_adapter_wrong_classic_traces.json"));
  let rows = runs.remove("roundTripTest").expect("mutant includes the round trip");
  let (index, action, expected, actual) = replay(rows).expect_err("returning a different classic scheduler must fail");
  assert_eq!((index, action.as_str()), (1, "roundTrip"));
  assert_eq!(expected.round_trip, RoundTrip::Different);
  assert_eq!(actual.round_trip, RoundTrip::Original);
}

#[test]
fn typed_scheduler_adapter_rejects_fixed_delay_instead_of_rate() {
  let mut runs = traces(include_str!("typed_scheduler_adapter_wrong_rate_traces.json"));
  let rows = runs.remove("fixedRateTest").expect("mutant includes the fixed-rate scenario");
  let (index, action, expected, actual) = replay(rows).expect_err("routing fixed rate to fixed delay must fail");
  assert_eq!((index, action.as_str()), (5, "advance(40)"));
  assert_eq!((expected.queued, actual.queued), (0, 1));
}

#[test]
fn typed_scheduler_adapter_rejects_accepting_closed_reentry() {
  let mut runs = traces(include_str!("typed_scheduler_adapter_accepts_closed_reentry_traces.json"));
  let rows = runs.remove("reentryAfterCloseTest").expect("mutant includes reentry after close");
  let (index, action, expected, actual) = replay(rows).expect_err("a closed scheduler must refuse reentry");
  assert_eq!((index, action.as_str()), (4, "complete"));
  assert_eq!((expected.nested, expected.reentry_rejected), (1, false));
  assert_eq!((actual.nested, actual.reentry_rejected), (0, true));
}

const SEED: u64 = 2272;

fn sample(seed: &mut u64, upper: u64) -> u64 {
  *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
  (*seed >> 32) % upper
}

fn compare_schedulers(
  mode: Mode,
  typed_mode: Mode,
  delay_ms: u64,
  period_ms: u64,
  seed: &mut u64,
) -> Option<&'static str> {
  let mut classic = World::new(|system| View::Classic(system.classic().scheduler()));
  let mut typed = World::new(|system| View::Typed(system.scheduler()));
  let delay = Duration::from_millis(delay_ms);
  let period = Duration::from_millis(period_ms);
  classic.schedule(mode, delay, period, "plain");
  typed.schedule(typed_mode, delay, period, "plain");
  for (name, ms) in [("first deadline", delay_ms + 20), ("executor stall", period_ms + 20)] {
    classic.advance(ms);
    typed.advance(ms);
    if classic.observe() != typed.observe() {
      return Some(name);
    }
  }
  classic.complete();
  typed.complete();
  let catch_up = 20 + sample(seed, 20);
  classic.advance(catch_up);
  typed.advance(catch_up);
  if classic.observe() != typed.observe() {
    return Some("after a late round");
  }
  compare_remaining_steps(&mut classic, &mut typed, seed)
}

fn compare_remaining_steps(classic: &mut World, typed: &mut World, seed: &mut u64) -> Option<&'static str> {
  for _ in 0..16 {
    match sample(seed, 6) {
      | 0 if classic.observe().queued != 0 => {
        classic.complete();
        typed.complete();
      },
      | 1 => {
        classic.cancel();
        typed.cancel();
      },
      | 2 => {
        classic.close();
        typed.close();
      },
      | _ => {
        let ms = sample(seed, 141);
        classic.advance(ms);
        typed.advance(ms);
      },
    }
    if classic.observe() != typed.observe() {
      return Some("after randomized action");
    }
  }
  None
}

#[test]
fn typed_scheduler_adapter_preserves_classic_behavior_with_seeded_inputs() {
  let mut seed = SEED;
  for mode in [Mode::Once, Mode::Delay, Mode::Rate] {
    for _ in 0..32 {
      let delay = sample(&mut seed, 101);
      let period = 50 + sample(&mut seed, 101);
      let departure = compare_schedulers(mode, mode, delay, period, &mut seed);
      assert_eq!(departure, None, "{mode:?}, delay={delay}, period={period}, seed={seed}");
    }
  }
}

#[test]
fn typed_scheduler_adapter_seeded_property_detects_wrong_repeat_mode() {
  let mut seed = SEED;
  let delay = sample(&mut seed, 101);
  let period = 50 + sample(&mut seed, 101);
  let departure = compare_schedulers(Mode::Rate, Mode::Delay, delay, period, &mut seed);
  assert_eq!(departure, Some("after a late round"));
}
