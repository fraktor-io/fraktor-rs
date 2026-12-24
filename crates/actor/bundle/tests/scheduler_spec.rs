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

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
//   actor-tests/src/test/scala/org/apache/pekko/actor/SchedulerSpec.scala
//
// Covers all 48 Rust-expressible cases from `SchedulerSpec`,
// `LightArrayRevolverSchedulerSpec`, and `LightArrayRevolverSchedulerAdjustConfigSpec` plus Slice C `ActorSystem` /
// `WeakActorSystem` / `ActorContext` / `RevolverSchedulerDriver` integration
// cases.

use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::{self, ThreadId};
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{RevolverSchedulerDriver, SystemClock};
use fraktor_actor_kernel::kernel::actor::actor_path::ActorPath;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::logging::{Error as LogError, EventSink, LogEvent, LogLevel};
use fraktor_actor_kernel::kernel::actor::scheduler::{
  Cancellable, FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, ScheduleError, Scheduler,
  SchedulerTask, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use fraktor_actor_kernel::kernel::actor::supervision::FailureCause;
use fraktor_actor_kernel::kernel::actor::supervision::{RestartWindow, SupervisorStrategy};
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::scheduler::{SchedulerTick, TickOutcome};
use fraktor_actor_port::Clock;

use core::any::Any;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::any;
use std::time::Instant;
const TICK: Duration = Duration::from_millis(10);

struct ManualClock {
  nanos: AtomicU64,
}

impl ManualClock {
  fn new(initial: Duration) -> Self {
    Self { nanos: AtomicU64::new(initial.as_nanos() as u64) }
  }

  fn from_raw_nanos(initial: u64) -> Self {
    Self { nanos: AtomicU64::new(initial) }
  }

  fn advance(&self, delta: Duration) {
    self.nanos.fetch_add(delta.as_nanos() as u64, Ordering::AcqRel);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire))
  }
}

fn system_with_clock(settings: SchedulerSettings) -> (ActorSystem, Arc<ManualClock>) {
  let setup = ActorSystemSetup::empty().with_setup(settings);
  let system = ActorSystem::with_setup("SchedulerSpec", Arc::new(ChannelBoundary::new()), setup);
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  system.set_clock(Arc::clone(&clock) as Arc<dyn Clock>);
  (system, clock)
}

fn default_system_with_clock() -> (ActorSystem, Arc<ManualClock>) {
  system_with_clock(SchedulerSettings::new(TICK).with_ticks_per_wheel(32))
}

/// Drives the system scheduler and actor mailboxes forward in `step` increments
/// across `total` virtual time.
fn drive_system_for(system: &mut ActorSystem, clock: &ManualClock, total: Duration, step: Duration) {
  let mut remaining = total;
  // Ingest any newly queued tasks at the current instant before advancing.
  drain_ticks_at_current_time(system);
  system.run_until_idle();
  while !remaining.is_zero() {
    let delta = remaining.min(step);
    clock.advance(delta);
    remaining -= delta;
    drain_ticks_at_current_time(system);
    system.run_until_idle();
  }
}

/// One error event as Pekko's `EventFilter[Exception](message)` observes it.
struct RecordedError {
  source: String,
  message: String,
  cause: Option<String>,
}

/// Records the error events the system publishes.
fn record_errors(system: &mut ActorSystem) -> Arc<Mutex<Vec<RecordedError>>> {
  let errors = Arc::new(Mutex::new(Vec::new()));
  let recorded = Arc::clone(&errors);
  let probe = system.function_ref("error-probe", move |_: Option<&ActorRef>, message: Message| {
    if let Some(error) = message.downcast_ref::<LogError>() {
      recorded.lock().unwrap().push(RecordedError {
        source: error.log_source().to_string(),
        message: error.message().expect("the event carries a message").to_string(),
        cause: error.cause_name().map(ToString::to_string),
      });
    }
  });
  assert!(system.event_stream().subscribe(Some(probe), EventClass::of::<LogError>()));
  system.run_until_idle();
  errors
}

/// Returns the messages of the errors the default dispatcher reported, after
/// checking that each carries the type of the panic value as its cause.
fn dispatcher_failures(errors: &Mutex<Vec<RecordedError>>) -> Vec<String> {
  errors
    .lock()
    .unwrap()
    .iter()
    .filter(|error| error.source == DEFAULT_DISPATCHER_ID)
    .map(|error| {
      assert_eq!(error.cause.as_deref(), Some(std::any::type_name::<&'static str>()), "{}", error.message);
      error.message.clone()
    })
    .collect()
}

/// Deterministic stand-in for the `ThreadLocalRandom` the original draws
/// delays from, so a failing run can be replayed.
struct Lcg(u64);

impl Lcg {
  fn new(seed: u64) -> Self {
    Self(seed)
  }

  fn below(&mut self, bound: u64) -> u64 {
    self.0 = self.0.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
    (self.0 >> 33) % bound
  }
}

/// A wheel outside any system, whose timer thread is the test, as the
/// original's `withScheduler` makes one (SchedulerSpec.scala:804-860). It is
/// handed over at the thread's first wait.
struct TimerThread {
  wheel: LightArrayRevolverScheduler,
  clock: Arc<ManualClock>,
}

impl TimerThread {
  fn start() -> Self {
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let settings = SchedulerSettings::new(TICK).with_ticks_per_wheel(32);
    let wheel = LightArrayRevolverScheduler::new(settings, Arc::clone(&clock) as Arc<dyn Clock>);
    let thread = Self { wheel, clock };
    assert_eq!(thread.next_wait(), TICK);
    thread
  }

  /// Runs the thread until it waits again, and returns for how long, as the
  /// original's `expectWait` does.
  fn next_wait(&self) -> Duration {
    for _ in 0..10_000 {
      match self.wheel.next_tick() {
        | TickOutcome::Advanced => {},
        | TickOutcome::Sleep(wait) => return wait,
        | TickOutcome::Stopped => panic!("the scheduler stopped"),
      }
    }
    panic!("the scheduler never asked to sleep")
  }

  /// Ends the thread's wait after `slept`, and returns its next wait.
  fn wake_up(&self, slept: Duration) -> Duration {
    self.clock.advance(slept);
    self.next_wait()
  }

  fn schedule_once(&self, delay: Duration, receiver: &ActorRef, message: Message) {
    let executor = Arc::new(InlineTaskExecutor::new());
    self
      .wheel
      .schedule_once_message(delay, receiver.clone(), message, receiver.no_sender(), executor)
      .expect("schedule a message");
  }
}

fn drain_ticks_at_current_time(system: &ActorSystem) {
  for _ in 0..10_000 {
    match system.advance_scheduler_tick() {
      | TickOutcome::Advanced => {},
      | TickOutcome::Sleep(_) | TickOutcome::Stopped => break,
    }
  }
}

#[derive(Clone, Copy)]
enum RepeatMode {
  FixedDelay,
  FixedRate,
}

impl RepeatMode {
  fn schedule_task(
    self,
    scheduler: &Arc<dyn Scheduler>,
    initial_delay: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    match self {
      | Self::FixedDelay => scheduler.schedule_with_fixed_delay(initial_delay, interval, task, executor),
      | Self::FixedRate => scheduler.schedule_at_fixed_rate(initial_delay, interval, task, executor),
    }
  }

  #[allow(clippy::too_many_arguments)]
  fn schedule_message(
    self,
    scheduler: &Arc<dyn Scheduler>,
    initial_delay: Duration,
    interval: Duration,
    receiver: ActorRef,
    message: Message,
    sender: ActorRef,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    match self {
      | Self::FixedDelay => {
        scheduler.schedule_with_fixed_delay_message(initial_delay, interval, receiver, message, sender, executor)
      },
      | Self::FixedRate => {
        scheduler.schedule_at_fixed_rate_message(initial_delay, interval, receiver, message, sender, executor)
      },
    }
  }
}

struct RecordingActor {
  messages: Arc<Mutex<Vec<String>>>,
}

impl Actor for RecordingActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<String>() {
      self.messages.lock().unwrap().push(text.clone());
    } else if let Some(text) = message.downcast_ref::<&'static str>() {
      self.messages.lock().unwrap().push((*text).to_string());
    };
    Ok(())
  }
}

fn spawn_recorder(system: &mut ActorSystem) -> (ActorRef, Arc<Mutex<Vec<String>>>) {
  let messages = Arc::new(Mutex::new(Vec::new()));
  let messages_for_actor = Arc::clone(&messages);
  let actor = system.actor_of(Props::new(move || RecordingActor { messages: Arc::clone(&messages_for_actor) }));
  system.run_until_idle();
  (actor, messages)
}

// ---------------------------------------------------------------------------
// Slice C integration tests (ActorSystem / WeakActorSystem / ActorContext /
// set_clock / terminate / RevolverSchedulerDriver)
// ---------------------------------------------------------------------------

#[test]
fn slice_c_set_clock_dynamically_delegates_to_system_scheduler() {
  let settings = SchedulerSettings::new(TICK).with_ticks_per_wheel(32);
  let mut system = ActorSystem::with_setup(
    "DynClock",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  );
  // Switch clock AFTER ActorSystem construction (when scheduler already exists).
  let clock = Arc::new(ManualClock::new(Duration::from_secs(1234)));
  system.set_clock(Arc::clone(&clock) as Arc<dyn Clock>);

  let fired = Arc::new(AtomicUsize::new(0));
  let fired_clone = Arc::clone(&fired);
  let exec = system.default_task_executor();
  system
    .scheduler()
    .schedule_once(
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::new(move || {
        fired_clone.fetch_add(1, Ordering::AcqRel);
      })),
      exec,
    )
    .expect("schedule_once should succeed");

  drive_system_for(&mut system, &clock, Duration::from_millis(40), TICK);
  assert_eq!(fired.load(Ordering::Acquire), 0);

  drive_system_for(&mut system, &clock, Duration::from_millis(20), TICK);
  assert_eq!(fired.load(Ordering::Acquire), 1);
}

#[test]
fn clock_switch_keeps_fixed_rate_deadlines() {
  let counts = clock_switch_fire_counts(Some(RepeatMode::FixedRate), Some(Duration::from_secs(100)));
  assert_eq!(counts, [0, 0, 1, 1, 1, 2]);
}

#[test]
fn clock_switch_backwards_keeps_fixed_rate_deadlines() {
  let counts = clock_switch_fire_counts(Some(RepeatMode::FixedRate), Some(Duration::from_secs(1)));
  assert_eq!(counts, [0, 0, 1, 1, 1, 2]);
}

#[test]
fn clock_switch_at_the_same_time_uses_the_replacement_clock() {
  let counts = clock_switch_fire_counts(Some(RepeatMode::FixedRate), Some(Duration::from_millis(10_020)));
  assert_eq!(counts, [0, 0, 1, 1, 1, 2]);
}

#[test]
fn clock_switch_control_fixed_rate_without_a_switch() {
  assert_eq!(clock_switch_fire_counts(Some(RepeatMode::FixedRate), None), [0, 0, 1, 1, 1, 2]);
}

#[test]
fn clock_switch_control_one_shot() {
  assert_eq!(clock_switch_fire_counts(None, Some(Duration::from_secs(100))), [0, 0, 1, 1, 1, 1]);
}

#[test]
fn clock_switch_control_fixed_delay() {
  let counts = clock_switch_fire_counts(Some(RepeatMode::FixedDelay), Some(Duration::from_secs(100)));
  assert_eq!(counts, [0, 0, 1, 1, 1, 2]);
}

#[test]
fn clock_switch_twice_keeps_existing_and_new_fixed_rate_deadlines() {
  let (system, original_clock) = default_system_with_clock();
  original_clock.advance(Duration::from_secs(10));
  let (existing_count, existing_task) = schedule_counted_task(&system, Some(RepeatMode::FixedRate));
  drain_ticks_at_current_time(&system);
  original_clock.advance(Duration::from_millis(20));
  drain_ticks_at_current_time(&system);

  let intermediate = Arc::new(ManualClock::new(Duration::from_secs(100)));
  system.set_clock(Arc::clone(&intermediate) as Arc<dyn Clock>);
  intermediate.advance(Duration::from_millis(20));
  drain_ticks_at_current_time(&system);

  let last = Arc::new(ManualClock::new(Duration::from_secs(1)));
  system.set_clock(Arc::clone(&last) as Arc<dyn Clock>);
  let (new_count, new_task) = schedule_counted_task(&system, Some(RepeatMode::FixedRate));
  let counts = [0, 50, 10, 0, 30, 10, 0, 50, 10, 30, 10].map(|delta_ms| {
    last.advance(Duration::from_millis(delta_ms));
    drain_ticks_at_current_time(&system);
    (existing_count.load(Ordering::Acquire), new_count.load(Ordering::Acquire))
  });
  existing_task.cancel();
  new_task.cancel();
  assert_eq!(counts, [(0, 0), (0, 0), (1, 0), (1, 0), (1, 0), (1, 1), (1, 1), (1, 1), (2, 1), (2, 1), (2, 2)]);
}

fn clock_switch_fire_counts(mode: Option<RepeatMode>, replacement_time: Option<Duration>) -> [usize; 6] {
  let (system, original_clock) = default_system_with_clock();
  original_clock.advance(Duration::from_secs(10));
  let (fired, handle) = schedule_counted_task(&system, mode);
  drain_ticks_at_current_time(&system);
  original_clock.advance(Duration::from_millis(20));
  drain_ticks_at_current_time(&system);

  let clock = if let Some(replacement_time) = replacement_time {
    let replacement = Arc::new(ManualClock::new(replacement_time));
    system.set_clock(Arc::clone(&replacement) as Arc<dyn Clock>);
    replacement
  } else {
    original_clock
  };

  // Sample at the swap, one tick before each deadline, and twice at the first deadline.
  let counts = [0, 70, 10, 0, 90, 10].map(|delta_ms| {
    clock.advance(Duration::from_millis(delta_ms));
    drain_ticks_at_current_time(&system);
    fired.load(Ordering::Acquire)
  });
  handle.cancel();
  counts
}

fn schedule_counted_task(system: &ActorSystem, mode: Option<RepeatMode>) -> (Arc<AtomicUsize>, Arc<dyn Cancellable>) {
  let scheduler = system.scheduler();
  let fired = Arc::new(AtomicUsize::new(0));
  let observer = Arc::clone(&fired);
  let task = Arc::new(FnSchedulerTask::new(move || {
    observer.fetch_add(1, Ordering::AcqRel);
  }));
  let delay = Duration::from_millis(100);
  let executor = system.default_task_executor();
  let handle = match mode {
    | Some(mode) => mode.schedule_task(&scheduler, delay, delay, task, executor),
    | None => scheduler.schedule_once(delay, task, executor),
  }
  .expect("the task should be scheduled");
  (fired, handle)
}

const CLOCK_READ_TIMEOUT: Duration = Duration::from_secs(5);

struct ClockReadPause {
  reader: ThreadId,
  captured: mpsc::Sender<Duration>,
  resume: mpsc::Receiver<()>,
}

struct PausableClock {
  time: ManualClock,
  pause: Mutex<Option<ClockReadPause>>,
}

impl Clock for PausableClock {
  fn monotonic(&self) -> Duration {
    let now = self.time.monotonic();
    let pause = {
      let mut pending = self.pause.lock().expect("lock clock pause");
      if pending.as_ref().is_some_and(|pause| pause.reader == thread::current().id()) {
        pending.take()
      } else {
        None
      }
    };

    let Some(pause) = pause else {
      return now;
    };
    if pause.captured.send(now).is_ok() {
      match pause.resume.recv_timeout(TestTimeFactor::from_env().dilated(CLOCK_READ_TIMEOUT)) {
        | Ok(()) | Err(mpsc::RecvTimeoutError::Disconnected) => {},
        | Err(mpsc::RecvTimeoutError::Timeout) => panic!("the clock read was not released"),
      }
    }
    now
  }
}

#[test]
fn clock_switch_during_tick_backwards_does_not_fire_early() {
  let counts = clock_switch_during_tick_fire_counts(Duration::from_millis(10_090), Some(Duration::from_secs(1)));
  assert_eq!(counts, [0, 1], "a backwards clock switch should preserve the last tick of delay");
}

#[test]
fn clock_switch_during_tick_forwards_fires_on_the_due_tick() {
  let counts = clock_switch_during_tick_fire_counts(Duration::from_millis(10_100), Some(Duration::from_secs(100)));
  assert_eq!(counts, [1, 1], "a due task should fire on the first tick across a forwards clock switch");
}

#[test]
fn clock_switch_during_tick_control_without_a_switch() {
  let before_due = clock_switch_during_tick_fire_counts(Duration::from_millis(10_090), None);
  let at_due = clock_switch_during_tick_fire_counts(Duration::from_millis(10_100), None);
  assert_eq!(before_due, [0, 1]);
  assert_eq!(at_due, [1, 1]);
}

fn clock_switch_during_tick_fire_counts(old_now: Duration, replacement_time: Option<Duration>) -> [usize; 2] {
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSettings::new(TICK).with_ticks_per_wheel(32));
  let system = ActorSystem::with_setup("ClockSwitchDuringTick", Arc::new(ChannelBoundary::new()), setup);
  let old_clock = Arc::new(PausableClock { time: ManualClock::new(Duration::from_secs(10)), pause: Mutex::new(None) });
  system.set_clock(Arc::clone(&old_clock) as Arc<dyn Clock>);
  let (fired, handle) = schedule_counted_task(&system, None);
  drain_ticks_at_current_time(&system);
  let before_due = Duration::from_millis(10_090);
  let deadline = before_due + TICK;
  old_clock.time.advance(Duration::from_millis(90));
  drain_ticks_at_current_time(&system);
  assert_eq!(fired.load(Ordering::Acquire), 0);
  old_clock.time.advance(old_now - before_due);

  let replacement = replacement_time.map(|time| Arc::new(ManualClock::new(time)));
  thread::scope(|scope| {
    let (captured, captured_rx) = mpsc::channel();
    let (resume_tx, resume) = mpsc::channel();
    let tick_system = &system;
    let tick_clock = &old_clock;
    let tick = scope.spawn(move || {
      let pause = ClockReadPause { reader: thread::current().id(), captured, resume };
      *tick_clock.pause.lock().expect("arm clock pause") = Some(pause);
      tick_system.advance_scheduler_tick()
    });

    assert_eq!(
      captured_rx
        .recv_timeout(TestTimeFactor::from_env().dilated(CLOCK_READ_TIMEOUT))
        .expect("tick did not read the old clock"),
      old_now
    );
    if let Some(clock) = &replacement {
      system.set_clock(Arc::clone(clock) as Arc<dyn Clock>);
    }
    resume_tx.send(()).expect("tick stopped waiting before the clock switch completed");
    let _outcome = tick.join().expect("paused tick panicked");
  });

  let after_paused_tick = fired.load(Ordering::Acquire);
  replacement.as_deref().unwrap_or(&old_clock.time).advance(deadline - old_now);
  drain_ticks_at_current_time(&system);
  let after_due_tick = fired.load(Ordering::Acquire);
  handle.cancel();
  [after_paused_tick, after_due_tick]
}

#[test]
fn slice_c_weak_actor_system_scheduler_is_reentrant_safe_inside_receive() {
  struct ReentrantActor {
    weak: WeakActorSystem,
    fired: Arc<AtomicUsize>,
  }

  impl Actor for ReentrantActor {
    fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      // Calling WeakActorSystem::scheduler() AND ActorContext::scheduler()
      // inside `receive` must not panic with `already borrowed`.
      let sched_from_weak = self.weak.scheduler();
      let exec_from_weak = self.weak.default_task_executor();
      let fired_w = Arc::clone(&self.fired);
      sched_from_weak
        .schedule_once(
          Duration::from_millis(20),
          Arc::new(FnSchedulerTask::new(move || {
            fired_w.fetch_add(1, Ordering::AcqRel);
          })),
          exec_from_weak,
        )
        .expect("schedule from weak inside receive");

      let sched_from_ctx = context.scheduler();
      let exec_from_ctx = context.default_task_executor();
      let fired_c = Arc::clone(&self.fired);
      sched_from_ctx
        .schedule_once(
          Duration::from_millis(20),
          Arc::new(FnSchedulerTask::new(move || {
            fired_c.fetch_add(10, Ordering::AcqRel);
          })),
          exec_from_ctx,
        )
        .expect("schedule from context inside receive");
      Ok(())
    }
  }

  let (mut system, clock) = default_system_with_clock();
  let weak = system.downgrade();
  let fired = Arc::new(AtomicUsize::new(0));
  let fired_clone = Arc::clone(&fired);
  let actor =
    system.actor_of(Props::new(move || ReentrantActor { weak: weak.clone(), fired: Arc::clone(&fired_clone) }));
  system.run_until_idle();

  actor.tell("go", system.dead_letters());
  system.run_until_idle();

  drive_system_for(&mut system, &clock, Duration::from_millis(30), TICK);
  assert_eq!(fired.load(Ordering::Acquire), 11);
}

#[test]
fn slice_c_actor_system_terminate_closes_scheduler_and_runs_task_run_on_close() {
  let (mut system, _clock) = default_system_with_clock();
  let scheduler = system.scheduler();
  let exec = system.default_task_executor();

  let normal_runs = Arc::new(AtomicUsize::new(0));
  let close_runs = Arc::new(AtomicUsize::new(0));
  let normal_clone = Arc::clone(&normal_runs);
  let close_clone = Arc::clone(&close_runs);

  scheduler
    .schedule_once(
      Duration::from_secs(10),
      Arc::new(FnSchedulerTask::new(move || {
        normal_clone.fetch_add(1, Ordering::AcqRel);
      })),
      Arc::clone(&exec),
    )
    .expect("schedule normal task");
  scheduler
    .schedule_once(
      Duration::from_secs(10),
      Arc::new(FnSchedulerTask::run_on_close(move || {
        close_clone.fetch_add(1, Ordering::AcqRel);
      })),
      Arc::clone(&exec),
    )
    .expect("schedule run_on_close task");

  system.terminate_and_run();

  assert_eq!(normal_runs.load(Ordering::Acquire), 0);
  assert_eq!(close_runs.load(Ordering::Acquire), 1);

  let err = scheduler
    .schedule_once(Duration::from_millis(10), Arc::new(FnSchedulerTask::new(|| {})), exec)
    .err()
    .expect("post-terminate schedule must fail");
  assert!(matches!(err, ScheduleError::SchedulerShutDown(_)));
}

/// Records the error events of a system that is terminating, when its
/// actors can no longer subscribe.
#[derive(Default)]
struct ErrorSink(Mutex<Vec<RecordedError>>);

impl EventSink for ErrorSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      self.0.lock().unwrap().push(RecordedError {
        source: event.log_source().to_string(),
        message: event.message().expect("the event carries a message").to_string(),
        cause: event.cause_name().map(ToString::to_string),
      });
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// LightArrayRevolverScheduler.scala:188-205 (`close`): a `TaskRunOnClose`
/// that throws is logged to the system's log as
/// `exception while executing timer task` with the exception as its cause,
/// not reported to its dispatcher, and the close tasks after it still run
/// (#1211).
#[test]
fn terminate_logs_a_failing_task_run_on_close_to_the_system_log_and_runs_the_rest() {
  let (mut system, _clock) = default_system_with_clock();
  let sink = Arc::new(ErrorSink::default());
  system.set_event_sink(sink.clone());
  let scheduler = system.scheduler();
  let exec = system.default_task_executor();
  let ran = Arc::new(AtomicUsize::new(0));
  for fails in [true, false, true] {
    let ran = Arc::clone(&ran);
    scheduler
      .schedule_once(
        Duration::from_secs(10),
        Arc::new(FnSchedulerTask::run_on_close(move || {
          ran.fetch_add(1, Ordering::AcqRel);
          assert!(!fails, "close task failed");
        })),
        Arc::clone(&exec),
      )
      .expect("schedule run_on_close task");
  }

  system.terminate_and_run();

  assert_eq!(ran.load(Ordering::Acquire), 3);
  let root = ActorPath::from_string("fraktor://SchedulerSpec").expect("the root path parses").to_string();
  let errors = sink.0.lock().unwrap();
  let logged: Vec<_> =
    errors.iter().map(|error| (error.source.as_str(), error.message.as_str(), error.cause.as_deref())).collect();
  let expected = (root.as_str(), "exception while executing timer task", Some(any::type_name::<&'static str>()));
  assert_eq!(logged, vec![expected, expected]);
}

const LONG_SHUTDOWN: Duration = Duration::from_secs(30_000_000);

fn dispatcher_on_injected_wheel(configured: Duration, actual: Duration, calls: Arc<AtomicUsize>) -> ActorSystemSetup {
  let dispatchers = Dispatchers::with_defaults().with_shutdown_timeout(DEFAULT_DISPATCHER_ID, LONG_SHUTDOWN);
  ActorSystemSetup::empty().with_setup(dispatchers).with_setup(SchedulerSettings::new(configured)).with_setup(
    SchedulerSetup::new(move |_, _, _| {
      calls.fetch_add(1, Ordering::SeqCst);
      Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(actual), Arc::new(SystemClock::new())))
        as Arc<dyn Scheduler>
    }),
  )
}

#[test]
fn injected_wheel_rejects_a_dispatcher_timeout_only_the_configured_tick_can_fit() {
  let calls = Arc::new(AtomicUsize::new(0));
  let setup = dispatcher_on_injected_wheel(TICK * 2, TICK, Arc::clone(&calls));
  let error = ActorSystem::try_with_setup("ShortWheel", Arc::new(ChannelBoundary::new()), setup)
    .expect_err("three billion ticks exceed the injected wheel's range");
  assert!(error.to_string().contains(DEFAULT_DISPATCHER_ID));
  assert!(error.to_string().contains("maximum delay"));
  assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[test]
fn injected_wheel_accepts_a_dispatcher_timeout_beyond_the_configured_range() {
  let calls = Arc::new(AtomicUsize::new(0));
  let setup = dispatcher_on_injected_wheel(TICK, TICK * 2, Arc::clone(&calls));
  let mut system = ActorSystem::try_with_setup("LongWheel", Arc::new(ChannelBoundary::new()), setup)
    .expect("the injected wheel can schedule 1.5 billion ticks");
  let handle = system
    .scheduler()
    .schedule_once(LONG_SHUTDOWN, Arc::new(FnSchedulerTask::new(|| {})), Arc::new(InlineTaskExecutor::new()))
    .expect("the wheel accepts the validated delay");
  assert!(handle.cancel());
  system.terminate_and_run();
  assert_eq!(calls.load(Ordering::SeqCst), 1);
}

fn injected_wheel_system(clock: Arc<dyn Clock>) -> (ActorSystem, Arc<LightArrayRevolverScheduler>) {
  let wheel = Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), clock));
  let injected = Arc::clone(&wheel);
  let setup = ActorSystemSetup::empty()
    .with_setup(SchedulerSetup::new(move |_, _, _| Arc::clone(&injected) as Arc<dyn Scheduler>));
  let system = ActorSystem::with_setup("InjectedWheel", Arc::new(ChannelBoundary::new()), setup);
  assert!(Arc::ptr_eq(&system.scheduler(), &(Arc::clone(&wheel) as Arc<dyn Scheduler>)));
  (system, wheel)
}

fn scheduled_signal(system: &ActorSystem) -> mpsc::Receiver<()> {
  let (sent, received) = mpsc::channel();
  system
    .scheduler()
    .schedule_once(
      TICK * 2,
      Arc::new(FnSchedulerTask::new(move || sent.send(()).unwrap())),
      Arc::new(InlineTaskExecutor::new()),
    )
    .unwrap();
  received
}

#[test]
fn injected_wheel_runs_on_manual_ticks_and_mailbox_drains() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let (mut system, wheel) = injected_wheel_system(clock.clone());
  system.set_clock(clock.clone());
  let first = scheduled_signal(&system);
  drain_ticks_at_current_time(&system);
  assert!(first.try_recv().is_err());
  clock.advance(TICK * 3);
  drain_ticks_at_current_time(&system);
  assert_eq!(first.try_recv(), Ok(()));

  let second = scheduled_signal(&system);
  system.run_until_idle();
  clock.advance(TICK * 3);
  system.run_until_idle();
  assert_eq!(second.try_recv(), Ok(()));
  system.terminate_and_run();
  assert!(wheel.is_closed());
}

#[test]
fn injected_wheel_runs_in_the_background_without_manual_ticks() {
  let (mut system, wheel) = injected_wheel_system(Arc::new(SystemClock::new()));
  let fired = scheduled_signal(&system).recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2)));
  system.terminate_and_run();
  assert!(wheel.is_closed());
  assert_eq!(fired, Ok(()));
}

#[test]
fn slice_c_revolver_scheduler_driver_executes_real_time_task_and_stops_cleanly() {
  let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
  let scheduler = Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(Duration::from_millis(5)), clock));
  let driver = RevolverSchedulerDriver::start(Arc::clone(&scheduler));

  let (tx, rx) = mpsc::channel();
  let exec: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  scheduler
    .schedule_once(
      Duration::from_millis(15),
      Arc::new(FnSchedulerTask::new(move || {
        let _ = tx.send(42u32);
      })),
      exec,
    )
    .expect("schedule_once on driver");

  assert_eq!(rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(2))), Ok(42));
  driver.close();
  assert!(scheduler.is_closed());
}

// ---------------------------------------------------------------------------
// Pekko SchedulerSpec: "using scheduleOnce" (8 cases)
// ---------------------------------------------------------------------------

#[test]
fn schedule_once_schedules_once() {
  let (mut system, clock) = default_system_with_clock();
  let (tick_actor, received) = spawn_recorder(&mut system);
  let count = Arc::new(AtomicUsize::new(0));
  let count_clone = Arc::clone(&count);
  let exec = system.default_task_executor();

  system
    .scheduler()
    .schedule_once_message(
      Duration::from_millis(300),
      tick_actor,
      Message::new("Tick"),
      system.dead_letters(),
      Arc::clone(&exec),
    )
    .expect("schedule message");
  system
    .scheduler()
    .schedule_once(
      Duration::from_millis(300),
      Arc::new(FnSchedulerTask::new(move || {
        count_clone.fetch_add(1, Ordering::AcqRel);
      })),
      exec,
    )
    .expect("schedule closure");

  drive_system_for(&mut system, &clock, Duration::from_millis(100), TICK);
  assert_eq!(received.lock().unwrap().len(), 0);
  assert_eq!(count.load(Ordering::Acquire), 0);

  drive_system_for(&mut system, &clock, Duration::from_millis(250), TICK);
  assert_eq!(received.lock().unwrap().len(), 1);
  assert_eq!(count.load(Ordering::Acquire), 1);

  drive_system_for(&mut system, &clock, Duration::from_millis(500), TICK);
  assert_eq!(received.lock().unwrap().len(), 1);
  assert_eq!(count.load(Ordering::Acquire), 1);
}

#[test]
fn schedule_once_is_cancellable() {
  let (mut system, clock) = default_system_with_clock();
  let (actor, received) = spawn_recorder(&mut system);
  let exec = system.default_task_executor();

  for _ in 0..10 {
    let c = system
      .scheduler()
      .schedule_once_message(
        Duration::from_secs(1),
        actor.clone(),
        Message::new("fail"),
        system.dead_letters(),
        Arc::clone(&exec),
      )
      .expect("schedule_once_message");
    assert!(c.cancel());
  }

  drive_system_for(&mut system, &clock, Duration::from_secs(2), Duration::from_millis(50));
  assert!(received.lock().unwrap().is_empty());
}

#[test]
fn schedule_once_is_canceled_if_cancel_performed_before_execution() {
  let (system, _clock) = default_system_with_clock();
  let task = system
    .scheduler()
    .schedule_once(Duration::from_secs(10), Arc::new(FnSchedulerTask::new(|| {})), system.default_task_executor())
    .expect("schedule");

  assert!(task.cancel());
  assert!(task.is_cancelled());
  assert!(!task.cancel());
  assert!(task.is_cancelled());
}

#[test]
fn schedule_once_notifies_callback_if_cancel_performed_before_execution() {
  let (system, _clock) = default_system_with_clock();
  let cancelled_count = Arc::new(AtomicUsize::new(0));
  let cancelled_clone = Arc::clone(&cancelled_count);

  let task = system
    .scheduler()
    .schedule_once(
      Duration::from_millis(100),
      Arc::new(FnSchedulerTask::with_on_cancel(
        || {},
        move || {
          cancelled_clone.fetch_add(1, Ordering::AcqRel);
        },
      )),
      system.default_task_executor(),
    )
    .expect("schedule");

  assert!(task.cancel());
  assert_eq!(cancelled_count.load(Ordering::Acquire), 1);
}

#[test]
fn schedule_once_not_canceled_if_cancel_performed_after_execution() {
  let (mut system, clock) = default_system_with_clock();
  let ran = Arc::new(AtomicBool::new(false));
  let ran_clone = Arc::clone(&ran);

  let task = system
    .scheduler()
    .schedule_once(
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(move || {
        ran_clone.store(true, Ordering::Release);
      })),
      system.default_task_executor(),
    )
    .expect("schedule");

  drive_system_for(&mut system, &clock, Duration::from_millis(20), TICK);
  assert!(ran.load(Ordering::Acquire));
  assert!(!task.cancel());
  assert!(!task.is_cancelled());
  assert!(!task.cancel());
  assert!(!task.is_cancelled());
}

#[test]
fn schedule_once_never_fires_prematurely() {
  struct PrematureCheckActor {
    clock: Arc<ManualClock>,
    received: Arc<AtomicUsize>,
    premature: Arc<AtomicUsize>,
  }

  impl Actor for PrematureCheckActor {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(&target_ns) = message.downcast_ref::<u64>() {
        let now_ns = self.clock.monotonic().as_nanos() as u64;
        if now_ns < target_ns {
          self.premature.fetch_add(1, Ordering::AcqRel);
        }
        self.received.fetch_add(1, Ordering::AcqRel);
      };
      Ok(())
    }
  }

  let (mut system, clock) = default_system_with_clock();
  let received = Arc::new(AtomicUsize::new(0));
  let premature = Arc::new(AtomicUsize::new(0));
  let clock_for_actor = Arc::clone(&clock);
  let received_for_actor = Arc::clone(&received);
  let premature_for_actor = Arc::clone(&premature);
  let actor = system.actor_of(Props::new(move || PrematureCheckActor {
    clock: Arc::clone(&clock_for_actor),
    received: Arc::clone(&received_for_actor),
    premature: Arc::clone(&premature_for_actor),
  }));
  system.run_until_idle();

  let exec = system.default_task_executor();
  let delay = Duration::from_millis(20);
  for _ in 0..300 {
    let target_ns = (clock.monotonic() + delay).as_nanos() as u64;
    system
      .scheduler()
      .schedule_once_message(delay, actor.clone(), Message::new(target_ns), system.dead_letters(), Arc::clone(&exec))
      .expect("schedule");
    drive_system_for(&mut system, &clock, Duration::from_millis(5), Duration::from_millis(5));
  }

  drive_system_for(&mut system, &clock, Duration::from_millis(100), Duration::from_millis(5));
  assert_eq!(premature.load(Ordering::Acquire), 0);
  assert_eq!(received.load(Ordering::Acquire), 300);
}

#[test]
fn schedule_once_handles_timeouts_equal_to_multiple_of_wheel_period() {
  // wheel_size = 32, tick = 10ms => wheel period = 320ms; 3200ms = 10 full rounds.
  let (mut system, clock) = default_system_with_clock();
  let fired = Arc::new(AtomicBool::new(false));
  let fired_clone = Arc::clone(&fired);

  let _job = system
    .scheduler()
    .schedule_once(
      Duration::from_millis(3200),
      Arc::new(FnSchedulerTask::new(move || {
        fired_clone.store(true, Ordering::Release);
      })),
      system.default_task_executor(),
    )
    .expect("schedule");

  drive_system_for(&mut system, &clock, Duration::from_millis(3190), TICK);
  assert!(!fired.load(Ordering::Acquire));

  drive_system_for(&mut system, &clock, Duration::from_millis(20), TICK);
  assert!(fired.load(Ordering::Acquire));
}

#[test]
fn schedule_once_survives_being_stressed_without_cancellation() {
  let (mut system, clock) = default_system_with_clock();
  let exec = system.default_task_executor();
  let n = 100_000usize;
  let fired = Arc::new(AtomicUsize::new(0));
  let premature = Arc::new(AtomicUsize::new(0));
  let mut delays = Lcg::new(192);

  for _ in 0..n {
    let delay = Duration::from_millis(delays.below(3000));
    let deadline = clock.monotonic() + delay;
    let (fired, premature, clock) = (Arc::clone(&fired), Arc::clone(&premature), Arc::clone(&clock));
    system
      .scheduler()
      .schedule_once(
        delay,
        Arc::new(FnSchedulerTask::new(move || {
          if clock.monotonic() < deadline {
            premature.fetch_add(1, Ordering::AcqRel);
          }
          fired.fetch_add(1, Ordering::AcqRel);
        })),
        Arc::clone(&exec),
      )
      .expect("schedule stress task");
  }

  drive_system_for(&mut system, &clock, Duration::from_secs(10), TICK);
  assert_eq!(fired.load(Ordering::Acquire), n);
  assert_eq!(premature.load(Ordering::Acquire), 0);
}

// ---------------------------------------------------------------------------
// Pekko SchedulerSpec: repeating schedules (FixedDelay & FixedRate, 9 x 2 = 18)
// ---------------------------------------------------------------------------

fn check_schedule_more_than_once(mode: RepeatMode) {
  struct CountingTickActor {
    ticks: usize,
    tocks: Arc<AtomicUsize>,
  }

  impl Actor for CountingTickActor {
    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      if self.ticks < 3 {
        self.tocks.fetch_add(1, Ordering::AcqRel);
        self.ticks += 1;
      };
      Ok(())
    }
  }

  let (mut system, clock) = default_system_with_clock();
  let tocks1 = Arc::new(AtomicUsize::new(0));
  let tocks2 = Arc::new(AtomicUsize::new(0));
  let t1 = Arc::clone(&tocks1);
  let t2 = Arc::clone(&tocks2);
  let actor1 = system.actor_of(Props::new(move || CountingTickActor { ticks: 0, tocks: Arc::clone(&t1) }));
  let actor2 = system.actor_of(Props::new(move || CountingTickActor { ticks: 0, tocks: Arc::clone(&t2) }));
  system.run_until_idle();

  let exec = system.default_task_executor();
  let c1 = mode
    .schedule_message(
      &system.scheduler(),
      Duration::ZERO,
      Duration::from_millis(50),
      actor1,
      Message::new("Tick"),
      system.dead_letters(),
      Arc::clone(&exec),
    )
    .expect("schedule message repeat");

  drive_system_for(&mut system, &clock, Duration::from_millis(200), TICK);
  assert_eq!(tocks1.load(Ordering::Acquire), 3);
  c1.cancel();

  let actor2_ref = actor2;
  let dead = system.dead_letters();
  let c2 = mode
    .schedule_task(
      &system.scheduler(),
      Duration::ZERO,
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::new(move || {
        actor2_ref.tell("Tick", dead.clone());
      })),
      exec,
    )
    .expect("schedule task repeat");

  drive_system_for(&mut system, &clock, Duration::from_millis(200), TICK);
  assert_eq!(tocks2.load(Ordering::Acquire), 3);
  c2.cancel();
}

#[test]
fn fixed_delay_schedules_more_than_once() {
  check_schedule_more_than_once(RepeatMode::FixedDelay);
}

#[test]
fn fixed_rate_schedules_more_than_once() {
  check_schedule_more_than_once(RepeatMode::FixedRate);
}

fn check_stop_continuous_scheduling_when_actor_terminated(mode: RepeatMode) {
  let (mut system, clock) = default_system_with_clock();
  let (actor, received) = spawn_recorder(&mut system);
  let dead_letters = Arc::new(AtomicUsize::new(0));
  let probe = system.function_ref("dead-letter-probe", {
    let dead_letters = Arc::clone(&dead_letters);
    move |_: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<DeadLetter>().is_some() {
        dead_letters.fetch_add(1, Ordering::AcqRel);
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(probe), EventClass::of::<DeadLetter>()));
  let exec = system.default_task_executor();

  let _handle = mode
    .schedule_message(
      &system.scheduler(),
      Duration::ZERO,
      Duration::from_millis(100),
      actor.clone(),
      Message::new("msg"),
      system.dead_letters(),
      exec,
    )
    .expect("schedule message");

  system.run_until_idle();
  assert_eq!(received.lock().unwrap().len(), 1);

  system.stop(&actor);
  system.run_until_idle();

  drive_system_for(&mut system, &clock, Duration::from_millis(500), TICK);
  assert_eq!(received.lock().unwrap().len(), 1);
  // The first round after the stop goes to dead letters and ends the
  // repetition, so no later round reaches the stopped actor either.
  assert_eq!(dead_letters.load(Ordering::Acquire), 1);
  drive_system_for(&mut system, &clock, Duration::from_millis(500), TICK);
  assert_eq!(dead_letters.load(Ordering::Acquire), 1);
}

#[test]
fn fixed_delay_stops_continuous_scheduling_if_receiving_actor_terminated() {
  check_stop_continuous_scheduling_when_actor_terminated(RepeatMode::FixedDelay);
}

#[test]
fn fixed_rate_stops_continuous_scheduling_if_receiving_actor_terminated() {
  check_stop_continuous_scheduling_when_actor_terminated(RepeatMode::FixedRate);
}

fn check_stop_continuous_scheduling_on_exception(mode: RepeatMode) {
  let (mut system, clock) = default_system_with_clock();
  let errors = record_errors(&mut system);
  let count = Arc::new(AtomicUsize::new(0));
  let count_clone = Arc::clone(&count);
  let seen = Arc::new(Mutex::new(Vec::new()));
  let seen_clone = Arc::clone(&seen);

  let _handle = mode
    .schedule_task(
      &system.scheduler(),
      Duration::ZERO,
      Duration::from_millis(20),
      Arc::new(FnSchedulerTask::new(move || {
        let c = count_clone.fetch_add(1, Ordering::AcqRel) + 1;
        seen_clone.lock().unwrap().push(c);
        assert!(c != 3, "TEST");
      })),
      system.default_task_executor(),
    )
    .expect("schedule");

  drive_system_for(&mut system, &clock, Duration::from_millis(200), TICK);
  assert_eq!(*seen.lock().unwrap(), vec![1, 2, 3]);
  assert_eq!(dispatcher_failures(&errors), vec!["TEST".to_string()]);
}

#[test]
fn fixed_delay_stops_continuous_scheduling_if_task_throws_exception() {
  check_stop_continuous_scheduling_on_exception(RepeatMode::FixedDelay);
}

#[test]
fn fixed_rate_stops_continuous_scheduling_if_task_throws_exception() {
  check_stop_continuous_scheduling_on_exception(RepeatMode::FixedRate);
}

fn check_stop_continuous_scheduling_on_illegal_state(mode: RepeatMode) {
  let (mut system, clock) = default_system_with_clock();
  let errors = record_errors(&mut system);
  let exec = system.default_task_executor();

  // Case 1: first run fails
  let count1 = Arc::new(AtomicUsize::new(0));
  let c1 = Arc::clone(&count1);
  let seen1 = Arc::new(Mutex::new(Vec::new()));
  let s1 = Arc::clone(&seen1);
  let _h1 = mode
    .schedule_task(
      &system.scheduler(),
      Duration::ZERO,
      Duration::from_millis(20),
      Arc::new(FnSchedulerTask::new(move || {
        let c = c1.fetch_add(1, Ordering::AcqRel) + 1;
        if c == 1 {
          panic!("TEST-1");
        } else {
          s1.lock().unwrap().push(c);
        }
      })),
      Arc::clone(&exec),
    )
    .expect("schedule case 1");

  drive_system_for(&mut system, &clock, Duration::from_millis(200), TICK);
  assert!(seen1.lock().unwrap().is_empty());
  assert_eq!(count1.load(Ordering::Acquire), 1);
  assert_eq!(dispatcher_failures(&errors), vec!["TEST-1".to_string()]);

  // Case 2: later run fails
  let count2 = Arc::new(AtomicUsize::new(0));
  let c2 = Arc::clone(&count2);
  let seen2 = Arc::new(Mutex::new(Vec::new()));
  let s2 = Arc::clone(&seen2);
  let _h2 = mode
    .schedule_task(
      &system.scheduler(),
      Duration::ZERO,
      Duration::from_millis(20),
      Arc::new(FnSchedulerTask::new(move || {
        let c = c2.fetch_add(1, Ordering::AcqRel) + 1;
        s2.lock().unwrap().push(c);
        assert!(c != 3, "TEST-3");
      })),
      exec,
    )
    .expect("schedule case 2");

  drive_system_for(&mut system, &clock, Duration::from_millis(200), TICK);
  assert_eq!(*seen2.lock().unwrap(), vec![1, 2, 3]);
  assert_eq!(dispatcher_failures(&errors), vec!["TEST-1".to_string(), "TEST-3".to_string()]);
}

#[test]
fn fixed_delay_stops_continuous_scheduling_if_task_throws_illegal_state_exception() {
  check_stop_continuous_scheduling_on_illegal_state(RepeatMode::FixedDelay);
}

#[test]
fn fixed_rate_stops_continuous_scheduling_if_task_throws_illegal_state_exception() {
  check_stop_continuous_scheduling_on_illegal_state(RepeatMode::FixedRate);
}

fn check_cancellable_during_initial_delay(mode: RepeatMode) {
  let (mut system, clock) = default_system_with_clock();
  let ticks = Arc::new(AtomicUsize::new(0));
  let ticks_clone = Arc::clone(&ticks);

  let handle = mode
    .schedule_task(
      &system.scheduler(),
      Duration::from_millis(200),
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(move || {
        ticks_clone.fetch_add(1, Ordering::AcqRel);
      })),
      system.default_task_executor(),
    )
    .expect("schedule");

  drive_system_for(&mut system, &clock, Duration::from_millis(10), TICK);
  assert!(handle.cancel());
  drive_system_for(&mut system, &clock, Duration::from_millis(300), TICK);
  assert_eq!(ticks.load(Ordering::Acquire), 0);
}

#[test]
fn fixed_delay_is_cancellable_during_initial_delay() {
  check_cancellable_during_initial_delay(RepeatMode::FixedDelay);
}

#[test]
fn fixed_rate_is_cancellable_during_initial_delay() {
  check_cancellable_during_initial_delay(RepeatMode::FixedRate);
}

fn check_cancellable_after_initial_delay(mode: RepeatMode) {
  let (mut system, clock) = default_system_with_clock();
  let ticks = Arc::new(AtomicUsize::new(0));
  let ticks_clone = Arc::clone(&ticks);

  let handle = mode
    .schedule_task(
      &system.scheduler(),
      Duration::from_millis(90),
      Duration::from_millis(500),
      Arc::new(FnSchedulerTask::new(move || {
        ticks_clone.fetch_add(1, Ordering::AcqRel);
      })),
      system.default_task_executor(),
    )
    .expect("schedule");

  drive_system_for(&mut system, &clock, Duration::from_millis(200), TICK);
  assert_eq!(ticks.load(Ordering::Acquire), 1);
  assert!(handle.cancel());
  drive_system_for(&mut system, &clock, Duration::from_millis(600), TICK);
  assert_eq!(ticks.load(Ordering::Acquire), 1);
}

#[test]
fn fixed_delay_is_cancellable_after_initial_delay() {
  check_cancellable_after_initial_delay(RepeatMode::FixedDelay);
}

#[test]
fn fixed_rate_is_cancellable_after_initial_delay() {
  check_cancellable_after_initial_delay(RepeatMode::FixedRate);
}

fn check_notify_callback_if_cancel_after_initial_delay(mode: RepeatMode) {
  let (mut system, clock) = default_system_with_clock();
  let runs = Arc::new(AtomicUsize::new(0));
  let runs_clone = Arc::clone(&runs);
  let cancelled = Arc::new(AtomicUsize::new(0));
  let cancelled_clone = Arc::clone(&cancelled);

  let handle = mode
    .schedule_task(
      &system.scheduler(),
      Duration::from_millis(90),
      Duration::from_millis(500),
      Arc::new(FnSchedulerTask::with_on_cancel(
        move || {
          runs_clone.fetch_add(1, Ordering::AcqRel);
        },
        move || {
          cancelled_clone.fetch_add(1, Ordering::AcqRel);
        },
      )),
      system.default_task_executor(),
    )
    .expect("schedule");

  drive_system_for(&mut system, &clock, Duration::from_millis(290), TICK);
  assert_eq!(runs.load(Ordering::Acquire), 1, "the first run happens after the initial delay");
  assert!(handle.cancel());
  assert_eq!(cancelled.load(Ordering::Acquire), 1);
}

#[test]
fn fixed_delay_notifies_callback_if_cancel_performed_after_initial_delay() {
  check_notify_callback_if_cancel_after_initial_delay(RepeatMode::FixedDelay);
}

#[test]
fn fixed_rate_notifies_callback_if_cancel_performed_after_initial_delay() {
  check_notify_callback_if_cancel_after_initial_delay(RepeatMode::FixedRate);
}

fn check_pick_up_schedule_after_actor_restart(mode: RepeatMode) {
  struct RestartableActor {
    pings: Arc<AtomicUsize>,
    restarted: Arc<AtomicUsize>,
  }

  impl Actor for RestartableActor {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(&msg) = message.downcast_ref::<&'static str>() {
        match msg {
          | "Ping" => {
            self.pings.fetch_add(1, Ordering::AcqRel);
          },
          | "Crash" => panic!("CRASH"),
          | _ => {},
        }
      };
      Ok(())
    }

    fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
      self.restarted.fetch_add(1, Ordering::AcqRel);
      Ok(())
    }
  }

  struct SupervisorActor {
    pings: Arc<AtomicUsize>,
    restarted: Arc<AtomicUsize>,
    child_slot: Arc<Mutex<Option<ActorRef>>>,
  }

  impl Actor for SupervisorActor {
    fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let pings = Arc::clone(&self.pings);
      let restarted = Arc::clone(&self.restarted);
      let child = context
        .actor_of(
          Props::new(move || RestartableActor { pings: Arc::clone(&pings), restarted: Arc::clone(&restarted) }),
          "worker",
        )
        .expect("spawn worker");
      *self.child_slot.lock().unwrap() = Some(child);
      Ok(())
    }

    fn supervisor_strategy(&self) -> SupervisorStrategy {
      SupervisorStrategy::all_for_one(3, RestartWindow::Within(Duration::from_secs(1)))
    }

    fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  let (mut system, clock) = default_system_with_clock();
  let errors = record_errors(&mut system);
  let pings = Arc::new(AtomicUsize::new(0));
  let restarted = Arc::new(AtomicUsize::new(0));
  let child_slot = Arc::new(Mutex::new(None));
  let p = Arc::clone(&pings);
  let r = Arc::clone(&restarted);
  let c = Arc::clone(&child_slot);
  let _sup = system.actor_of(Props::new(move || SupervisorActor {
    pings: Arc::clone(&p),
    restarted: Arc::clone(&r),
    child_slot: Arc::clone(&c),
  }));
  system.run_until_idle();

  let actor = child_slot.lock().unwrap().clone().expect("child created");
  let crash_source = actor.path().to_string();
  let exec = system.default_task_executor();
  let _rep = mode
    .schedule_message(
      &system.scheduler(),
      Duration::from_millis(500),
      Duration::from_millis(500),
      actor.clone(),
      Message::new("Ping"),
      system.dead_letters(),
      Arc::clone(&exec),
    )
    .expect("schedule pings");
  let _crash = system
    .scheduler()
    .schedule_once_message(Duration::from_millis(1000), actor, Message::new("Crash"), system.dead_letters(), exec)
    .expect("schedule crash");

  drive_system_for(&mut system, &clock, Duration::from_millis(3500), TICK);
  assert_eq!(restarted.load(Ordering::Acquire), 1);
  assert!(pings.load(Ordering::Acquire) >= 6);
  // EventFilter[Exception]("CRASH", occurrences = 1)
  let crashes: Vec<(String, Option<String>)> = errors
    .lock()
    .unwrap()
    .iter()
    .filter(|error| error.message == "CRASH")
    .map(|error| (error.source.clone(), error.cause.clone()))
    .collect();
  assert_eq!(crashes, vec![(crash_source, Some(std::any::type_name::<&'static str>().to_string()))]);
}

#[test]
fn fixed_delay_picks_up_schedule_after_actor_restart() {
  check_pick_up_schedule_after_actor_restart(RepeatMode::FixedDelay);
}

#[test]
fn fixed_rate_picks_up_schedule_after_actor_restart() {
  check_pick_up_schedule_after_actor_restart(RepeatMode::FixedRate);
}

fn check_different_initial_delay_and_frequency(mode: RepeatMode) {
  let (mut system, clock) = default_system_with_clock();
  let fire_times = Arc::new(Mutex::new(Vec::new()));
  let fire_times_clone = Arc::clone(&fire_times);
  let clock_clone = Arc::clone(&clock);

  let handle = mode
    .schedule_task(
      &system.scheduler(),
      Duration::from_secs(1),
      Duration::from_millis(300),
      Arc::new(FnSchedulerTask::new(move || {
        fire_times_clone.lock().unwrap().push(clock_clone.monotonic());
      })),
      system.default_task_executor(),
    )
    .expect("schedule");

  drive_system_for(&mut system, &clock, Duration::from_millis(1700), TICK);
  handle.cancel();
  let times = fire_times.lock().unwrap().clone();
  assert_eq!(times.len(), 3);
  assert!(times[0] >= Duration::from_secs(1));
  assert!(times[2] >= Duration::from_millis(1600) && times[2] <= Duration::from_millis(1650));
}

#[test]
fn fixed_delay_schedules_with_different_initial_delay_and_frequency() {
  check_different_initial_delay_and_frequency(RepeatMode::FixedDelay);
}

#[test]
fn fixed_rate_schedules_with_different_initial_delay_and_frequency() {
  check_different_initial_delay_and_frequency(RepeatMode::FixedRate);
}

// ---------------------------------------------------------------------------
// Pekko SchedulerSpec: "using scheduleAtFixedRate" (2 cases) &
//                      "using scheduleWithFixedDelay" (1 case)
// ---------------------------------------------------------------------------

#[test]
fn fixed_rate_adjusts_for_scheduler_inaccuracy() {
  let (mut system, clock) = default_system_with_clock();
  let count = Arc::new(AtomicUsize::new(0));
  let count_clone = Arc::clone(&count);
  let handle = system
    .scheduler()
    .schedule_at_fixed_rate(
      Duration::from_millis(25),
      Duration::from_millis(25),
      Arc::new(FnSchedulerTask::new(move || {
        count_clone.fetch_add(1, Ordering::AcqRel);
      })),
      system.default_task_executor(),
    )
    .expect("schedule_at_fixed_rate");

  // 200 * 25ms = 5000ms => rate should be ~40/s despite 10ms tick granularity.
  drive_system_for(&mut system, &clock, Duration::from_millis(5000), TICK);
  handle.cancel();
  let n = count.load(Ordering::Acquire);
  assert!((195..=205).contains(&n), "expected ~200 fires in 5000ms, got {n}");
}

#[test]
fn fixed_rate_not_affected_by_long_running_task() {
  let (system, clock) = default_system_with_clock();
  let count = Arc::new(AtomicUsize::new(0));
  let count_clone = Arc::clone(&count);
  let clock_clone = Arc::clone(&clock);
  let handle = system
    .scheduler()
    .schedule_at_fixed_rate(
      Duration::from_millis(225),
      Duration::from_millis(225),
      Arc::new(FnSchedulerTask::new(move || {
        // Simulate 100ms task work on the virtual clock.
        clock_clone.advance(Duration::from_millis(100));
        count_clone.fetch_add(1, Ordering::AcqRel);
      })),
      system.default_task_executor(),
    )
    .expect("schedule_at_fixed_rate");

  // Advance until virtual clock reaches 5000ms.
  while clock.monotonic() < Duration::from_millis(5000) {
    clock.advance(TICK);
    drain_ticks_at_current_time(&system);
  }
  handle.cancel();
  let n = count.load(Ordering::Acquire);
  // 5000 / 225 = 22.2 => rate ~4.4/s (not slowed down to 5000 / 325 = 15).
  assert!((20..=24).contains(&n), "expected ~22 fires in 5000ms, got {n}");
}

#[test]
fn fixed_delay_keeps_delay_after_task_completed() {
  let (system, clock) = default_system_with_clock();
  let count = Arc::new(AtomicUsize::new(0));
  let count_clone = Arc::clone(&count);
  let clock_clone = Arc::clone(&clock);
  let handle = system
    .scheduler()
    .schedule_with_fixed_delay(
      Duration::from_millis(125),
      Duration::from_millis(125),
      Arc::new(FnSchedulerTask::new(move || {
        // Simulate 100ms task work on the virtual clock.
        clock_clone.advance(Duration::from_millis(100));
        count_clone.fetch_add(1, Ordering::AcqRel);
      })),
      system.default_task_executor(),
    )
    .expect("schedule_with_fixed_delay");

  while clock.monotonic() < Duration::from_millis(2800) {
    clock.advance(TICK);
    drain_ticks_at_current_time(&system);
  }
  handle.cancel();
  let n = count.load(Ordering::Acquire);
  // Effective period = round_up(125ms, 10ms) + 100ms = 230ms => 2800 / 230 ~= 12.
  assert!((11..=13).contains(&n), "expected ~12 fires in 2800ms, got {n}");
}

// ---------------------------------------------------------------------------
// Pekko LightArrayRevolverSchedulerSpec: "using scheduleOnce" (10 cases)
// ---------------------------------------------------------------------------

#[test]
fn lars_schedule_once_rejects_tasks_scheduled_too_far_into_the_future() {
  let (system, _clock) = default_system_with_clock();
  let max_delay = TICK * (i32::MAX as u32);
  let exec = system.default_task_executor();

  system
    .scheduler()
    .schedule_once_message(
      max_delay,
      system.dead_letters(),
      Message::new("OK"),
      system.dead_letters(),
      Arc::clone(&exec),
    )
    .expect("max_delay should be accepted");

  let err = system
    .scheduler()
    .schedule_once_message(
      max_delay + TICK,
      system.dead_letters(),
      Message::new("Too far"),
      system.dead_letters(),
      exec,
    )
    .err()
    .expect("max_delay + tick must be rejected");
  assert!(matches!(err, ScheduleError::DelayTooLong(_)));
}

#[test]
fn lars_schedule_once_survives_being_stressed_with_cancellation() {
  let (mut system, clock) = default_system_with_clock();
  let exec = system.default_task_executor();
  let executed = Arc::new(AtomicUsize::new(0));
  let n = 1_000_000usize;
  let mut tasks = Vec::with_capacity(n);
  let mut delays = Lcg::new(489);

  for _ in 0..n {
    let executed_clone = Arc::clone(&executed);
    let c = system
      .scheduler()
      .schedule_once(
        Duration::from_millis(delays.below(3000)),
        Arc::new(FnSchedulerTask::new(move || {
          executed_clone.fetch_add(1, Ordering::AcqRel);
        })),
        Arc::clone(&exec),
      )
      .expect("schedule");
    tasks.push(c);
  }

  // Get somewhat into the middle of things, then cancel every task.
  drive_system_for(&mut system, &clock, Duration::from_millis(500), TICK);
  let mut cancelled = 0usize;
  for t in &tasks {
    t.cancel();
    if t.is_cancelled() {
      cancelled += 1;
    }
  }
  assert!(cancelled > 0 && cancelled < n, "cancelled {cancelled} of {n}");

  drive_system_for(&mut system, &clock, Duration::from_secs(10), TICK);
  assert_eq!(executed.load(Ordering::Acquire) + cancelled, n);

  // expectNoMessage(1.second)
  let settled = executed.load(Ordering::Acquire);
  drive_system_for(&mut system, &clock, Duration::from_secs(1), TICK);
  assert_eq!(executed.load(Ordering::Acquire), settled);
}

#[test]
fn lars_schedule_once_survives_vicious_enqueueing() {
  let clock = Arc::new(ManualClock::new(Duration::ZERO));
  let settings = SchedulerSettings::new(TICK).with_ticks_per_wheel(2);
  let scheduler = Arc::new(LightArrayRevolverScheduler::new(settings, Arc::clone(&clock) as Arc<dyn Clock>));
  let driver = RevolverSchedulerDriver::start(Arc::clone(&scheduler));
  let exec: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let counter = Arc::new(AtomicUsize::new(0));

  // Another thread keeps enqueueing zero-delay tasks and moving the clock
  // until the scheduler refuses them after `close`.
  let progress = Arc::new(AtomicUsize::new(0));
  let terminated = {
    let (scheduler, clock, exec, progress) =
      (Arc::clone(&scheduler), Arc::clone(&clock), Arc::clone(&exec), Arc::clone(&progress));
    thread::spawn(move || {
      let mut rounds = 0usize;
      while scheduler
        .schedule_once(Duration::ZERO, Arc::new(FnSchedulerTask::run_on_close(|| {})), Arc::clone(&exec))
        .is_ok()
      {
        thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
        clock.advance(TICK);
        rounds += 1;
        progress.store(rounds, Ordering::Release);
      }
      rounds
    })
  };

  let n = 1_000_000usize;
  let mut delays = Lcg::new(524);
  for _ in 0..n {
    let delay = if delays.below(2) == 0 { TICK * 2 } else { TICK };
    let c = Arc::clone(&counter);
    scheduler
      .schedule_once(
        delay,
        Arc::new(FnSchedulerTask::run_on_close(move || {
          c.fetch_add(1, Ordering::AcqRel);
        })),
        Arc::clone(&exec),
      )
      .expect("enqueue");
  }
  // The original closes while the other thread is still enqueueing; wait for
  // it to have run more than 10 rounds so a slow thread start cannot skew the
  // count it reports.
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(Duration::from_secs(30));
  while progress.load(Ordering::Acquire) <= 10 {
    assert!(std::time::Instant::now() < deadline, "the enqueueing thread made no progress");
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(1)));
  }
  driver.close();

  assert!(terminated.join().expect("enqueueing thread") > 10);
  assert_eq!(counter.load(Ordering::Acquire), n);
}

#[test]
fn lars_executes_multiple_jobs_at_once_when_expiring_multiple_buckets() {
  let (mut system, _clock) = default_system_with_clock();
  let (actor, received) = spawn_recorder(&mut system);
  let thread = TimerThread::start();

  for i in 0..4u32 {
    thread.schedule_once(TICK / 2 + TICK * i, &actor, Message::new("hello"));
  }
  // expectNoMessage(step)
  system.run_until_idle();
  assert!(received.lock().unwrap().is_empty());

  // wakeUp(step); expectWait(step)
  assert_eq!(thread.wake_up(TICK), TICK);
  // wakeUp(step * 4 + step / 2); expectWait(step / 2): the four expired
  // buckets are delivered at once.
  assert_eq!(thread.wake_up(TICK * 4 + TICK / 2), TICK / 2);
  system.run_until_idle();
  assert_eq!(received.lock().unwrap().as_slice(), ["hello"; 4]);
}

#[test]
fn lars_properly_defers_jobs_even_when_timer_thread_oversleeps() {
  let (mut system, _clock) = default_system_with_clock();
  let (actor, received) = spawn_recorder(&mut system);
  let thread = TimerThread::start();

  thread.schedule_once(TICK * 3, &actor, Message::new("hello"));
  // The thread takes the job in only when it has slept five ticks. The three
  // ticks of the job start there.
  assert_eq!(thread.wake_up(TICK * 5), TICK);
  assert_eq!(thread.wake_up(TICK * 2), TICK);
  system.run_until_idle();
  assert!(received.lock().unwrap().is_empty());

  assert_eq!(thread.wake_up(TICK), TICK);
  system.run_until_idle();
  assert_eq!(received.lock().unwrap().as_slice(), ["hello"]);
}

#[test]
fn lars_correctly_wraps_around_wheel_rounds() {
  let (mut system, clock) = system_with_clock(SchedulerSettings::new(TICK).with_ticks_per_wheel(2));
  let (actor, received) = spawn_recorder(&mut system);
  let exec = system.default_task_executor();
  let start = TICK / 2;

  for i in 0..4u32 {
    system
      .scheduler()
      .schedule_once_message(
        start + TICK * i,
        actor.clone(),
        Message::new(format!("hello-{i}")),
        system.dead_letters(),
        Arc::clone(&exec),
      )
      .expect("schedule");
  }

  // Ingest at t=0.
  drain_ticks_at_current_time(&system);
  system.run_until_idle();
  assert!(received.lock().unwrap().is_empty());

  for expected_idx in 0..4usize {
    clock.advance(TICK);
    drain_ticks_at_current_time(&system);
    system.run_until_idle();
    assert_eq!(received.lock().unwrap().len(), expected_idx + 1);
    assert_eq!(received.lock().unwrap()[expected_idx], format!("hello-{expected_idx}"));
  }
}

#[test]
fn lars_correctly_executes_jobs_when_clock_wraps_around() {
  let settings = SchedulerSettings::new(TICK).with_ticks_per_wheel(32);
  let start_nanos = (i64::MAX as u64) - 20_000_000;
  let clock = Arc::new(ManualClock::from_raw_nanos(start_nanos));
  let mut system = ActorSystem::with_setup(
    "ClockWrap",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(settings),
  );
  system.set_clock(Arc::clone(&clock) as Arc<dyn Clock>);

  let (actor, received) = spawn_recorder(&mut system);
  let exec = system.default_task_executor();
  let start = TICK / 2;

  for i in 0..4u32 {
    system
      .scheduler()
      .schedule_once_message(
        start + TICK * i,
        actor.clone(),
        Message::new(format!("wrap-{i}")),
        system.dead_letters(),
        Arc::clone(&exec),
      )
      .expect("schedule");
  }

  drain_ticks_at_current_time(&system);
  system.run_until_idle();
  assert!(received.lock().unwrap().is_empty());

  for expected_idx in 0..4usize {
    clock.advance(TICK);
    drain_ticks_at_current_time(&system);
    system.run_until_idle();
    assert_eq!(received.lock().unwrap().len(), expected_idx + 1);
    assert_eq!(received.lock().unwrap()[expected_idx], format!("wrap-{expected_idx}"));
  }
}

#[test]
fn lars_correctly_wraps_around_ticks() {
  let (mut system, clock) = default_system_with_clock();
  let exec: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let fired = Arc::new(Mutex::new(Vec::<u32>::new()));
  let schedule = |system: &ActorSystem, delay: Duration, label: u32| {
    let fired = Arc::clone(&fired);
    system
      .scheduler()
      .schedule_once(
        delay,
        Arc::new(FnSchedulerTask::new(move || fired.lock().unwrap().push(label))),
        Arc::clone(&exec),
      )
      .expect("schedule across i32::MAX wrap");
  };

  // The first task fixes the wheel's origin at time zero and leaves the wheel
  // empty once it has run.
  schedule(&system, TICK, 0);
  system.run_until_idle();
  clock.advance(TICK);
  system.run_until_idle();
  assert_eq!(*fired.lock().unwrap(), [0]);

  // After a quiet gap of almost 2^31 ticks, the empty wheel catches up in one
  // step and ingests the 40 new tasks at tick i32::MAX - 20, so half of them
  // fall due after the tick counter wraps.
  clock.advance(TICK * (i32::MAX as u32 - 22));
  for label in 1..=40u32 {
    schedule(&system, TICK * label, label);
  }
  system.run_until_idle();
  assert_eq!(*fired.lock().unwrap(), [0]);

  for label in 1..=40u32 {
    clock.advance(TICK);
    system.run_until_idle();
    assert_eq!(fired.lock().unwrap().last().copied(), Some(label), "the task due at tick {label} after the gap");
  }
  assert_eq!(*fired.lock().unwrap(), (0..=40).collect::<Vec<u32>>());
}

#[test]
fn lars_reliably_rejects_jobs_when_shutting_down() {
  let clock: Arc<dyn Clock> = Arc::new(SystemClock::new());
  let scheduler = Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), clock));
  let driver = RevolverSchedulerDriver::start(Arc::clone(&scheduler));
  let exec: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let counter = Arc::new(AtomicUsize::new(0));
  let accepted = Arc::new(AtomicUsize::new(0));
  let closed = Arc::new(AtomicBool::new(false));

  // The closer starts once scheduling is under way instead of after a fixed
  // sleep, so closing always overlaps the scheduling loop however the threads
  // are paced.
  let close_after = 100_000usize;
  let closer = {
    let scheduler = Arc::clone(&scheduler);
    let accepted = Arc::clone(&accepted);
    let closed = Arc::clone(&closed);
    thread::spawn(move || {
      while accepted.load(Ordering::Acquire) < close_after {
        thread::yield_now();
      }
      scheduler.close();
      closed.store(true, Ordering::Release);
    })
  };

  let headroom = 200usize;
  let cap = 1_000_000usize;
  let mut successes = 0usize;
  let mut failures = 0usize;

  while failures < headroom {
    if successes == cap {
      while !closed.load(Ordering::Acquire) {
        thread::yield_now();
      }
    }
    let closed_before_schedule = closed.load(Ordering::Acquire);
    let c = Arc::clone(&counter);
    match scheduler.schedule_once(
      Duration::from_millis(100),
      Arc::new(FnSchedulerTask::run_on_close(move || {
        c.fetch_add(1, Ordering::AcqRel);
      })),
      Arc::clone(&exec),
    ) {
      | Ok(_) => {
        assert!(!closed_before_schedule, "accepted a job after close returned");
        successes += 1;
        accepted.store(successes, Ordering::Release);
      },
      | Err(ScheduleError::SchedulerShutDown(_)) => failures += 1,
      | Err(other) => panic!("unexpected error: {other}"),
    }
  }

  closer.join().expect("closer thread");
  driver.close();
  assert!(successes >= close_after);
  assert_eq!(failures, headroom);
  assert_eq!(counter.load(Ordering::Acquire), successes);
}

#[test]
fn lars_runs_task_run_on_close_when_scheduler_is_closed() {
  let clock: Arc<dyn Clock> = Arc::new(ManualClock::new(Duration::ZERO));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), clock);
  let exec: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let normal = Arc::new(AtomicUsize::new(0));
  let counter = Arc::new(AtomicUsize::new(0));

  let c1 = Arc::clone(&normal);
  scheduler
    .schedule_once(
      Duration::from_secs(10),
      Arc::new(FnSchedulerTask::new(move || {
        c1.fetch_add(1, Ordering::AcqRel);
      })),
      Arc::clone(&exec),
    )
    .expect("normal");

  let c2 = Arc::clone(&counter);
  scheduler
    .schedule_once(
      Duration::from_secs(10),
      Arc::new(FnSchedulerTask::run_on_close(move || {
        c2.fetch_add(1, Ordering::AcqRel);
      })),
      exec,
    )
    .expect("run_on_close");

  scheduler.close();
  assert_eq!(counter.load(Ordering::Acquire), 1);
  assert_eq!(normal.load(Ordering::Acquire), 0);
}

// ---------------------------------------------------------------------------
// Pekko LightArrayRevolverSchedulerSpec: validation (zero interval & too far)
// (8 Rust-expressible cases; 4 negative-duration cases cannot be represented
//  by `core::time::Duration` and are owner-approved exclusions)
// ---------------------------------------------------------------------------

#[test]
fn lars_fixed_rate_rejects_zero_interval() {
  let (mut system, clock) = default_system_with_clock();
  let (actor, received) = spawn_recorder(&mut system);
  let err = system
    .scheduler()
    .schedule_at_fixed_rate_message(
      Duration::from_millis(100),
      Duration::ZERO,
      actor,
      Message::new("Not Allowed"),
      system.dead_letters(),
      system.default_task_executor(),
    )
    .err()
    .expect("zero interval must fail");
  assert!(matches!(err, ScheduleError::InvalidPeriod(_)));
  drive_system_for(&mut system, &clock, Duration::from_secs(1), Duration::from_millis(50));
  assert!(received.lock().unwrap().is_empty());
}

#[test]
fn lars_fixed_delay_rejects_zero_interval() {
  let (mut system, clock) = default_system_with_clock();
  let (actor, received) = spawn_recorder(&mut system);
  let err = system
    .scheduler()
    .schedule_with_fixed_delay_message(
      Duration::from_millis(100),
      Duration::ZERO,
      actor,
      Message::new("Not Allowed"),
      system.dead_letters(),
      system.default_task_executor(),
    )
    .err()
    .expect("zero interval must fail");
  assert!(matches!(err, ScheduleError::InvalidPeriod(_)));
  drive_system_for(&mut system, &clock, Duration::from_secs(1), Duration::from_millis(50));
  assert!(received.lock().unwrap().is_empty());
}

fn check_reject_periodic_too_far_in_future(mode: RepeatMode) {
  let (system, _clock) = default_system_with_clock();
  let max_delay = TICK * (i32::MAX as u32);
  let exec = system.default_task_executor();

  mode
    .schedule_message(
      &system.scheduler(),
      max_delay,
      Duration::from_secs(1),
      system.dead_letters(),
      Message::new("OK"),
      system.dead_letters(),
      Arc::clone(&exec),
    )
    .expect("max_delay should be accepted");

  let err = mode
    .schedule_message(
      &system.scheduler(),
      max_delay + TICK,
      Duration::from_secs(1),
      system.dead_letters(),
      Message::new("Too far"),
      system.dead_letters(),
      exec,
    )
    .err()
    .expect("max_delay + tick must fail");
  assert!(matches!(err, ScheduleError::DelayTooLong(_)));
}

#[test]
fn lars_fixed_delay_rejects_periodic_tasks_scheduled_too_far_into_the_future() {
  check_reject_periodic_too_far_in_future(RepeatMode::FixedDelay);
}

#[test]
fn lars_fixed_rate_rejects_periodic_tasks_scheduled_too_far_into_the_future() {
  check_reject_periodic_too_far_in_future(RepeatMode::FixedRate);
}

fn check_reject_periodic_too_long_interval(mode: RepeatMode) {
  let (mut system, clock) = default_system_with_clock();
  let (actor, received) = spawn_recorder(&mut system);
  let max_delay = TICK * (i32::MAX as u32);
  let exec = system.default_task_executor();

  let handle = mode
    .schedule_message(
      &system.scheduler(),
      Duration::from_millis(100),
      max_delay,
      actor.clone(),
      Message::new("OK"),
      system.dead_letters(),
      Arc::clone(&exec),
    )
    .expect("max_delay interval should be accepted");

  drive_system_for(&mut system, &clock, Duration::from_millis(120), TICK);
  assert_eq!(received.lock().unwrap().as_slice(), ["OK"]);
  handle.cancel();

  let err = mode
    .schedule_message(
      &system.scheduler(),
      Duration::from_millis(100),
      max_delay + TICK,
      actor,
      Message::new("Too long"),
      system.dead_letters(),
      exec,
    )
    .err()
    .expect("max_delay + tick interval must fail");
  assert!(matches!(err, ScheduleError::DelayTooLong(_)));

  drive_system_for(&mut system, &clock, Duration::from_millis(200), TICK);
  assert_eq!(received.lock().unwrap().as_slice(), ["OK"]);
}

#[test]
fn lars_fixed_delay_rejects_periodic_tasks_with_too_long_interval() {
  check_reject_periodic_too_long_interval(RepeatMode::FixedDelay);
}

#[test]
fn lars_fixed_rate_rejects_periodic_tasks_with_too_long_interval() {
  check_reject_periodic_too_long_interval(RepeatMode::FixedRate);
}

fn check_adapter_reject_zero_interval(mode: RepeatMode) {
  let (mut system, clock) = default_system_with_clock();
  let (actor, received) = spawn_recorder(&mut system);
  let err = mode
    .schedule_message(
      &system.scheduler(),
      Duration::from_millis(100),
      Duration::ZERO,
      actor,
      Message::new("Not Allowed"),
      system.dead_letters(),
      system.default_task_executor(),
    )
    .err()
    .expect("zero interval must fail");
  assert!(matches!(err, ScheduleError::InvalidPeriod(_)));
  drive_system_for(&mut system, &clock, Duration::from_millis(200), TICK);
  assert!(received.lock().unwrap().is_empty());
}

#[test]
fn lars_adapter_fixed_delay_rejects_zero_interval() {
  check_adapter_reject_zero_interval(RepeatMode::FixedDelay);
}

#[test]
fn lars_adapter_fixed_rate_rejects_zero_interval() {
  check_adapter_reject_zero_interval(RepeatMode::FixedRate);
}

// ---------------------------------------------------------------------------
// Pekko LightArrayRevolverSchedulerAdjustConfigSpec (L870)
// ---------------------------------------------------------------------------

/// With `error-on-tick-duration-verification-failed = off`, a 1 ns tick is
/// raised to 10 ms on Windows and to 1 ms elsewhere.
#[test]
fn lars_adjusts_the_tick_duration_when_verification_failure_is_not_an_error() {
  let settings = SchedulerSettings::new(Duration::from_nanos(1)).with_error_on_tick_duration_verification_failed(false);
  let (system, _clock) = system_with_clock(settings);
  let expected_tick = if cfg!(windows) { Duration::from_millis(10) } else { Duration::from_millis(1) };

  assert!((system.scheduler().max_frequency() - 1.0 / expected_tick.as_secs_f64()).abs() < 1e-9);
}
