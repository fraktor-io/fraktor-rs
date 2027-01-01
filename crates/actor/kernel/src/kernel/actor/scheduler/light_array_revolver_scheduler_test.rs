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

use crate::kernel::tests::dilated;
mod driver_restart_mbt_test;

use alloc::boxed::Box;
use alloc::collections::VecDeque;
use alloc::format;
use alloc::string::String;
use alloc::vec;
use alloc::vec::Vec;
use core::any::Any;
use core::time::Duration;
use portable_atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use spin::Mutex;

use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dead_letter::DeadLetter;
use crate::kernel::actor::scheduler::{
  FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, RepeatControl, ScheduleError, Scheduler,
  SchedulerLogEvent, SchedulerTask, TaskExecutor,
};
use crate::kernel::actor::setup::{ActorSystemSetup, SchedulerSetup};
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory;
use crate::kernel::event::EventClass;
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::{ChannelBoundary, CondvarSignal, UnwindCatcher};
use fraktor_actor_domain::actor::CatchUpTickBudget;
use fraktor_actor_port::scheduler::{SchedulerCloseError, TickOutcome};
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{Clock, WakeSignal, WakeSignalFactory};
use fraktor_actor_port::{ExecutionFailure, RejectedExecution, Runnable};

mod failure_catcher_replacement_mbt_test;

use crate::kernel::actor::supervision::ActorError;
use core::mem;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::mpsc;
use std::sync::Mutex as StdMutex;
use std::thread;
use std::time::Instant;

// Replays specs/scheduler_worker.qnt traces on the scheduler (#1513).
mod scheduler_worker_mbt_test;

// Replays specs/scheduler_catch_up.qnt traces on the scheduler (#1710).
mod scheduler_catch_up_mbt_test;

// A thread paused between its clock read and the wheel lock (#2276, #3020, #3044).
mod stale_clock_read_test;

// Replays scheduler_clock_read_impl.qnt traces on the scheduler (#2276, #3020, #3044).
mod scheduler_clock_read_mbt_test;

// How long the scheduler's thread holds the log of its system (#2829).
mod driver_log_release_test;

// Replays scheduler_driver_log_impl.qnt traces on the thread of the scheduler (#2829).
mod driver_log_release_mbt_test;

// The sleep of the scheduler's thread, which only `close` cuts short (#3245).
mod driver_sleep_test;

// Replays scheduler_driver_sleep_impl.qnt traces on the thread of the scheduler (#3245).
mod driver_sleep_mbt_test;

// The wheel of a system that is driven by hand.
mod hand_moved_wheel_test;

// Two drives of a wheel that no thread moves, and its overdue tasks.
mod hand_drive_order_test;

// Replays scheduler_wheel_turn_impl.qnt traces on the scheduler (#3067).
mod scheduler_wheel_turn_mbt_test;

impl super::SchedulerInner {
  pub(super) fn set_failure_catcher(&self, catcher: Option<Arc<dyn FailureCatcher>>) {
    let replaced = self.failure_catcher.with(|slot| mem::replace(slot, catcher));
    drop(replaced);
  }
}

struct ManualClock {
  nanos: AtomicU64,
}

impl ManualClock {
  fn new(initial_nanos: u64) -> Self {
    Self { nanos: AtomicU64::new(initial_nanos) }
  }

  fn advance(&self, by: Duration) {
    let delta = u64::try_from(by.as_nanos()).expect("advance fits in u64 nanos");
    self.nanos.fetch_add(delta, Ordering::SeqCst);
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::SeqCst))
  }
}

struct RecordingExecutor {
  failures: Mutex<Vec<String>>,
}

impl RecordingExecutor {
  fn new() -> Self {
    Self { failures: Mutex::new(Vec::new()) }
  }

  fn failures(&self) -> Vec<String> {
    self.failures.lock().clone()
  }
}

impl TaskExecutor for RecordingExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }

  fn report_failure(&self, message: Option<&str>) {
    self.failures.lock().push(String::from(message.unwrap_or_default()));
  }
}

struct ScriptedFailureCatcher {
  fail_on_call: usize,
  calls: AtomicUsize,
}

impl ScriptedFailureCatcher {
  fn fail_on(fail_on_call: usize) -> Self {
    Self { fail_on_call, calls: AtomicUsize::new(0) }
  }
}

impl FailureCatcher for ScriptedFailureCatcher {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    let call_index = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
    body();
    if call_index == self.fail_on_call {
      RunOutcome::Failed { message: Some(String::from("boom")), cause_type: "test::Boom", payload: None }
    } else {
      RunOutcome::Completed
    }
  }
}

fn drain_until_sleep(scheduler: &LightArrayRevolverScheduler) -> Duration {
  loop {
    match scheduler.next_tick() {
      | TickOutcome::Advanced => {},
      | TickOutcome::Sleep(duration) => return duration,
      | TickOutcome::Stopped => panic!("unexpected Stopped while draining ticks"),
    }
  }
}

struct SinkActor {
  received: Arc<AtomicUsize>,
}

impl Actor for SinkActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.received.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

#[test]
fn schedule_once_zero_delay_executes_immediately_and_is_not_cancellable() {
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::defaults(), clock);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let ran = Arc::new(AtomicUsize::new(0));
  let ran_clone = Arc::clone(&ran);

  let cancellable = scheduler
    .schedule_once(
      Duration::ZERO,
      Arc::new(FnSchedulerTask::new(move || {
        ran_clone.fetch_add(1, Ordering::SeqCst);
      })),
      executor,
    )
    .expect("zero delay succeeds");

  assert_eq!(ran.load(Ordering::SeqCst), 1);
  assert!(!cancellable.cancel());
  assert!(!cancellable.is_cancelled());
}

#[test]
fn a_due_time_is_refused_where_a_delay_is_and_does_not_come_at_once() {
  let tick = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(tick), Arc::clone(&clock) as Arc<dyn Clock>);
  drain_until_sleep(&scheduler);
  clock.advance(Duration::from_millis(3));
  let now = clock.monotonic();
  let longest = tick * i32::MAX as u32;

  assert!(matches!(scheduler.due_time(now, now + longest + tick * 2), Err(ScheduleError::DelayTooLong(_))));
  let far = scheduler.due_time(now, tick + longest).expect("the longest delay from the next boundary");
  let ran = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&ran);
  let task = Arc::new(FnSchedulerTask::new(move || {
    count.fetch_add(1, Ordering::SeqCst);
  }));
  drop(scheduler.schedule_at(far, task, Arc::new(InlineTaskExecutor::new())).expect("the scheduler runs"));
  for _ in 0..3 {
    drain_until_sleep(&scheduler);
    clock.advance(tick);
  }
  assert_eq!(ran.load(Ordering::SeqCst), 0);
}

#[test]
fn schedule_once_never_fires_prematurely() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  // Initial tick 0 -> sleep 10ms.
  assert_eq!(drain_until_sleep(&scheduler), step);

  let fired_at = Arc::new(Mutex::new(Vec::<(u32, Duration)>::new()));
  for (id, delay) in [(1, Duration::from_millis(5)), (2, Duration::from_millis(15)), (3, Duration::from_millis(25))] {
    let fired_clone = Arc::clone(&fired_at);
    let clock_clone = Arc::clone(&clock);
    let _ = scheduler
      .schedule_once(
        delay,
        Arc::new(FnSchedulerTask::new(move || {
          fired_clone.lock().push((id, clock_clone.monotonic()));
        })),
        Arc::clone(&executor),
      )
      .expect("schedule_once");
  }

  // Advance to 10ms: check_queue runs at 10ms, tasks are placed at 20ms, 30ms, 40ms.
  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert!(fired_at.lock().is_empty());

  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert_eq!(fired_at.lock().as_slice(), &[(1, Duration::from_millis(20))]);

  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert_eq!(fired_at.lock().as_slice(), &[(1, Duration::from_millis(20)), (2, Duration::from_millis(30))]);

  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert_eq!(
    fired_at.lock().as_slice(),
    &[(1, Duration::from_millis(20)), (2, Duration::from_millis(30)), (3, Duration::from_millis(40))]
  );
}

#[test]
fn schedule_once_cancel_before_and_after_execution() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  assert_eq!(drain_until_sleep(&scheduler), step);

  let cancelled_ran = Arc::new(AtomicUsize::new(0));
  let cancelled_cb = Arc::new(AtomicUsize::new(0));
  let c1 = scheduler
    .schedule_once(
      step,
      Arc::new(FnSchedulerTask::with_on_cancel(
        {
          let r = Arc::clone(&cancelled_ran);
          move || {
            r.fetch_add(1, Ordering::SeqCst);
          }
        },
        {
          let cb = Arc::clone(&cancelled_cb);
          move || {
            cb.fetch_add(1, Ordering::SeqCst);
          }
        },
      )),
      Arc::clone(&executor),
    )
    .expect("schedule c1");

  let executed_ran = Arc::new(AtomicUsize::new(0));
  let executed_cb = Arc::new(AtomicUsize::new(0));
  let c2 = scheduler
    .schedule_once(
      step,
      Arc::new(FnSchedulerTask::with_on_cancel(
        {
          let r = Arc::clone(&executed_ran);
          move || {
            r.fetch_add(1, Ordering::SeqCst);
          }
        },
        {
          let cb = Arc::clone(&executed_cb);
          move || {
            cb.fetch_add(1, Ordering::SeqCst);
          }
        },
      )),
      executor,
    )
    .expect("schedule c2");

  // Cancel c1 before execution.
  assert!(c1.cancel());
  assert!(!c1.cancel());
  assert!(c1.is_cancelled());
  assert_eq!(cancelled_cb.load(Ordering::SeqCst), 1);

  // Ingest and fire c2.
  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);

  assert_eq!(cancelled_ran.load(Ordering::SeqCst), 0);
  assert_eq!(executed_ran.load(Ordering::SeqCst), 1);
  assert!(!c2.cancel());
  assert!(!c2.is_cancelled());
  assert_eq!(executed_cb.load(Ordering::SeqCst), 0);
}

#[test]
fn schedule_with_fixed_delay_repeats_and_stops_on_cancel() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  assert_eq!(drain_until_sleep(&scheduler), step);

  let count = Arc::new(AtomicUsize::new(0));
  let on_cancel = Arc::new(AtomicUsize::new(0));
  let handle = scheduler
    .schedule_with_fixed_delay(
      step,
      Duration::from_millis(20),
      Arc::new(FnSchedulerTask::with_on_cancel(
        {
          let c = Arc::clone(&count);
          move || {
            c.fetch_add(1, Ordering::SeqCst);
          }
        },
        {
          let cb = Arc::clone(&on_cancel);
          move || {
            cb.fetch_add(1, Ordering::SeqCst);
          }
        },
      )),
      executor,
    )
    .expect("schedule_with_fixed_delay");

  // Advance 10ms (ingest) -> 20ms (1st fire, schedules 2nd at +20ms) -> 40ms (2nd fire).
  for _ in 0..4 {
    clock.advance(step);
    let _ = drain_until_sleep(&scheduler);
  }
  assert_eq!(count.load(Ordering::SeqCst), 2);

  assert!(handle.cancel());
  assert!(handle.is_cancelled());
  assert_eq!(on_cancel.load(Ordering::SeqCst), 1);

  for _ in 0..5 {
    clock.advance(step);
    let _ = drain_until_sleep(&scheduler);
  }
  assert_eq!(count.load(Ordering::SeqCst), 2);
}

#[test]
fn schedule_with_fixed_delay_zero_initial_delay_remains_cancellable() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  assert_eq!(drain_until_sleep(&scheduler), step);

  let count = Arc::new(AtomicUsize::new(0));
  let handle = scheduler
    .schedule_with_fixed_delay(
      Duration::ZERO,
      Duration::from_millis(20),
      Arc::new(FnSchedulerTask::new({
        let c = Arc::clone(&count);
        move || {
          c.fetch_add(1, Ordering::SeqCst);
        }
      })),
      executor,
    )
    .expect("zero initial delay");

  assert_eq!(count.load(Ordering::SeqCst), 1);
  assert!(handle.cancel());
  assert!(handle.is_cancelled());

  for _ in 0..5 {
    clock.advance(step);
    let _ = drain_until_sleep(&scheduler);
  }
  assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[test]
fn schedule_at_fixed_rate_compensates_for_drift() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  // Move to tick 1, sleep 10ms.
  assert_eq!(drain_until_sleep(&scheduler), step);

  let fires = Arc::new(Mutex::new(Vec::<Duration>::new()));
  let handle = scheduler
    .schedule_at_fixed_rate(
      Duration::from_millis(20),
      Duration::from_millis(20),
      Arc::new(FnSchedulerTask::new({
        let fires_clone = Arc::clone(&fires);
        let clock_clone = Arc::clone(&clock);
        move || {
          let now = clock_clone.monotonic();
          fires_clone.lock().push(now);
          // On first execution, simulate long-running work (+15ms) so drift = 15ms.
          if fires_clone.lock().len() == 1 {
            clock_clone.advance(Duration::from_millis(15));
          }
        }
      })),
      executor,
    )
    .expect("schedule_at_fixed_rate");

  // Ingest at t=10ms -> placed at tick 3 (t=30ms).
  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert!(fires.lock().is_empty());

  // Advance to t=20ms: tick 2.
  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert!(fires.lock().is_empty());

  // Advance to t=30ms: tick 3 fires 1st run (advances clock to 45ms -> drift = 45 - 20 = 25ms -> next delay = 1ns -> ticks = 0).
  // Next call to drain_until_sleep advances tick 4 (40ms <= 45ms), then at tick 5 (50ms > 45ms) check_queue sees ticks == 0 and fires 2nd run immediately!
  clock.advance(step);
  let sleep = drain_until_sleep(&scheduler);
  assert_eq!(sleep, Duration::from_millis(5));
  assert_eq!(fires.lock().as_slice(), &[Duration::from_millis(30), Duration::from_millis(45)]);

  handle.cancel();
}

#[test]
fn oversleep_defers_pending_tasks_instead_of_firing_immediately() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  assert_eq!(drain_until_sleep(&scheduler), step);

  let ran = Arc::new(AtomicUsize::new(0));
  let _ = scheduler
    .schedule_once(
      step * 3,
      Arc::new(FnSchedulerTask::new({
        let r = Arc::clone(&ran);
        move || {
          r.fetch_add(1, Ordering::SeqCst);
        }
      })),
      executor,
    )
    .expect("schedule_once");

  // Oversleep by 5 * step (50ms): task must be deferred, not fired immediately.
  clock.advance(step * 5);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert_eq!(ran.load(Ordering::SeqCst), 0);

  // Advance 2 * step (70ms): still not fired.
  clock.advance(step * 2);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert_eq!(ran.load(Ordering::SeqCst), 0);

  // Advance 1 * step (80ms): fires now.
  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert_eq!(ran.load(Ordering::SeqCst), 1);
}

#[test]
fn wheel_wrap_around_executes_tasks_across_multiple_rounds() {
  let step = Duration::from_millis(10);
  let settings = SchedulerSettings::new(step).with_ticks_per_wheel(2);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(settings, Arc::clone(&clock) as Arc<dyn Clock>);
  assert_eq!(scheduler.inner.wheel.with(|wheel| wheel.wheel_size()), 2);

  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  assert_eq!(drain_until_sleep(&scheduler), step);

  let order = Arc::new(Mutex::new(Vec::<u32>::new()));
  let half = step / 2;
  for i in 0u32..4 {
    let order_clone = Arc::clone(&order);
    let _ = scheduler
      .schedule_once(
        half + step * i,
        Arc::new(FnSchedulerTask::new(move || {
          order_clone.lock().push(i);
        })),
        Arc::clone(&executor),
      )
      .expect("schedule_once");
  }

  // Ingest at t = 10ms.
  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert!(order.lock().is_empty());

  for expected in 0u32..4 {
    clock.advance(step);
    assert_eq!(drain_until_sleep(&scheduler), step);
    let recorded = order.lock().clone();
    assert_eq!(recorded.last().copied(), Some(expected));
  }
  assert_eq!(order.lock().as_slice(), &[0, 1, 2, 3]);
}

#[test]
fn clock_wrap_around_executes_scheduled_tasks() {
  let step = Duration::from_millis(10);
  let start_nanos = (i64::MAX as u64) - 20_000_000;
  let clock = Arc::new(ManualClock::new(start_nanos));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  assert_eq!(drain_until_sleep(&scheduler), step);

  let order = Arc::new(Mutex::new(Vec::<u32>::new()));
  let half = step / 2;
  for i in 0u32..4 {
    let order_clone = Arc::clone(&order);
    let _ = scheduler
      .schedule_once(
        half + step * i,
        Arc::new(FnSchedulerTask::new(move || {
          order_clone.lock().push(i);
        })),
        Arc::clone(&executor),
      )
      .expect("schedule_once");
  }

  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert!(order.lock().is_empty());

  for expected in 0u32..4 {
    clock.advance(step);
    assert_eq!(drain_until_sleep(&scheduler), step);
    let recorded = order.lock().clone();
    assert_eq!(recorded.last().copied(), Some(expected));
  }
  assert_eq!(order.lock().as_slice(), &[0, 1, 2, 3]);
}

#[test]
fn tick_wrap_around_executes_scheduled_tasks() {
  let step = Duration::from_millis(10);
  let ticks_before_wrap = i32::MAX as u32 - 5;
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  // The empty wheel catches up with a clock that has run for almost 2^31
  // ticks in one step, the way the system's driver moves it after a quiet gap.
  clock.advance(step * ticks_before_wrap);

  let order = Arc::new(Mutex::new(Vec::<u32>::new()));
  let half = step / 2;
  for i in 0u32..12 {
    let order_clone = Arc::clone(&order);
    let _ = scheduler
      .schedule_once(
        half + step * i,
        Arc::new(FnSchedulerTask::new(move || {
          order_clone.lock().push(i);
        })),
        Arc::clone(&executor),
      )
      .expect("schedule_once");
  }

  // Ingests the tasks right after the wheel caught up, at tick i32::MAX - 4.
  scheduler.fire_due_tasks(&|| {});
  assert!(order.lock().is_empty());

  for expected in 0u32..12 {
    clock.advance(step);
    assert_eq!(drain_until_sleep(&scheduler), step);
    let recorded = order.lock().clone();
    assert_eq!(recorded.last().copied(), Some(expected));
  }
  let expected_all: Vec<u32> = (0u32..12).collect();
  assert_eq!(*order.lock(), expected_all);
}

#[test]
fn terminating_the_system_closes_its_injected_scheduler() {
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSetup::new(|_, _, _| {
    Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::defaults(), Arc::new(ManualClock::new(0))))
      as Arc<dyn Scheduler>
  }));
  for delay in [Duration::from_millis(10), Duration::from_secs(1), Duration::from_secs(60)] {
    for pending in [1, 3, 8] {
      let mut system = ActorSystem::with_setup("InjectedClose", Arc::new(ChannelBoundary::new()), setup.clone());
      let scheduler = system.scheduler();
      let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
      let mut counters = Vec::new();
      for index in 0..=pending {
        let runs = Arc::new(AtomicUsize::new(0));
        let observed = Arc::clone(&runs);
        let task = Arc::new(FnSchedulerTask::run_on_close(move || {
          observed.fetch_add(1, Ordering::SeqCst);
        }));
        let handle = scheduler.schedule_once(delay, task, Arc::clone(&executor)).unwrap();
        if index == 0 {
          assert!(handle.cancel());
        }
        counters.push(runs);
      }
      assert!(counters.iter().all(|runs| runs.load(Ordering::SeqCst) == 0));

      system.terminate_and_run();

      assert_eq!(counters[0].load(Ordering::SeqCst), 0);
      for runs in &counters[1..] {
        assert_eq!(runs.load(Ordering::SeqCst), 1);
      }
      let extra = Arc::new(FnSchedulerTask::new(|| {}));
      assert!(matches!(scheduler.schedule_once(delay, extra, executor), Err(ScheduleError::SchedulerShutDown(_))));
    }
  }
}

#[test]
fn close_runs_only_task_run_on_close_and_rejects_new_tasks() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  assert_eq!(drain_until_sleep(&scheduler), step);

  let normal_ran = Arc::new(AtomicUsize::new(0));
  let on_close_wheel_ran = Arc::new(AtomicUsize::new(0));
  let on_close_queue_ran = Arc::new(AtomicUsize::new(0));
  let on_close_cancelled_ran = Arc::new(AtomicUsize::new(0));

  // Scheduled and moved into wheel.
  let _ = scheduler
    .schedule_once(
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::new({
        let c = Arc::clone(&normal_ran);
        move || {
          c.fetch_add(1, Ordering::SeqCst);
        }
      })),
      Arc::clone(&executor),
    )
    .expect("normal in wheel");

  let _ = scheduler
    .schedule_once(
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::run_on_close({
        let c = Arc::clone(&on_close_wheel_ran);
        move || {
          c.fetch_add(1, Ordering::SeqCst);
        }
      })),
      Arc::clone(&executor),
    )
    .expect("run_on_close in wheel");

  let cancelled_on_close = scheduler
    .schedule_once(
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::run_on_close({
        let c = Arc::clone(&on_close_cancelled_ran);
        move || {
          c.fetch_add(1, Ordering::SeqCst);
        }
      })),
      Arc::clone(&executor),
    )
    .expect("cancelled run_on_close");

  // Move above tasks into the wheel.
  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert!(cancelled_on_close.cancel());

  // Leave this run_on_close task in the pending queue.
  let _ = scheduler
    .schedule_once(
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::run_on_close({
        let c = Arc::clone(&on_close_queue_ran);
        move || {
          c.fetch_add(1, Ordering::SeqCst);
        }
      })),
      Arc::clone(&executor),
    )
    .expect("run_on_close in queue");

  assert!(!scheduler.is_closed());
  assert_eq!(scheduler.close(), Ok(()));
  assert!(scheduler.is_closed());
  assert_eq!(scheduler.next_tick(), TickOutcome::Stopped);

  assert_eq!(normal_ran.load(Ordering::SeqCst), 0);
  assert_eq!(on_close_wheel_ran.load(Ordering::SeqCst), 1);
  assert_eq!(on_close_queue_ran.load(Ordering::SeqCst), 1);
  assert_eq!(on_close_cancelled_ran.load(Ordering::SeqCst), 0);

  // Calling close() again is idempotent.
  assert_eq!(scheduler.close(), Ok(()));
  assert_eq!(on_close_wheel_ran.load(Ordering::SeqCst), 1);
  assert_eq!(on_close_queue_ran.load(Ordering::SeqCst), 1);

  // New schedules after close are rejected with SchedulerShutDown.
  let noop = Arc::new(FnSchedulerTask::new(|| {}));
  assert!(matches!(
    scheduler.schedule_once(Duration::ZERO, Arc::clone(&noop) as _, Arc::clone(&executor)),
    Err(ScheduleError::SchedulerShutDown(_))
  ));
  assert!(matches!(
    scheduler.schedule_once(step, Arc::clone(&noop) as _, Arc::clone(&executor)),
    Err(ScheduleError::SchedulerShutDown(_))
  ));
  assert!(matches!(
    scheduler.schedule_with_fixed_delay(step, step, Arc::clone(&noop) as _, Arc::clone(&executor)),
    Err(ScheduleError::SchedulerShutDown(_))
  ));
  assert!(matches!(
    scheduler.schedule_at_fixed_rate(step, step, noop, executor),
    Err(ScheduleError::SchedulerShutDown(_))
  ));
}

#[test]
fn close_logs_a_failing_task_run_on_close_to_its_log_and_runs_the_next_close_task() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  scheduler.set_failure_catcher(Some(Arc::new(ScriptedFailureCatcher::fail_on(1))));
  let logged = Arc::new(Mutex::new(Vec::new()));
  let log_target = Arc::clone(&logged);
  scheduler.set_timer_task_log(Arc::new(move |event| {
    if let SchedulerLogEvent::TaskFailed { message, cause_type, .. } = event {
      log_target.lock().push((message.unwrap_or_default(), cause_type));
    }
  }));
  let executor = Arc::new(RecordingExecutor::new());
  let ran = Arc::new(AtomicUsize::new(0));
  for _ in 0..2 {
    let ran = Arc::clone(&ran);
    scheduler
      .schedule_once(
        Duration::from_millis(50),
        Arc::new(FnSchedulerTask::run_on_close(move || {
          ran.fetch_add(1, Ordering::SeqCst);
        })),
        Arc::clone(&executor) as Arc<dyn TaskExecutor>,
      )
      .expect("run_on_close");
  }

  assert_eq!(scheduler.close(), Ok(()));

  assert_eq!(ran.load(Ordering::SeqCst), 2);
  assert_eq!(*logged.lock(), alloc::vec![(String::from("boom"), "test::Boom")]);
  assert!(executor.failures().is_empty());
}

#[test]
fn validation_rejects_zero_period_and_excessive_delay() {
  let step = Duration::from_millis(20);
  let settings = SchedulerSettings::new(step);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(settings, clock);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  let noop = Arc::new(FnSchedulerTask::new(|| {}));

  assert!(matches!(
    scheduler.schedule_with_fixed_delay(step, Duration::ZERO, Arc::clone(&noop) as _, Arc::clone(&executor)),
    Err(ScheduleError::InvalidPeriod(_))
  ));
  assert!(matches!(
    scheduler.schedule_at_fixed_rate(step, Duration::ZERO, Arc::clone(&noop) as _, Arc::clone(&executor)),
    Err(ScheduleError::InvalidPeriod(_))
  ));

  let over_max = settings.max_delay() + Duration::from_nanos(1);
  let err =
    scheduler.schedule_once(over_max, Arc::clone(&noop) as _, Arc::clone(&executor)).err().expect("over_max must fail");
  assert_eq!(
    err,
    ScheduleError::DelayTooLong(String::from(
      "Task scheduled with [42949672] seconds delay, which is too far in future, maximum delay is [42949671] seconds"
    ))
  );

  assert!(matches!(
    scheduler.schedule_with_fixed_delay(step, over_max, Arc::clone(&noop) as _, Arc::clone(&executor)),
    Err(ScheduleError::DelayTooLong(_))
  ));
  assert!(matches!(
    scheduler.schedule_at_fixed_rate(step, over_max, noop, executor),
    Err(ScheduleError::DelayTooLong(_))
  ));
}

#[test]
fn repeating_tasks_abort_on_failure_catcher_error() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  scheduler.set_failure_catcher(Some(Arc::new(ScriptedFailureCatcher::fail_on(4))));
  let executor = Arc::new(RecordingExecutor::new());
  let executor_trait: Arc<dyn TaskExecutor> = Arc::clone(&executor) as _;

  assert_eq!(drain_until_sleep(&scheduler), step);

  let delay_runs = Arc::new(AtomicUsize::new(0));
  let _ = scheduler
    .schedule_with_fixed_delay(
      step,
      step,
      Arc::new(FnSchedulerTask::new({
        let c = Arc::clone(&delay_runs);
        move || {
          c.fetch_add(1, Ordering::SeqCst);
        }
      })),
      Arc::clone(&executor_trait),
    )
    .expect("schedule_with_fixed_delay");

  for _ in 0..8 {
    clock.advance(step);
    let _ = drain_until_sleep(&scheduler);
  }
  assert_eq!(delay_runs.load(Ordering::SeqCst), 2);
  assert_eq!(executor.failures(), alloc::vec![String::from("boom")]);

  // Also verify FixedRate aborts on FailureCatcher error.
  let clock2 = Arc::new(ManualClock::new(0));
  let scheduler2 =
    LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock2) as Arc<dyn Clock>);
  scheduler2.set_failure_catcher(Some(Arc::new(ScriptedFailureCatcher::fail_on(4))));
  let executor2 = Arc::new(RecordingExecutor::new());
  let executor2_trait: Arc<dyn TaskExecutor> = Arc::clone(&executor2) as _;

  assert_eq!(drain_until_sleep(&scheduler2), step);

  let rate_runs = Arc::new(AtomicUsize::new(0));
  let _ = scheduler2
    .schedule_at_fixed_rate(
      step,
      step,
      Arc::new(FnSchedulerTask::new({
        let c = Arc::clone(&rate_runs);
        move || {
          c.fetch_add(1, Ordering::SeqCst);
        }
      })),
      executor2_trait,
    )
    .expect("schedule_at_fixed_rate");

  for _ in 0..8 {
    clock2.advance(step);
    let _ = drain_until_sleep(&scheduler2);
  }
  assert_eq!(rate_runs.load(Ordering::SeqCst), 2);
  assert_eq!(executor2.failures(), alloc::vec![String::from("boom")]);
}

#[test]
fn repeating_message_stops_when_receiver_mailbox_is_closed() {
  let mut system = ActorSystem::new("LarsS3StopTest", Arc::new(ChannelBoundary::new()));
  let dead_letters = Arc::new(AtomicUsize::new(0));
  let probe = system.function_ref("dead-letter-probe", {
    let dead_letters = Arc::clone(&dead_letters);
    move |_: Option<&ActorRef>, message: Message| {
      if message.downcast_ref::<DeadLetter>().is_some() {
        dead_letters.fetch_add(1, Ordering::SeqCst);
      }
    }
  });
  assert!(system.event_stream().subscribe(Some(probe), EventClass::of::<DeadLetter>()));
  let received = Arc::new(AtomicUsize::new(0));
  let target = system.actor_of(Props::new({
    let r = Arc::clone(&received);
    move || SinkActor { received: Arc::clone(&r) }
  }));
  let sender = system.dead_letters();

  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  assert_eq!(drain_until_sleep(&scheduler), step);

  let _handle = scheduler
    .schedule_with_fixed_delay_message(step, step, target.clone(), Message::new("ping"), sender, executor)
    .expect("schedule_with_fixed_delay_message");

  for _ in 0..2 {
    clock.advance(step);
    let _ = drain_until_sleep(&scheduler);
  }
  system.run_until_idle();
  assert!(received.load(Ordering::SeqCst) > 0);

  system.stop(&target);
  system.run_until_idle();
  assert!(target.mailbox_is_closed());
  let before_stop_round = dead_letters.load(Ordering::SeqCst);

  // The first round after the stop delivers to dead letters and ends the repetition.
  for _ in 0..4 {
    clock.advance(step);
    let _ = drain_until_sleep(&scheduler);
  }
  system.run_until_idle();
  assert_eq!(dead_letters.load(Ordering::SeqCst), before_stop_round + 1);

  system.terminate();
}

struct StopOnRound {
  rounds: Arc<AtomicUsize>,
  stop_on: usize,
}

impl SchedulerTask for StopOnRound {
  fn run(&self) {
    self.rounds.fetch_add(1, Ordering::SeqCst);
  }

  fn run_repeating(&self) -> RepeatControl {
    if self.rounds.fetch_add(1, Ordering::SeqCst) + 1 == self.stop_on {
      RepeatControl::Stop
    } else {
      RepeatControl::Continue
    }
  }
}

#[test]
fn repeating_tasks_stop_after_the_round_that_returns_stop() {
  for fixed_rate in [false, true] {
    let step = Duration::from_millis(10);
    let clock = Arc::new(ManualClock::new(0));
    let scheduler =
      LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
    let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
    assert_eq!(drain_until_sleep(&scheduler), step);

    let rounds = Arc::new(AtomicUsize::new(0));
    let task: Arc<dyn SchedulerTask> = Arc::new(StopOnRound { rounds: Arc::clone(&rounds), stop_on: 2 });
    let _handle = if fixed_rate {
      scheduler.schedule_at_fixed_rate(step, step, task, executor)
    } else {
      scheduler.schedule_with_fixed_delay(step, step, task, executor)
    }
    .expect("schedule repeating task");

    for _ in 0..10 {
      clock.advance(step);
      let _ = drain_until_sleep(&scheduler);
    }
    assert_eq!(rounds.load(Ordering::SeqCst), 2, "fixed_rate={fixed_rate}");
  }
}

#[test]
fn max_frequency_and_tick_duration_reflect_settings() {
  let clock = Arc::new(ManualClock::new(0));
  let s10 = LightArrayRevolverScheduler::new(
    SchedulerSettings::new(Duration::from_millis(10)),
    Arc::clone(&clock) as Arc<dyn Clock>,
  );
  assert_eq!(s10.tick_duration(), Duration::from_millis(10));
  assert!((s10.max_frequency() - 100.0).abs() < 1e-9);

  let s20 = LightArrayRevolverScheduler::new(SchedulerSettings::new(Duration::from_millis(20)), clock);
  assert_eq!(s20.tick_duration(), Duration::from_millis(20));
  assert!((s20.max_frequency() - 50.0).abs() < 1e-9);
}

struct DeferredExecutor {
  queued: Mutex<VecDeque<Box<dyn FnOnce() + Send>>>,
}

impl DeferredExecutor {
  fn new() -> Self {
    Self { queued: Mutex::new(VecDeque::new()) }
  }

  fn pending_count(&self) -> usize {
    self.queued.lock().len()
  }

  fn run_next(&self) -> bool {
    let next = self.queued.lock().pop_front();
    if let Some(task) = next {
      task();
      true
    } else {
      false
    }
  }
}

impl TaskExecutor for DeferredExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.queued.lock().push_back(task);
    Ok(())
  }
}

#[test]
fn fixed_delay_dispatched_iteration_still_runs_after_scheduler_drop() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor = Arc::new(DeferredExecutor::new());
  let ran = Arc::new(AtomicUsize::new(0));

  assert_eq!(drain_until_sleep(&scheduler), step);

  let _handle = scheduler
    .schedule_with_fixed_delay(
      step,
      step,
      Arc::new(FnSchedulerTask::new({
        let r = Arc::clone(&ran);
        move || {
          r.fetch_add(1, Ordering::SeqCst);
        }
      })),
      Arc::clone(&executor) as Arc<dyn TaskExecutor>,
    )
    .expect("schedule_with_fixed_delay");

  // Ingest at t=10ms, then dispatch first iteration at t=20ms into DeferredExecutor.
  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert_eq!(executor.pending_count(), 0);

  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert_eq!(executor.pending_count(), 1);
  assert_eq!(ran.load(Ordering::SeqCst), 0);

  // Drop the scheduler before the executor runs the dispatched closure.
  drop(scheduler);

  assert!(executor.run_next());
  assert_eq!(ran.load(Ordering::SeqCst), 1);
  assert_eq!(executor.pending_count(), 0);
}

#[test]
fn fixed_rate_dispatched_iteration_still_runs_after_scheduler_drop() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor = Arc::new(DeferredExecutor::new());
  let ran = Arc::new(AtomicUsize::new(0));

  assert_eq!(drain_until_sleep(&scheduler), step);

  let _handle = scheduler
    .schedule_at_fixed_rate(
      step,
      step,
      Arc::new(FnSchedulerTask::new({
        let r = Arc::clone(&ran);
        move || {
          r.fetch_add(1, Ordering::SeqCst);
        }
      })),
      Arc::clone(&executor) as Arc<dyn TaskExecutor>,
    )
    .expect("schedule_at_fixed_rate");

  // Ingest at t=10ms, then dispatch first iteration at t=20ms into DeferredExecutor.
  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert_eq!(executor.pending_count(), 0);

  clock.advance(step);
  assert_eq!(drain_until_sleep(&scheduler), step);
  assert_eq!(executor.pending_count(), 1);
  assert_eq!(ran.load(Ordering::SeqCst), 0);

  // Drop the scheduler before the executor runs the dispatched closure.
  drop(scheduler);

  assert!(executor.run_next());
  assert_eq!(ran.load(Ordering::SeqCst), 1);
  assert_eq!(executor.pending_count(), 0);
}

/// A hand-moved clock that counts how often it is read.
struct CountingClock {
  inner: ManualClock,
  reads: AtomicUsize,
}

impl Clock for CountingClock {
  fn monotonic(&self) -> Duration {
    self.reads.fetch_add(1, Ordering::SeqCst);
    self.inner.monotonic()
  }
}

/// The wheel does not move while nothing is scheduled. After a quiet hour,
/// the first `fire_due_tasks` moves it up to the clock in one step instead of
/// replaying 360 000 empty ticks, each of which reads the clock, and the task
/// scheduled then still fires at its own deadline.
#[test]
fn fire_due_tasks_skips_an_idle_gap_without_replaying_each_tick() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(CountingClock { inner: ManualClock::new(0), reads: AtomicUsize::new(0) });
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
  assert_eq!(drain_until_sleep(&scheduler), step);

  clock.inner.advance(Duration::from_secs(3_600));
  let ran = Arc::new(AtomicUsize::new(0));
  let ran_clone = Arc::clone(&ran);
  scheduler
    .schedule_once(
      step * 3,
      Arc::new(FnSchedulerTask::new(move || {
        ran_clone.fetch_add(1, Ordering::SeqCst);
      })),
      executor,
    )
    .expect("schedule after the gap");

  let before = clock.reads.load(Ordering::SeqCst);
  scheduler.fire_due_tasks(&|| {});
  let reads = clock.reads.load(Ordering::SeqCst) - before;
  assert!(reads < 10, "the first drive after the gap read the clock {reads} times");
  assert_eq!(ran.load(Ordering::SeqCst), 0, "the task does not fire before its deadline");

  clock.inner.advance(step * 2);
  scheduler.fire_due_tasks(&|| {});
  assert_eq!(ran.load(Ordering::SeqCst), 0, "the task does not fire after 2 of its 3 ticks");

  clock.inner.advance(step * 2);
  scheduler.fire_due_tasks(&|| {});
  assert_eq!(ran.load(Ordering::SeqCst), 1, "the task fires once its 3 ticks have passed");
}

/// A task an hour away keeps the wheel from being empty. The drive after the
/// hour still passes over the turns in which no task is due in one step, and
/// goes tick by tick only through the turn of the task.
#[test]
fn fire_due_tasks_passes_over_the_turns_in_which_no_task_is_due() {
  let step = Duration::from_millis(10);
  let turn = 32;
  let clock = Arc::new(CountingClock { inner: ManualClock::new(0), reads: AtomicUsize::new(0) });
  let settings = SchedulerSettings::new(step).with_ticks_per_wheel(turn);
  let scheduler = LightArrayRevolverScheduler::new(settings, Arc::clone(&clock) as Arc<dyn Clock>);
  let fired_at = Arc::new(Mutex::new(Vec::new()));
  let hour = Duration::from_secs(3_600);
  for delay in [hour, hour * 2] {
    let (clock, fired_at) = (Arc::clone(&clock), Arc::clone(&fired_at));
    let task = FnSchedulerTask::new(move || fired_at.lock().push(clock.inner.monotonic()));
    scheduler.schedule_once(delay, Arc::new(task), Arc::new(InlineTaskExecutor::new())).expect("schedule a task");
  }
  assert_eq!(drain_until_sleep(&scheduler), step);

  clock.inner.advance(hour - step);
  scheduler.fire_due_tasks(&|| {});
  assert!(fired_at.lock().is_empty(), "no task fires before its deadline");
  clock.inner.advance(step);
  scheduler.fire_due_tasks(&|| {});
  assert_eq!(fired_at.lock().as_slice(), &[hour]);

  let before = clock.reads.load(Ordering::SeqCst);
  clock.inner.advance(hour * 24);
  scheduler.fire_due_tasks(&|| {});
  let reads = clock.reads.load(Ordering::SeqCst) - before;
  assert_eq!(fired_at.lock().as_slice(), &[hour, hour * 25]);
  // One turn up to the task, and each step reads the clock at most twice.
  assert!(reads < 4 * turn as usize, "a drive over a day read the clock {reads} times");
}

/// An executor whose drop asks the scheduler back, as an executor that holds a
/// handle to its system may.
struct ExecutorReadingSchedulerOnDrop {
  scheduler: Weak<super::SchedulerInner>,
  released: Arc<AtomicUsize>,
}

impl TaskExecutor for ExecutorReadingSchedulerOnDrop {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }
}

impl Drop for ExecutorReadingSchedulerOnDrop {
  fn drop(&mut self) {
    if let Some(inner) = self.scheduler.upgrade() {
      inner.has_scheduled();
    }
    self.released.fetch_add(1, Ordering::SeqCst);
  }
}

/// A cancelled task leaves the wheel when the wheel next comes to its bucket
/// (`LightArrayRevolverScheduler.scala:38-42`), and its executor goes with it.
/// A drive that passes over a whole turn in one step comes to every bucket.
#[test]
fn passing_over_a_turn_lets_go_of_the_executors_of_cancelled_tasks() {
  let (step, turn) = (Duration::from_millis(10), 32);
  for another_waits in [false, true] {
    let clock = Arc::new(ManualClock::new(0));
    let settings = SchedulerSettings::new(step).with_ticks_per_wheel(turn);
    let scheduler = Arc::new(LightArrayRevolverScheduler::new(settings, Arc::clone(&clock) as Arc<dyn Clock>));
    if another_waits {
      let far = Arc::new(FnSchedulerTask::new(|| panic!("due in five turns")));
      scheduler.schedule_once(step * turn * 5, far, Arc::new(InlineTaskExecutor::new())).expect("schedule a task");
    }
    let released = Arc::new(AtomicUsize::new(0));
    let executor =
      ExecutorReadingSchedulerOnDrop { scheduler: Arc::downgrade(&scheduler.inner), released: Arc::clone(&released) };
    let task = Arc::new(FnSchedulerTask::new(|| panic!("cancelled")));
    let reservation = scheduler.schedule_once(step * 3, task, Arc::new(executor)).expect("schedule a task");
    drain_until_sleep(&scheduler);
    assert!(reservation.cancel());
    drop(reservation);

    clock.advance(step * turn);
    let (done_tx, done_rx) = mpsc::channel();
    let driven = Arc::clone(&scheduler);
    thread::spawn(move || {
      driven.fire_due_tasks(&|| {});
      match done_tx.send(()) {
        | Ok(()) | Err(_) => {},
      }
    });
    assert!(
      done_rx.recv_timeout(dilated(Duration::from_secs(5))).is_ok(),
      "the drive dropped an executor under the lock of the wheel, and the drop spun on that lock"
    );
    assert_eq!(released.load(Ordering::SeqCst), 1, "another task waits: {another_waits}");
    assert_eq!(scheduler.inner.has_scheduled(), another_waits);
  }
}

/// A repeat with less than a tick to wait has no tick left. It waits in the
/// queue, not in the wheel, so a drive that passes over idle turns must still
/// look there, and so must one for which the clock has not moved.
#[test]
fn a_task_with_no_tick_left_runs_in_every_drive() {
  let step = Duration::from_millis(10);
  let settings = SchedulerSettings::new(step).with_ticks_per_wheel(8);
  let budget = CatchUpTickBudget::new(100).expect("a positive budget");
  for settings in [settings, settings.with_catch_up_tick_budget(budget)] {
    let clock = Arc::new(ManualClock::new(0));
    let scheduler = LightArrayRevolverScheduler::new(settings, Arc::clone(&clock) as Arc<dyn Clock>);
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&runs);
    let repeat = FnSchedulerTask::new(move || {
      counted.fetch_add(1, Ordering::SeqCst);
    });
    let inline = Arc::new(InlineTaskExecutor::new());
    scheduler.schedule_at_fixed_rate(step, step / 10, Arc::new(repeat), inline.clone()).expect("schedule a repeat");
    let far = Arc::new(FnSchedulerTask::new(|| panic!("due in an hour")));
    scheduler.schedule_once(Duration::from_secs(3_600), far, inline).expect("keep a task in the wheel");
    scheduler.fire_due_tasks_in_turn(&|| {});
    clock.advance(step);
    scheduler.fire_due_tasks_in_turn(&|| {});

    for passed in [0, 1, 1_003] {
      let before = runs.load(Ordering::SeqCst);
      clock.advance(step * passed);
      scheduler.fire_due_tasks_in_turn(&|| {});
      assert_eq!(runs.load(Ordering::SeqCst), before + 1, "after {passed} ticks, {settings:?}");
    }
  }
}

/// A catcher whose drop reads the scheduler's catcher back, as a catcher that
/// holds a handle to its system would.
struct CatcherReadingSchedulerOnDrop {
  scheduler: Mutex<Option<Arc<super::SchedulerInner>>>,
}

impl FailureCatcher for CatcherReadingSchedulerOnDrop {
  fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
    body();
    RunOutcome::Completed
  }
}

impl Drop for CatcherReadingSchedulerOnDrop {
  fn drop(&mut self) {
    if let Some(inner) = self.scheduler.lock().take() {
      drop(inner.failure_catcher());
    }
  }
}

#[test]
fn replacing_the_failure_catcher_drops_the_old_one_outside_the_lock() {
  let clock = Arc::new(ManualClock::new(0));
  let scheduler =
    LightArrayRevolverScheduler::new(SchedulerSettings::new(Duration::from_millis(10)), clock as Arc<dyn Clock>);
  let catcher = CatcherReadingSchedulerOnDrop { scheduler: Mutex::new(Some(Arc::clone(&scheduler.inner))) };
  scheduler.set_failure_catcher(Some(Arc::new(catcher)));
  let (done_tx, done_rx) = mpsc::channel();
  let inner = Arc::clone(&scheduler.inner);
  thread::spawn(move || {
    inner.set_failure_catcher(None);
    match done_tx.send(()) {
      | Ok(()) | Err(_) => {},
    }
  });
  assert!(
    done_rx.recv_timeout(dilated(Duration::from_secs(5))).is_ok(),
    "set_failure_catcher dropped the replaced catcher under its lock, and the catcher's drop spun on that lock"
  );
}

/// A clock that runs in real time.
struct RealClock {
  origin: Instant,
}

impl Clock for RealClock {
  fn monotonic(&self) -> Duration {
    self.origin.elapsed()
  }
}

struct StdThreads;

impl ThreadSpawner for StdThreads {
  fn spawn(&self, _name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    thread::spawn(task);
    Ok(())
  }
}

fn std_threads() -> MonitorableThreadFactory {
  MonitorableThreadFactory::new("wheel", Some(Arc::new(StdThreads)))
}

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

/// What the scheduler logged, by kind.
fn kind(event: &SchedulerLogEvent) -> String {
  match event {
    | SchedulerLogEvent::TaskFailed { message, .. } => format!("task failed: {}", message.as_deref().unwrap_or("")),
    | SchedulerLogEvent::DriverFailed { message, .. } => {
      format!("driver failed: {}", message.as_deref().unwrap_or(""))
    },
    | SchedulerLogEvent::DriverGoesOn => String::from("driver goes on"),
    | SchedulerLogEvent::DriverRestartFailed { message, .. } => {
      format!("driver restart failed: {}", message.as_deref().unwrap_or(""))
    },
  }
}

/// Pekko's timer thread logs a failure of its own once, goes on, and logs
/// that it does (`LightArrayRevolverScheduler.scala:315-336`): an executor
/// whose `report_failure_with_cause` panics does not stop the driver (#2539).
#[test]
fn the_background_driver_outlives_a_log_that_panics_and_reports_it_once() {
  struct PanickingReportExecutor {
    logged: Arc<Mutex<Vec<String>>>,
  }
  impl TaskExecutor for PanickingReportExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
      task();
      Ok(())
    }

    fn report_failure_with_cause(
      &self,
      message: Option<&str>,
      _cause_type: &'static str,
      _cause: Option<Box<dyn Any + Send>>,
    ) {
      self.logged.lock().push(format!("task failed: {}", message.unwrap_or("")));
      panic!("the log failed");
    }
  }

  let clock = Arc::new(RealClock { origin: Instant::now() });
  let scheduler = Arc::new(LightArrayRevolverScheduler::new(
    SchedulerSettings::new(Duration::from_millis(10)),
    clock as Arc<dyn Clock>,
  ));
  scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));
  let logged = Arc::new(Mutex::new(Vec::new()));
  let log_target = Arc::clone(&logged);
  scheduler.set_timer_task_log(Arc::new(move |event| {
    log_target.lock().push(kind(&event));
  }));
  let executor: Arc<dyn TaskExecutor> = Arc::new(PanickingReportExecutor { logged: Arc::clone(&logged) });
  scheduler
    .schedule_once(
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(|| panic!("the task failed"))),
      Arc::clone(&executor),
    )
    .expect("the failing task is scheduled");
  let (ran, later) = mpsc::channel();
  let ran = StdMutex::new(ran);
  scheduler
    .schedule_once(
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::new(move || ran.lock().unwrap().send(()).unwrap())),
      executor,
    )
    .expect("the next task is scheduled");

  LightArrayRevolverScheduler::start_background(&scheduler, Arc::new(std_threads()), Some(&CondvarSignals))
    .expect("the thread starts");

  later.recv_timeout(dilated(Duration::from_secs(5))).expect("the driver runs the next task after the log failed");
  assert_eq!(scheduler.close(), Ok(()));
  assert_eq!(
    *logged.lock(),
    [
      String::from("task failed: the task failed"),
      String::from("driver failed: the log failed"),
      String::from("driver goes on"),
    ]
  );
}

/// Regression tests for #2539 (`LightArrayRevolverScheduler.scala:403-432`):
/// 1. Background execute failure reports to the task's executor, not TaskFailed log.
/// 2. Manual tick execute failure reports to the executor and still runs remaining tasks.
/// 3. Cancel execute failure reports to the executor and returns `true`.
#[test]
fn failed_execute_on_background_thread_reports_to_executor() {
  type ReportedFailures = Arc<Mutex<Vec<(Option<String>, &'static str)>>>;
  struct PanickingExecuteExecutor {
    reported: ReportedFailures,
  }
  impl TaskExecutor for PanickingExecuteExecutor {
    fn execute(&self, _task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
      panic!("executor refused");
    }

    fn report_failure_with_cause(
      &self,
      message: Option<&str>,
      cause_type: &'static str,
      _cause: Option<Box<dyn Any + Send>>,
    ) {
      self.reported.lock().push((message.map(String::from), cause_type));
    }
  }

  let clock = Arc::new(RealClock { origin: Instant::now() });
  let scheduler = Arc::new(LightArrayRevolverScheduler::new(
    SchedulerSettings::new(Duration::from_millis(10)),
    clock as Arc<dyn Clock>,
  ));
  scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));
  let logged = Arc::new(Mutex::new(Vec::new()));
  let log_target = Arc::clone(&logged);
  scheduler.set_timer_task_log(Arc::new(move |event| log_target.lock().push(kind(&event))));

  let reported = Arc::new(Mutex::new(Vec::new()));
  let failing_exec: Arc<dyn TaskExecutor> = Arc::new(PanickingExecuteExecutor { reported: Arc::clone(&reported) });
  scheduler
    .schedule_once(Duration::from_millis(10), Arc::new(FnSchedulerTask::new(|| {})), failing_exec)
    .expect("schedule failing task");

  let (done_tx, done_rx) = mpsc::channel();
  let done_tx = StdMutex::new(done_tx);
  scheduler
    .schedule_once(
      Duration::from_millis(40),
      Arc::new(FnSchedulerTask::new(move || done_tx.lock().unwrap().send(()).unwrap())),
      Arc::new(InlineTaskExecutor::new()),
    )
    .expect("schedule follow-up task");

  LightArrayRevolverScheduler::start_background(&scheduler, Arc::new(std_threads()), Some(&CondvarSignals))
    .expect("start background");
  done_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("follow-up task ran");
  assert_eq!(scheduler.close(), Ok(()));

  assert_eq!(reported.lock().len(), 1, "executor must receive report_failure_with_cause");
  assert_eq!(reported.lock()[0].0.as_deref(), Some("executor refused"));
  assert!(logged.lock().is_empty(), "scheduler log must not record TaskFailed for normal execute failure");
}

#[test]
fn failed_execute_on_manual_tick_reports_to_executor_and_runs_remaining_tasks() {
  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), Arc::clone(&clock) as Arc<dyn Clock>);
  scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));

  let reported = Arc::new(Mutex::new(Vec::new()));
  struct RecordingInline {
    reported: Arc<Mutex<Vec<Option<String>>>>,
  }
  impl TaskExecutor for RecordingInline {
    fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
      task();
      Ok(())
    }

    fn report_failure_with_cause(
      &self,
      message: Option<&str>,
      _cause_type: &'static str,
      _cause: Option<Box<dyn Any + Send>>,
    ) {
      self.reported.lock().push(message.map(String::from));
    }
  }
  let exec: Arc<dyn TaskExecutor> = Arc::new(RecordingInline { reported: Arc::clone(&reported) });
  assert_eq!(drain_until_sleep(&scheduler), step);
  scheduler
    .schedule_once(step, Arc::new(FnSchedulerTask::new(|| panic!("first task exploded"))), Arc::clone(&exec))
    .expect("schedule first");
  let second_ran = Arc::new(AtomicBool::new(false));
  let second_flag = Arc::clone(&second_ran);
  scheduler
    .schedule_once(
      step,
      Arc::new(FnSchedulerTask::new(move || second_flag.store(true, Ordering::SeqCst))),
      Arc::clone(&exec),
    )
    .expect("schedule second");

  for _ in 0..3 {
    clock.advance(step);
    let _ = drain_until_sleep(&scheduler);
  }

  assert_eq!(*reported.lock(), vec![Some(String::from("first task exploded"))]);
  assert!(second_ran.load(Ordering::SeqCst), "remaining tasks in the same manual tick must still run");
}

#[test]
fn failed_execute_on_cancel_reports_to_executor_and_returns_true() {
  struct PanickingCancelExecutor {
    reported: Arc<Mutex<Vec<Option<String>>>>,
  }
  impl TaskExecutor for PanickingCancelExecutor {
    fn execute(&self, _task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
      panic!("cancel execute failed");
    }

    fn report_failure_with_cause(
      &self,
      message: Option<&str>,
      _cause_type: &'static str,
      _cause: Option<Box<dyn Any + Send>>,
    ) {
      self.reported.lock().push(message.map(String::from));
    }
  }

  let step = Duration::from_millis(10);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(SchedulerSettings::new(step), clock);
  scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));
  let reported = Arc::new(Mutex::new(Vec::new()));
  let exec: Arc<dyn TaskExecutor> = Arc::new(PanickingCancelExecutor { reported: Arc::clone(&reported) });
  let cancellable = scheduler
    .schedule_once(Duration::from_secs(10), Arc::new(FnSchedulerTask::new(|| {})), exec)
    .expect("schedule task");

  assert!(cancellable.cancel(), "cancel must return true even when execute panics");
  assert_eq!(*reported.lock(), vec![Some(String::from("cancel execute failed"))]);
}

/// Runs a task inline, and panics when it is dropped.
struct PanicsOnDrop;

impl TaskExecutor for PanicsOnDrop {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }
}

impl Drop for PanicsOnDrop {
  fn drop(&mut self) {
    panic!("the executor's drop failed");
  }
}

/// The driver releases a task it ran under its catcher: an executor whose
/// drop panics, released with the task's last reference, does not stop the
/// driver.
#[test]
fn the_background_driver_outlives_a_task_executor_whose_drop_panics() {
  let clock = Arc::new(RealClock { origin: Instant::now() });
  let scheduler = Arc::new(LightArrayRevolverScheduler::new(
    SchedulerSettings::new(Duration::from_millis(10)),
    clock as Arc<dyn Clock>,
  ));
  scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));
  let logged = Arc::new(Mutex::new(Vec::new()));
  let log_target = Arc::clone(&logged);
  scheduler.set_timer_task_log(Arc::new(move |event| log_target.lock().push(kind(&event))));
  let handle = scheduler
    .schedule_once(Duration::from_millis(10), Arc::new(FnSchedulerTask::new(|| {})), Arc::new(PanicsOnDrop))
    .expect("the task on the failing executor is scheduled");
  drop(handle);
  let (ran, later) = mpsc::channel();
  let ran = StdMutex::new(ran);
  scheduler
    .schedule_once(
      Duration::from_millis(50),
      Arc::new(FnSchedulerTask::new(move || ran.lock().unwrap().send(()).unwrap())),
      Arc::new(InlineTaskExecutor::new()),
    )
    .expect("the next task is scheduled");

  LightArrayRevolverScheduler::start_background(&scheduler, Arc::new(std_threads()), Some(&CondvarSignals))
    .expect("the thread starts");

  later.recv_timeout(dilated(Duration::from_secs(5))).expect("the driver runs the next task after the drop failed");
  assert_eq!(scheduler.close(), Ok(()));
  assert_eq!(
    *logged.lock(),
    [String::from("driver failed: the executor's drop failed"), String::from("driver goes on")]
  );
}

/// A scheduler on a real clock with its background driver, whose first task
/// blocks the driver's tick until the test releases it.
struct BlockedTick {
  scheduler: Arc<LightArrayRevolverScheduler>,
  order: Arc<Mutex<Vec<&'static str>>>,
  logged: Arc<Mutex<Vec<String>>>,
  release: mpsc::Sender<()>,
}

impl BlockedTick {
  fn new(shutdown_timeout: Duration) -> Self {
    let clock = Arc::new(RealClock { origin: Instant::now() });
    let settings = SchedulerSettings::new(Duration::from_millis(10)).with_shutdown_timeout(shutdown_timeout);
    let scheduler = Arc::new(LightArrayRevolverScheduler::new(settings, clock as Arc<dyn Clock>));
    let logged = Arc::new(Mutex::new(Vec::new()));
    let log_target = Arc::clone(&logged);
    scheduler.set_timer_task_log(Arc::new(move |event| log_target.lock().push(kind(&event))));
    let order = Arc::new(Mutex::new(Vec::new()));
    let executor: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());
    let (started, in_tick) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let started = StdMutex::new(started);
    let released = StdMutex::new(released);
    let tick_order = Arc::clone(&order);
    scheduler
      .schedule_once(
        Duration::from_millis(10),
        Arc::new(FnSchedulerTask::new(move || {
          started.lock().unwrap().send(()).unwrap();
          released.lock().unwrap().recv_timeout(dilated(Duration::from_secs(10))).unwrap_or_default();
          tick_order.lock().push("tick task");
        })),
        Arc::clone(&executor),
      )
      .expect("the blocking task is scheduled");
    let close_order = Arc::clone(&order);
    scheduler
      .schedule_once(
        Duration::from_secs(60),
        Arc::new(FnSchedulerTask::run_on_close(move || close_order.lock().push("run on close"))),
        executor,
      )
      .expect("the task run on close is scheduled");
    LightArrayRevolverScheduler::start_background(&scheduler, Arc::new(std_threads()), Some(&CondvarSignals))
      .expect("the thread starts");
    in_tick.recv_timeout(dilated(Duration::from_secs(5))).expect("the driver runs the blocking task");
    Self { scheduler, order, logged, release }
  }

  /// Closes the scheduler on a thread of its own once it stops, and sends what `close` returned.
  fn close_aside(&self) -> mpsc::Receiver<Result<(), SchedulerCloseError>> {
    let scheduler = Arc::clone(&self.scheduler);
    let (closed, returned) = mpsc::channel();
    thread::spawn(move || {
      closed.send(scheduler.close()).unwrap();
    });
    returned
  }
}

/// Pekko's `close` waits for the timer thread's tick in progress
/// (`LightArrayRevolverScheduler.scala:188-206`): the task the tick runs
/// ends before the tasks that run on close.
#[test]
fn close_waits_for_the_background_driver_tick_in_progress() {
  let blocked = BlockedTick::new(dilated(Duration::from_secs(10)));
  let returned = blocked.close_aside();
  let deadline = Instant::now() + dilated(Duration::from_secs(5));
  while !blocked.scheduler.is_closed() && Instant::now() < deadline {
    thread::yield_now();
  }
  assert!(blocked.scheduler.is_closed(), "close stops the scheduler first");
  assert!(blocked.order.lock().is_empty(), "nothing runs on close while the tick is in progress");
  blocked.release.send(()).unwrap();
  let closed = returned.recv_timeout(dilated(Duration::from_secs(5))).expect("close returns once the tick ends");
  assert_eq!(closed, Ok(()));
  assert_eq!(*blocked.order.lock(), ["tick task", "run on close"]);
  assert!(blocked.logged.lock().is_empty());
}

/// When the tick does not end within `shutdown-timeout`, Pekko's `close`
/// throws a `TimeoutException` and runs no task left
/// (`LightArrayRevolverScheduler.scala:199`, `reference.conf:971-975`).
#[test]
fn close_gives_up_after_the_shutdown_timeout_and_runs_nothing_on_close() {
  let timeout = dilated(Duration::from_millis(50));
  let blocked = BlockedTick::new(timeout);
  let bus = Arc::new(());
  let held = Arc::downgrade(&bus);
  blocked.scheduler.set_driver_log_release(Box::new(move || drop(bus)));
  let returned = blocked.close_aside();
  let closed = returned.recv_timeout(dilated(Duration::from_secs(5))).expect("close gives up after the timeout");
  assert_eq!(closed, Err(SchedulerCloseError::TimedOut { timeout }));
  assert_eq!(blocked.scheduler.close(), Ok(()), "only the call that waited times out");
  assert!(held.upgrade().is_none(), "close that gave up keeps the log handle of the thread (#2829)");
  blocked.release.send(()).unwrap();
  assert!(blocked.logged.lock().is_empty(), "the caller learns of the timeout, not the log");
  assert!(blocked.order.lock().iter().all(|entry| *entry != "run on close"), "{:?}", blocked.order.lock());
}

/// Pekko's timer thread logs a failure that leaves a tick, starts a new thread
/// from the thread factory, and rethrows so the uncaught handler logs it with
/// the old thread's name (`LightArrayRevolverScheduler.scala:307-329`, #2723).
#[test]
fn driver_failure_starts_new_thread_and_rethrows_on_old_thread() {
  use core::sync::atomic::AtomicUsize;
  use fraktor_actor_port::thread::{NewThread, NoThread, ThreadFactory};

  struct NumberedFactory {
    next: Arc<AtomicUsize>,
    uncaught: Arc<Mutex<Vec<(String, String)>>>,
    max_threads: Option<usize>,
  }

  impl ThreadFactory for NumberedFactory {
    fn new_thread(&self, task: Box<dyn FnOnce() + Send>) -> NewThread {
      let n = self.next.fetch_add(1, Ordering::SeqCst) + 1;
      let refuse = self.max_threads.is_some_and(|limit| n > limit);
      let uncaught = Arc::clone(&self.uncaught);
      NewThread::new(format!("lars-scheduler-{n}"), move |name| {
        if refuse {
          return Err(NoThread::new("refused replacement thread".into()));
        }
        let thread_name = String::from(name);
        thread::Builder::new()
          .name(thread_name.clone())
          .spawn(move || {
            if let Err(payload) = catch_unwind(AssertUnwindSafe(task)) {
              let msg = payload
                .downcast_ref::<&str>()
                .map(|s| String::from(*s))
                .or_else(|| payload.downcast_ref::<String>().cloned())
                .unwrap_or_else(|| String::from("panic"));
              uncaught.lock().push((thread_name, msg));
            }
          })
          .map(|_| ())
          .map_err(|_| NoThread::new("os refused".into()))
      })
    }
  }

  struct PanickingReportExecutor;
  impl TaskExecutor for PanickingReportExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
      task();
      Ok(())
    }
    fn report_failure_with_cause(
      &self,
      _message: Option<&str>,
      _cause_type: &'static str,
      _cause: Option<Box<dyn Any + Send>>,
    ) {
      panic!("report failure exploded");
    }
  }

  let clock = Arc::new(RealClock { origin: Instant::now() });
  let scheduler = Arc::new(LightArrayRevolverScheduler::new(
    SchedulerSettings::new(Duration::from_millis(10)),
    clock as Arc<dyn Clock>,
  ));
  scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));
  let logged = Arc::new(Mutex::new(Vec::new()));
  let log_target = Arc::clone(&logged);
  scheduler.set_timer_task_log(Arc::new(move |event| log_target.lock().push(kind(&event))));

  let seen_threads = Arc::new(Mutex::new(Vec::new()));
  let t1 = Arc::clone(&seen_threads);
  let executor: Arc<dyn TaskExecutor> = Arc::new(PanickingReportExecutor);
  scheduler
    .schedule_once(
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(move || {
        t1.lock().push(String::from(thread::current().name().unwrap_or("")));
        panic!("boom");
      })),
      executor,
    )
    .expect("schedule first");

  let (done_tx, done_rx) = mpsc::channel();
  let done_tx = StdMutex::new(done_tx);
  let t2 = Arc::clone(&seen_threads);
  scheduler
    .schedule_once(
      Duration::from_millis(60),
      Arc::new(FnSchedulerTask::new(move || {
        t2.lock().push(String::from(thread::current().name().unwrap_or("")));
        done_tx.lock().unwrap().send(()).unwrap();
      })),
      Arc::new(InlineTaskExecutor::new()),
    )
    .expect("schedule second");

  let uncaught = Arc::new(Mutex::new(Vec::new()));
  let factory = Arc::new(NumberedFactory {
    next: Arc::new(AtomicUsize::new(0)),
    uncaught: Arc::clone(&uncaught),
    max_threads: None,
  });
  LightArrayRevolverScheduler::start_background(&scheduler, factory, Some(&CondvarSignals)).expect("start");

  done_rx.recv_timeout(dilated(Duration::from_secs(5))).expect("second task ran on replacement thread");
  assert_eq!(scheduler.close(), Ok(()));

  let deadline = Instant::now() + dilated(Duration::from_secs(2));
  while uncaught.lock().is_empty() && Instant::now() < deadline {
    thread::sleep(dilated(Duration::from_millis(5)));
  }

  assert_eq!(*seen_threads.lock(), [String::from("lars-scheduler-1"), String::from("lars-scheduler-2")]);
  assert_eq!(*uncaught.lock(), [(String::from("lars-scheduler-1"), String::from("report failure exploded"))]);
  assert_eq!(*logged.lock(), [String::from("driver failed: report failure exploded"), String::from("driver goes on")]);
}

/// When the replacement LARS thread cannot start, Pekko logs
/// `"LARS cannot start new thread, ship’s going down!"`, drops remaining tasks,
/// and refuses later schedules (`LightArrayRevolverScheduler.scala:322-327`, #2723).
#[test]
fn driver_failure_when_new_thread_cannot_start_logs_clears_and_closes() {
  use core::sync::atomic::AtomicUsize;
  use fraktor_actor_port::thread::{NewThread, NoThread, ThreadFactory};

  struct OneShotFactory {
    next: Arc<AtomicUsize>,
    uncaught: Arc<Mutex<Vec<String>>>,
  }

  impl ThreadFactory for OneShotFactory {
    fn new_thread(&self, task: Box<dyn FnOnce() + Send>) -> NewThread {
      let n = self.next.fetch_add(1, Ordering::SeqCst) + 1;
      let allow = n == 1;
      let uncaught = Arc::clone(&self.uncaught);
      NewThread::new(format!("lars-oneshot-{n}"), move |name| {
        if !allow {
          return Err(NoThread::new("no more threads".into()));
        }
        let thread_name = String::from(name);
        thread::Builder::new()
          .name(thread_name.clone())
          .spawn(move || {
            if catch_unwind(AssertUnwindSafe(task)).is_err() {
              uncaught.lock().push(thread_name);
            }
          })
          .map(|_| ())
          .map_err(|_| NoThread::new("os refused".into()))
      })
    }
  }

  struct PanickingReportExecutor;
  impl TaskExecutor for PanickingReportExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
      task();
      Ok(())
    }
    fn report_failure_with_cause(
      &self,
      _message: Option<&str>,
      _cause_type: &'static str,
      _cause: Option<Box<dyn Any + Send>>,
    ) {
      panic!("report exploded");
    }
  }

  let clock = Arc::new(RealClock { origin: Instant::now() });
  let scheduler = Arc::new(LightArrayRevolverScheduler::new(
    SchedulerSettings::new(Duration::from_millis(10)),
    clock as Arc<dyn Clock>,
  ));
  scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));
  let logged = Arc::new(Mutex::new(Vec::new()));
  let log_target = Arc::clone(&logged);
  scheduler.set_timer_task_log(Arc::new(move |event| log_target.lock().push(kind(&event))));

  let dropped = Arc::new(AtomicBool::new(false));
  struct DropTask(Arc<AtomicBool>);
  impl Drop for DropTask {
    fn drop(&mut self) {
      self.0.store(true, Ordering::SeqCst);
    }
  }
  impl SchedulerTask for DropTask {
    fn run(&self) {}
  }

  scheduler
    .schedule_once(
      Duration::from_millis(10),
      Arc::new(FnSchedulerTask::new(|| panic!("boom"))),
      Arc::new(PanickingReportExecutor),
    )
    .expect("schedule failing");
  scheduler
    .schedule_once(
      Duration::from_secs(60),
      Arc::new(DropTask(Arc::clone(&dropped))),
      Arc::new(InlineTaskExecutor::new()),
    )
    .expect("schedule remaining");

  let uncaught = Arc::new(Mutex::new(Vec::new()));
  let factory = Arc::new(OneShotFactory { next: Arc::new(AtomicUsize::new(0)), uncaught: Arc::clone(&uncaught) });
  LightArrayRevolverScheduler::start_background(&scheduler, factory, Some(&CondvarSignals)).expect("start");

  let deadline = Instant::now() + dilated(Duration::from_secs(5));
  while !scheduler.is_closed() && Instant::now() < deadline {
    thread::sleep(dilated(Duration::from_millis(5)));
  }
  assert!(scheduler.is_closed(), "scheduler must close when replacement thread cannot start");
  assert!(dropped.load(Ordering::SeqCst), "remaining tasks must be dropped");
  let late = scheduler.schedule_once(
    Duration::from_millis(10),
    Arc::new(FnSchedulerTask::new(|| {})),
    Arc::new(InlineTaskExecutor::new()),
  );
  assert!(matches!(late, Err(ScheduleError::SchedulerShutDown(_))), "later schedule must be refused");
  assert_eq!(
    *logged.lock(),
    [
      String::from("driver failed: report exploded"),
      String::from("driver goes on"),
      String::from("driver restart failed: no more threads"),
    ]
  );
}

#[test]
fn is_catching_up_ignores_cancelled_tasks_in_queue_and_wheel() {
  let step = Duration::from_millis(10);
  let budget = CatchUpTickBudget::new(1).expect("a positive budget");
  let settings = SchedulerSettings::new(step).with_catch_up_tick_budget(budget);
  let clock = Arc::new(ManualClock::new(0));
  let scheduler = LightArrayRevolverScheduler::new(settings, Arc::clone(&clock) as Arc<dyn Clock>);
  let inline: Arc<dyn TaskExecutor> = Arc::new(InlineTaskExecutor::new());

  let queued = scheduler
    .schedule_once(step, Arc::new(FnSchedulerTask::new(|| {})), Arc::clone(&inline))
    .expect("schedule queued task");
  assert!(scheduler.is_catching_up(), "active queued task with wheel behind clock catches up");
  assert!(queued.cancel());
  assert!(!scheduler.is_catching_up(), "cancelled queued task alone does not keep catching up");

  let wheeled = scheduler
    .schedule_once(step * 10, Arc::new(FnSchedulerTask::new(|| {})), Arc::clone(&inline))
    .expect("schedule wheeled task");
  scheduler.fire_due_tasks_in_turn(&|| {});
  assert!(!scheduler.is_catching_up(), "wheel caught up to clock");
  clock.advance(step * 3);
  assert!(scheduler.is_catching_up(), "active task in wheel with clock ahead catches up");
  assert!(wheeled.cancel());
  assert!(!scheduler.is_catching_up(), "cancelled task in wheel alone does not keep catching up");

  let _active = scheduler
    .schedule_once(step * 5, Arc::new(FnSchedulerTask::new(|| {})), inline)
    .expect("schedule second active task");
  assert!(scheduler.is_catching_up(), "new active task restores catching up");
}

/// Proves #2880: when multiple tasks are due in the SAME tick and an earlier
/// task's `report_failure_with_cause` or `TaskHolder` destructor panics on the
/// background driver thread, remaining unexecuted tasks in that tick are
/// preserved in scheduler-owned state and executed by the replacement driver
/// thread (`LightArrayRevolverScheduler.scala:307-363`).
#[test]
fn driver_failure_mid_tick_preserves_remaining_due_tasks_for_replacement_thread() {
  use core::sync::atomic::AtomicUsize;
  use fraktor_actor_port::thread::{NewThread, NoThread, ThreadFactory};

  struct NumberedFactory {
    next: Arc<AtomicUsize>,
    max_threads: Option<usize>,
  }

  impl ThreadFactory for NumberedFactory {
    fn new_thread(&self, task: Box<dyn FnOnce() + Send>) -> NewThread {
      let n = self.next.fetch_add(1, Ordering::SeqCst) + 1;
      let refuse = self.max_threads.is_some_and(|limit| n > limit);
      NewThread::new(format!("lars-preserve-{n}"), move |name| {
        if refuse {
          return Err(NoThread::new("refused replacement thread".into()));
        }
        let thread_name = String::from(name);
        thread::Builder::new()
          .name(thread_name)
          .spawn(move || {
            let _ = catch_unwind(AssertUnwindSafe(task));
          })
          .map(|_| ())
          .map_err(|_| NoThread::new("os refused".into()))
      })
    }
  }

  struct PanickingReportExecutor;
  impl TaskExecutor for PanickingReportExecutor {
    fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
      task();
      Ok(())
    }
    fn report_failure_with_cause(
      &self,
      _message: Option<&str>,
      _cause_type: &'static str,
      _cause: Option<Box<dyn Any + Send>>,
    ) {
      panic!("report failure exploded mid-tick");
    }
  }

  struct PanickingDropTask {
    ran: Arc<AtomicBool>,
  }
  impl SchedulerTask for PanickingDropTask {
    fn run(&self) {
      self.ran.store(true, Ordering::SeqCst);
    }
  }
  impl Drop for PanickingDropTask {
    fn drop(&mut self) {
      assert!(!self.ran.load(Ordering::SeqCst), "task holder destructor exploded mid-tick");
    }
  }

  // Case 1: first task panics in `report_failure_with_cause`, second task
  // panics in `TaskHolder` drop, third task runs cleanly — all scheduled for
  // the exact same tick delay.
  let clock = Arc::new(RealClock { origin: Instant::now() });
  let scheduler = Arc::new(LightArrayRevolverScheduler::new(
    SchedulerSettings::new(Duration::from_millis(20)),
    clock as Arc<dyn Clock>,
  ));
  scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));

  let seen = Arc::new(Mutex::new(Vec::new()));
  let (done_tx, done_rx) = mpsc::channel();
  let done_tx = StdMutex::new(done_tx);

  let s1 = Arc::clone(&seen);
  let delay = Duration::from_millis(20);
  scheduler
    .schedule_once(
      delay,
      Arc::new(FnSchedulerTask::new(move || {
        s1.lock().push((1_u32, String::from(thread::current().name().unwrap_or(""))));
        panic!("boom-1");
      })),
      Arc::new(PanickingReportExecutor),
    )
    .expect("schedule first");

  let drop_ran = Arc::new(AtomicBool::new(false));
  scheduler
    .schedule_once(
      delay,
      Arc::new(PanickingDropTask { ran: Arc::clone(&drop_ran) }),
      Arc::new(InlineTaskExecutor::new()),
    )
    .expect("schedule second");

  let s3 = Arc::clone(&seen);
  scheduler
    .schedule_once(
      delay,
      Arc::new(FnSchedulerTask::new(move || {
        s3.lock().push((3_u32, String::from(thread::current().name().unwrap_or(""))));
        done_tx.lock().unwrap().send(()).unwrap();
      })),
      Arc::new(InlineTaskExecutor::new()),
    )
    .expect("schedule third");

  let factory = Arc::new(NumberedFactory { next: Arc::new(AtomicUsize::new(0)), max_threads: None });
  LightArrayRevolverScheduler::start_background(&scheduler, factory, Some(&CondvarSignals)).expect("start");

  done_rx
    .recv_timeout(dilated(Duration::from_secs(5)))
    .expect("third due task in same tick must execute on replacement thread");
  assert_eq!(scheduler.close(), Ok(()));

  assert!(drop_ran.load(Ordering::SeqCst), "second task in same tick must have run on replacement thread");
  let recorded = seen.lock().clone();
  assert_eq!(recorded.len(), 2);
  assert_eq!(recorded[0], (1, String::from("lars-preserve-1")));
  assert_eq!(recorded[1].0, 3);
  assert_ne!(recorded[1].1, "lars-preserve-1", "third task must execute on a replacement thread");

  // Case 2: when replacement thread cannot start, remaining due tasks from the
  // same tick are properly discarded and the scheduler closes.
  let clock2 = Arc::new(RealClock { origin: Instant::now() });
  let scheduler2 = Arc::new(LightArrayRevolverScheduler::new(
    SchedulerSettings::new(Duration::from_millis(20)),
    clock2 as Arc<dyn Clock>,
  ));
  scheduler2.set_failure_catcher(Some(Arc::new(UnwindCatcher)));

  let discarded = Arc::new(AtomicBool::new(false));
  struct TrackDropTask(Arc<AtomicBool>);
  impl Drop for TrackDropTask {
    fn drop(&mut self) {
      self.0.store(true, Ordering::SeqCst);
    }
  }
  impl SchedulerTask for TrackDropTask {
    fn run(&self) {
      panic!("should be discarded, not run");
    }
  }

  scheduler2
    .schedule_once(delay, Arc::new(FnSchedulerTask::new(|| panic!("boom"))), Arc::new(PanickingReportExecutor))
    .expect("schedule failing");
  scheduler2
    .schedule_once(delay, Arc::new(TrackDropTask(Arc::clone(&discarded))), Arc::new(InlineTaskExecutor::new()))
    .expect("schedule same-tick sibling");

  let one_shot = Arc::new(NumberedFactory { next: Arc::new(AtomicUsize::new(0)), max_threads: Some(1) });
  LightArrayRevolverScheduler::start_background(&scheduler2, one_shot, Some(&CondvarSignals)).expect("start");

  let deadline = Instant::now() + dilated(Duration::from_secs(5));
  while !scheduler2.is_closed() && Instant::now() < deadline {
    thread::sleep(dilated(Duration::from_millis(5)));
  }
  assert!(scheduler2.is_closed(), "scheduler must close when replacement thread cannot start");
  assert!(discarded.load(Ordering::SeqCst), "remaining same-tick due task must be discarded on close");
}

/// `LightArrayRevolverScheduler.scala:223-227`: a task without a delay is handed over in the
/// call, and the exception of `execute` leaves `scheduleOnce`.
#[test]
fn a_task_without_a_delay_that_its_executor_refuses_is_the_error_of_the_call() {
  struct Refusing;
  impl TaskExecutor for Refusing {
    fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
      Err(RejectedExecution::new(Runnable::from_boxed(task)).into())
    }

    fn report_failure(&self, _message: Option<&str>) {
      panic!("the caller has the failure");
    }
  }
  let clock = Arc::new(RealClock { origin: Instant::now() });
  let settings = SchedulerSettings::new(Duration::from_millis(10));
  let scheduler = LightArrayRevolverScheduler::new(settings, clock as Arc<dyn Clock>);
  let task = || Arc::new(FnSchedulerTask::new(|| {}));
  let period = Duration::from_millis(10);
  let refusals = [
    scheduler.schedule_once(Duration::ZERO, task(), Arc::new(Refusing)),
    scheduler.schedule_with_fixed_delay(Duration::ZERO, period, task(), Arc::new(Refusing)),
    scheduler.schedule_at_fixed_rate(Duration::ZERO, period, task(), Arc::new(Refusing)),
  ];
  for refused in refusals {
    let Err(error) = refused else { panic!("the executor refused the task") };
    assert_eq!(error, ScheduleError::TaskRefused(String::from("the executor refused the task")));
  }
}

/// The executor may still run a task that it keeps without a thread, so the caller is told
/// apart from the one whose task never runs.
#[test]
fn a_task_without_a_delay_that_its_executor_keeps_without_a_thread_is_an_error_of_its_own() {
  #[derive(Default)]
  struct Keeping(StdMutex<Vec<Box<dyn FnOnce() + Send>>>);
  impl TaskExecutor for Keeping {
    fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
      self.0.lock().unwrap().push(task);
      Err(NoThread::new("none is left".into()).into())
    }

    fn report_failure(&self, _message: Option<&str>) {
      panic!("the caller has the failure");
    }
  }
  let clock = Arc::new(RealClock { origin: Instant::now() });
  let settings = SchedulerSettings::new(Duration::from_millis(10));
  let scheduler = LightArrayRevolverScheduler::new(settings, clock as Arc<dyn Clock>);
  let keeping = Arc::new(Keeping::default());
  let runs = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&runs);
  let task = Arc::new(FnSchedulerTask::new(move || {
    count.fetch_add(1, Ordering::SeqCst);
  }));
  let Err(error) = scheduler.schedule_once(Duration::ZERO, task, Arc::clone(&keeping) as Arc<dyn TaskExecutor>) else {
    panic!("the executor has no thread for the task")
  };
  assert_eq!(error, ScheduleError::TaskKeptWithoutThread(String::from("unable to start a thread: none is left")));
  let kept = keeping.0.lock().unwrap().pop().expect("the executor keeps the task");
  assert_eq!(runs.load(Ordering::SeqCst), 0);
  kept();
  assert_eq!(runs.load(Ordering::SeqCst), 1);
}
