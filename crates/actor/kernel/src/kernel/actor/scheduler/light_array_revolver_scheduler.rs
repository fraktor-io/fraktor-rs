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

//! Hashed-wheel [`Scheduler`](super::Scheduler) implementation mirroring
//! Apache Pekko's `LightArrayRevolverScheduler`.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::type_name;
use core::mem;
use core::time::Duration;
use fraktor_actor_kernel_domain::actor::{sleep_before_tick, CatchUpTickBudget};
use fraktor_actor_port::scheduler::SchedulerTick;
use portable_atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use spin::Once;

use super::scheduled_tasks::ScheduledTasks;
use super::wheel::{TickContext, TickDriver, WheelDue};
use super::wheel_state::WheelState;
use super::{
  round_up, AtomicCancellable, Cancellable, NotCancellable, RepeatControl, ScheduleError, Scheduler, SchedulerLogEvent,
  SchedulerTask, TaskExecutor, TaskHolder,
};
use crate::kernel::actor::actor_system::configuration::check_max_delay;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::{Arc, LockCell, SpinLockFactory, Weak};
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::thread::{NewThread, NoThread, ThreadFactory};
use fraktor_actor_port::{execution_host, Clock, WakeSignal, WakeSignalFactory};

#[cfg(test)]
#[path = "light_array_revolver_scheduler_test.rs"]
mod tests;

use alloc::format;
const SHUTDOWN_MESSAGE: &str = "cannot enqueue after timer shutdown";

#[derive(Clone, Copy)]
struct ClockCorrection(i64);

impl ClockCorrection {
  const ZERO: Self = Self(0);

  fn between(previous_now: Duration, installed_now: Duration) -> Self {
    Self((previous_now.as_nanos() as i64).wrapping_sub(installed_now.as_nanos() as i64))
  }

  fn compose(self, shift: Self) -> Self {
    Self(self.0.wrapping_add(shift.0))
  }

  fn apply(self, now: Duration) -> i64 {
    (now.as_nanos() as i64).wrapping_add(self.0)
  }
}

#[derive(Clone)]
struct InstalledClock {
  clock: Arc<dyn Clock>,
  correction: ClockCorrection,
}

/// The clock a scheduler reads until one is installed.
#[derive(Clone)]
enum ClockBase {
  Standalone(Arc<dyn Clock>),
  System(Arc<dyn ShardBoundary>),
}

/// The scheduler's clock: an installed clock, with the correction that keeps
/// the scheduler's time continuous, or else its base.
#[derive(Clone)]
struct SchedulerClock {
  base: ClockBase,
  installed: Arc<LockCell<Option<InstalledClock>>>,
}

impl Clock for SchedulerClock {
  fn monotonic(&self) -> Duration {
    let (now, correction) = self.sample();
    Duration::from_nanos(correction.apply(now) as u64)
  }
}

impl SchedulerClock {
  fn new(base: ClockBase) -> Self {
    Self { base, installed: Arc::new(LockCell::new(SpinLockFactory.new_lock(), "SchedulerClock::installed", None)) }
  }

  fn sample(&self) -> (Duration, ClockCorrection) {
    let sample = self.installed.with(|installed| installed.clone());
    match sample {
      | Some(sample) => (sample.clock.monotonic(), sample.correction),
      | None => (self.base_now(), ClockCorrection::ZERO),
    }
  }

  fn base_now(&self) -> Duration {
    match &self.base {
      | ClockBase::Standalone(clock) => clock.monotonic(),
      | ClockBase::System(boundary) => boundary.monotonic_time().unwrap_or(Duration::ZERO),
    }
  }

  fn replace(&self, clock: Arc<dyn Clock>, previous_now: Duration, installed_now: Duration) -> Option<InstalledClock> {
    let shift = ClockCorrection::between(previous_now, installed_now);
    self.installed.with(|installed| {
      let prior = installed.as_ref().map_or(ClockCorrection::ZERO, |clock| clock.correction);
      installed.replace(InstalledClock { clock, correction: prior.compose(shift) })
    })
  }

  fn notify_scheduled(&self) {
    if let ClockBase::System(boundary) = &self.base {
      if let Some(signal) = boundary.wake_signal() {
        signal.notify();
      }
    }
  }
}

/// Where the scheduler logs what its driver and its `close` report.
pub(crate) type TimerTaskLog = Arc<dyn Fn(SchedulerLogEvent) + Send + Sync>;

/// Releases the background driver thread's uncaught-failure log handle once
/// the scheduler closes.
pub(crate) type DriverLogRelease = Box<dyn FnOnce() + Send + Sync>;

/// Ends the background driver's tick, even when the tick unwinds, and wakes
/// a `close` that waits for it.
struct DriverTick<'a> {
  inner: &'a SchedulerInner,
}

impl Drop for DriverTick<'_> {
  fn drop(&mut self) {
    self.inner.tick_context.leave();
    self.inner.in_tick.store(false, Ordering::SeqCst);
    if let Some(done) = self.inner.tick_done.get() {
      done.notify();
    }
  }
}

pub(super) struct SchedulerInner {
  tick_duration: Duration,
  clock: SchedulerClock,
  failure_catcher: LockCell<Option<Arc<dyn FailureCatcher>>>,
  timer_task_log: LockCell<Option<TimerTaskLog>>,
  driver_log_release: LockCell<Option<DriverLogRelease>>,
  driver_wake: Once<Arc<dyn WakeSignal>>,
  /// Which clock the background driver follows, once it starts.
  driver: Once<TickDriver>,
  /// Raised when the background driver ends a tick; `close` waits on it.
  tick_done: Once<Arc<dyn WakeSignal>>,
  /// The background driver is in a tick. With `stopped` it forms the
  /// handshake of `close`: the driver sets it and then reads `stopped`, and
  /// `close` sets `stopped` and then reads it, so one of them sees the other.
  in_tick: AtomicBool,
  /// The thread of the background driver while it is in a tick.
  tick_context: TickContext,
  shutdown_timeout: Duration,
  stopped: AtomicBool,
  pub(super) queue: LockCell<ScheduledTasks>,
  /// [`ScheduledTasks::count`], stored under the queue's lock and read
  /// without it on every step.
  scheduled_count: AtomicU64,
  pub(super) wheel: LockCell<WheelState>,
  /// The wheel is the one of an actor system, which moves it where no thread
  /// does. Any other wheel is stepped by its owner.
  pub(super) in_system: AtomicBool,
  /// The number of ticks in one turn of the wheel.
  pub(super) ticks_per_wheel: u64,
  clock_generation: AtomicU64,
  pub(super) catch_up_tick_budget: Option<CatchUpTickBudget>,
}

impl SchedulerInner {
  fn new(
    settings: SchedulerSettings,
    clock: SchedulerClock,
    failure_catcher: Option<Arc<dyn FailureCatcher>>,
    lazy_start: bool,
  ) -> Self {
    let (settings, tick_nanos, _warning) = settings.verified();
    let tick_duration = settings.tick_duration();
    let ticks_per_wheel = settings.ticks_per_wheel();
    let start_nanos = if lazy_start { None } else { Some(clock.sample().0.as_nanos() as i64) };
    let in_system = matches!(clock.base, ClockBase::System(_));
    Self {
      tick_duration,
      clock,
      failure_catcher: LockCell::new(SpinLockFactory.new_lock(), "Scheduler::failure_catcher", failure_catcher),
      timer_task_log: LockCell::new(SpinLockFactory.new_lock(), "Scheduler::timer_task_log", None),
      driver_log_release: LockCell::new(SpinLockFactory.new_lock(), "Scheduler::driver_log_release", None),
      driver_wake: Once::new(),
      driver: Once::new(),
      tick_done: Once::new(),
      in_tick: AtomicBool::new(false),
      tick_context: TickContext::new(),
      shutdown_timeout: settings.shutdown_timeout(),
      stopped: AtomicBool::new(false),
      queue: LockCell::new(SpinLockFactory.new_lock(), "Scheduler::queue", ScheduledTasks::new()),
      scheduled_count: AtomicU64::new(0),
      clock_generation: AtomicU64::new(0),
      in_system: AtomicBool::new(in_system),
      catch_up_tick_budget: settings.catch_up_tick_budget(),
      wheel: LockCell::new(
        SpinLockFactory.new_lock(),
        "Scheduler::wheel",
        WheelState::new(ticks_per_wheel as usize, tick_nanos, start_nanos),
      ),
      ticks_per_wheel: u64::from(ticks_per_wheel),
    }
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.failure_catcher.with(|catcher| catcher.clone())
  }

  fn clock_nanos(&self) -> i64 {
    self.clock.sample().0.as_nanos() as i64
  }

  fn fixed_rate_clock_nanos(&self) -> i64 {
    let (now, correction) = self.clock.sample();
    correction.apply(now)
  }

  fn is_closed(&self) -> bool {
    self.stopped.load(Ordering::Acquire)
  }

  fn check_period(period: Duration) -> Result<(), ScheduleError> {
    if period.is_zero() {
      return Err(ScheduleError::InvalidPeriod(format!(
        "Task scheduled with [{}] seconds delay, which means creating an infinite loop. \
         The expected delay must be greater than 0.",
        period.as_secs()
      )));
    }
    Ok(())
  }

  fn run_round_with_catcher(
    failure_catcher: Option<&Arc<dyn FailureCatcher>>,
    task: &Arc<dyn SchedulerTask>,
    executor: &Arc<dyn TaskExecutor>,
  ) -> RepeatControl {
    if let Some(catcher) = failure_catcher {
      let mut control = RepeatControl::Continue;
      let outcome = catcher.run(&mut || control = task.run_repeating());
      match outcome {
        | RunOutcome::Completed => control,
        | RunOutcome::Failed { message, cause_type, payload } => {
          executor.report_task_failure(message.as_deref(), cause_type, payload);
          RepeatControl::Stop
        },
      }
    } else {
      task.run_repeating()
    }
  }

  fn schedule_raw(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    if delay.is_zero() {
      if self.is_closed() {
        return Err(ScheduleError::SchedulerShutDown(String::from(SHUTDOWN_MESSAGE)));
      }
      executor.execute(Box::new(move || {
        task.run();
      }));
      return Ok(Arc::from(Box::new(NotCancellable::new()) as Box<dyn Cancellable>));
    }
    if self.is_closed() {
      return Err(ScheduleError::SchedulerShutDown(String::from(SHUTDOWN_MESSAGE)));
    }

    check_max_delay(self.tick_duration, delay).map_err(ScheduleError::DelayTooLong)?;
    let ticks = (delay.as_nanos() / self.tick_duration.as_nanos()) as i32;
    self.enqueue(TaskHolder::new(task, ticks, executor).with_catcher(self.failure_catcher()))
  }

  /// Puts a task on the queue and wakes the driver to take it in.
  fn enqueue(&self, holder: TaskHolder) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let holder = Arc::new(holder);
    let queued = Arc::clone(&holder);
    self.queue.with(|queue| {
      queue.push(queued);
      self.scheduled_count.store(queue.count(), Ordering::Release);
    });

    if self.is_closed() && holder.cancel() {
      return Err(ScheduleError::SchedulerShutDown(String::from(SHUTDOWN_MESSAGE)));
    }
    if self.moved_by_hand() {
      self.file_queue();
    }
    self.clock.notify_scheduled();
    self.wake_driver();
    Ok(Arc::from(Box::new(holder) as Box<dyn Cancellable>))
  }

  pub(super) fn drives_itself(&self) -> bool {
    match self.driver.get() {
      | Some(TickDriver::Background) => true,
      | Some(TickDriver::PlatformClock) => self.clock_generation.load(Ordering::Acquire) == 0,
      | Some(TickDriver::Manual) | None => false,
    }
  }

  /// Returns how many tasks were scheduled so far.
  ///
  /// The clock may be code from outside the scheduler, so it is read before
  /// the wheel lock is taken, and another thread may schedule tasks or move
  /// the wheel in between. A step that files tasks notes this count before it
  /// reads the clock and files only the tasks counted: the delay of a later
  /// task would start in the past (#2276). A count that is out of date only
  /// leaves a task in the queue for the next step.
  fn scheduled_count(&self) -> u64 {
    self.scheduled_count.load(Ordering::Acquire)
  }

  /// Limits `sleep` to one tick. The wheel is at most one tick ahead of the
  /// clock, so a longer sleep comes from a time read before another thread
  /// moved the wheel (#2276). Only a thread that is paused while it installs
  /// a clock can leave the wheel further ahead; the sleeps then add up.
  pub(super) fn sleep_at_most_a_tick(&self, sleep_nanos: i64) -> Duration {
    Duration::from_nanos(sleep_before_tick(sleep_nanos, self.tick_duration.as_nanos() as i64) as u64)
  }

  /// Returns whether a task waits to be ingested or in the wheel.
  pub(super) fn has_scheduled(&self) -> bool {
    let queued = !self.queue.with(|queue| queue.is_empty());
    queued || self.wheel.with(|wheel| wheel.has_tasks())
  }

  /// Takes `step` on the wheel with the [`scheduled_count`](Self::scheduled_count)
  /// and the time read after it. A clock installed in between moves the wheel to
  /// its own time, so both are read again.
  pub(super) fn on_wheel_now<R>(&self, step: fn(&Self, &mut WheelState, u64, i64) -> R) -> R {
    loop {
      let generation = self.clock_generation.load(Ordering::Acquire);
      let scheduled = self.scheduled_count();
      let now_nanos = self.clock_nanos();
      let taken = self.wheel.with(|wheel| {
        let current = generation == self.clock_generation.load(Ordering::Relaxed);
        current.then(|| step(self, wheel, scheduled, now_nanos))
      });
      if let Some(taken) = taken {
        return taken;
      }
    }
  }

  fn next_tick(&self, driver: TickDriver) -> TickOutcome {
    if self.is_closed() {
      return TickOutcome::Stopped;
    }
    let (sleep_nanos, tasks_to_run) = loop {
      let generation = self.clock_generation.load(Ordering::Acquire);
      let scheduled = self.scheduled_count();
      let platform_clock = matches!(driver, TickDriver::PlatformClock);
      let now_nanos = if platform_clock {
        // An installed clock may be driven by hand. Its caller owns the ticks.
        if generation != 0 {
          return TickOutcome::Stopped;
        }
        if !self.has_scheduled() {
          return TickOutcome::Sleep(self.tick_duration);
        }
        self.clock.base_now().as_nanos() as i64
      } else {
        self.clock_nanos()
      };
      let stepped = self.wheel.with(|wheel| {
        if generation != self.clock_generation.load(Ordering::Relaxed) {
          return None;
        }
        if platform_clock {
          wheel.skip_empty_ticks(now_nanos);
        }
        let sleep_time = wheel.sleep_time_nanos(now_nanos);
        if sleep_time > 0 {
          let immediate = self.queue.with(|queue| wheel.ingest_queue(queue.take_up_to(scheduled), now_nanos));
          Some((Some(sleep_time), immediate))
        } else {
          Some((None, wheel.advance_bucket()))
        }
      });
      if let Some(stepped) = stepped {
        break stepped;
      }
    };

    self.run_tasks(driver, tasks_to_run);

    if self.is_closed() {
      return TickOutcome::Stopped;
    }

    match sleep_nanos {
      | Some(nanos) => TickOutcome::Sleep(self.sleep_at_most_a_tick(nanos)),
      | None => TickOutcome::Advanced,
    }
  }

  /// The step of `next_tick` that sleeps, without the step that advances:
  /// once the wheel has caught up with the clock, takes the queue in and
  /// runs the tasks due at once. A wheel behind the clock is left as it is.
  pub(super) fn take_in_queue(&self, driver: TickDriver) {
    if self.is_closed() {
      return;
    }
    let immediate = self.on_wheel_now(|inner, wheel, scheduled, now_nanos| {
      if wheel.sleep_time_nanos(now_nanos) > 0 {
        inner.queue.with(|queue| wheel.ingest_queue(queue.take_up_to(scheduled), now_nanos))
      } else {
        Vec::new()
      }
    });
    self.run_tasks(driver, immediate);
  }

  /// Runs the tasks a step took out of the wheel, outside its lock.
  ///
  /// Matches `LightArrayRevolverScheduler.TaskHolder.executeTask`
  /// (`LightArrayRevolverScheduler.scala:403-413`): each `execute` failure is
  /// reported to its own executor's `report_failure_with_cause` for every
  /// driver (background or manual), so remaining tasks of the tick still run.
  /// On a background driver, a panic in `report_failure_with_cause` (or in
  /// dropping the holder) is caught as a driver failure so the timer thread
  /// Runs `tasks_to_run` through each task's executor.
  ///
  /// When a failure escapes `execute_task_with_catcher` on a background driver
  /// (for example a panicking `report_failure_with_cause` or `Drop`), it
  /// unwinds out of `driver_tick` so the background driver loop logs the
  /// failure, starts a replacement thread, and rethrows on the old thread
  /// (`LightArrayRevolverScheduler.scala:307-329`, #2723).
  fn run_tasks(&self, _driver: TickDriver, tasks_to_run: Vec<Arc<TaskHolder>>) {
    if tasks_to_run.is_empty() {
      return;
    }
    let catcher = self.failure_catcher();
    for holder in tasks_to_run {
      holder.execute_task_with_catcher(catcher.as_ref());
    }
  }

  /// Stops the scheduler, waits up to `shutdown_timeout` for the background
  /// driver's tick in progress, then runs the tasks that run on close.
  ///
  /// Pekko's `close` waits the same way
  /// (`Await.result(stop(), getShutdownTimeout)`,
  /// `LightArrayRevolverScheduler.scala:188-206`): the tasks the tick took
  /// out run before `close` returns. When the wait runs out, as it does when
  /// the driver itself calls `close` from a task, `close` runs nothing,
  /// drops the tasks left and reports the timeout, as the `TimeoutException`
  /// Pekko's `close` throws reaches the dispatcher's `reportFailure`.
  fn close(&self) {
    if self.stopped.swap(true, Ordering::SeqCst) {
      return;
    }
    self.wake_driver();
    let tick_ended = self.await_driver_tick();
    let drained = self.wheel.with(|wheel| self.queue.with(|queue| wheel.clear_all(queue.take_all())));
    if !tick_ended {
      for holder in drained {
        holder.discard();
      }
      self.log(SchedulerLogEvent::CloseTimedOut { timeout: self.shutdown_timeout });
      return;
    }
    let catcher = self.failure_catcher();
    for holder in drained {
      if holder.runs_on_close() {
        if let Some(RunOutcome::Failed { message, cause_type, payload }) =
          holder.run_on_close_with_catcher(catcher.as_ref())
        {
          self.log(SchedulerLogEvent::TaskFailed { message, cause_type, payload });
        }
      } else {
        holder.discard();
      }
    }
    self.release_driver_log();
  }

  /// Releases the background driver thread's uncaught-failure log handle
  /// outside the lock.
  fn release_driver_log(&self) {
    let release = self.driver_log_release.with(Option::take);
    if let Some(release) = release {
      release();
    }
  }

  /// Waits up to `shutdown_timeout` for the background driver to end its
  /// tick, and returns whether it did. Without a background driver there is
  /// no tick to wait for.
  fn await_driver_tick(&self) -> bool {
    let Some(done) = self.tick_done.get() else {
      return true;
    };
    while self.in_tick.load(Ordering::SeqCst) {
      if !done.wait(self.shutdown_timeout) && self.in_tick.load(Ordering::SeqCst) {
        return false;
      }
    }
    true
  }

  /// Runs a tick of the background driver, unless the scheduler stopped.
  fn driver_tick(&self, driver: TickDriver) -> TickOutcome {
    self.in_tick.store(true, Ordering::SeqCst);
    let _tick = DriverTick { inner: self };
    if self.stopped.load(Ordering::SeqCst) {
      return TickOutcome::Stopped;
    }
    self.tick_context.enter();
    self.next_tick(driver)
  }

  fn log(&self, event: SchedulerLogEvent) {
    let log = self.timer_task_log.with(|log| log.clone());
    if let Some(log) = log {
      log(event);
    }
  }

  /// Logs `event` under `catcher`, and returns how the log ended.
  fn log_under(&self, catcher: &dyn FailureCatcher, event: Option<SchedulerLogEvent>) -> RunOutcome {
    let mut event = event;
    catcher.run(&mut || {
      if let Some(event) = event.take() {
        self.log(event);
      }
    })
  }

  /// Handles a failure that escaped `driver_tick` on a background timer thread
  /// (`LightArrayRevolverScheduler.scala:307-329`, #2723):
  ///
  /// 1. Logs `"exception on LARS’ timer thread"`.
  /// 2. If not stopped, creates a new thread from `threads`, logs
  ///    `"starting new LARS thread"`, and starts it. If starting fails, logs
  ///    `"LARS cannot start new thread, ship’s going down!"`, marks the
  ///    scheduler stopped so later schedules fail, and drops remaining tasks.
  /// 3. If stopped, drops remaining tasks.
  ///
  /// The caller then rethrows on the old thread so the thread factory's
  /// uncaught error handler logs it with the old thread's name and the old
  /// thread exits.
  fn driver_failed(
    &self,
    scheduler: &Arc<LightArrayRevolverScheduler>,
    catcher: &dyn FailureCatcher,
    threads: &Arc<dyn ThreadFactory>,
    signal: &Arc<dyn WakeSignal>,
    driver: TickDriver,
    event: SchedulerLogEvent,
  ) {
    drop(self.log_under(catcher, Some(event)));
    if !self.is_closed() {
      let replacement = LightArrayRevolverScheduler::make_driver_thread(
        Arc::downgrade(scheduler),
        Arc::clone(threads),
        Arc::clone(signal),
        driver,
      );
      drop(self.log_under(catcher, Some(SchedulerLogEvent::DriverGoesOn)));
      if let Err(refused) = replacement.start() {
        let restart_event = SchedulerLogEvent::DriverRestartFailed {
          message: Some(format!("{}", refused.cause())),
          cause_type: type_name::<NoThread>(),
          payload: Some(Box::new(refused)),
        };
        drop(self.log_under(catcher, Some(restart_event)));
        self.stopped.store(true, Ordering::SeqCst);
        self.discard_all();
      }
    } else {
      self.discard_all();
    }
  }

  fn wake_driver(&self) {
    if let Some(signal) = self.driver_wake.get() {
      signal.notify();
    }
  }

  fn discard_all(&self) {
    let drained = self.wheel.with(|wheel| self.queue.with(|queue| wheel.clear_all(queue.take_all())));
    for holder in drained {
      holder.discard();
    }
  }
}

struct FixedDelayTask {
  scheduler: Weak<SchedulerInner>,
  delay: Duration,
  task: Arc<dyn SchedulerTask>,
  executor: Arc<dyn TaskExecutor>,
  failure_catcher: Option<Arc<dyn FailureCatcher>>,
  handle: Arc<AtomicCancellable>,
}

impl Clone for FixedDelayTask {
  fn clone(&self) -> Self {
    Self {
      scheduler: self.scheduler.clone(),
      delay: self.delay,
      task: Arc::clone(&self.task),
      executor: Arc::clone(&self.executor),
      failure_catcher: self.failure_catcher.clone(),
      handle: Arc::clone(&self.handle),
    }
  }
}

impl SchedulerTask for FixedDelayTask {
  fn run(&self) {
    let control = SchedulerInner::run_round_with_catcher(self.failure_catcher.as_ref(), &self.task, &self.executor);
    if control == RepeatControl::Continue && !self.handle.is_cancelled() {
      if let Some(scheduler) = self.scheduler.upgrade() {
        let next_delay = round_up(self.delay, scheduler.tick_duration);
        let next_task: Arc<dyn SchedulerTask> = Arc::from(Box::new(self.clone()) as Box<dyn SchedulerTask>);
        if let Ok(next_cancellable) = scheduler.schedule_raw(next_delay, next_task, Arc::clone(&self.executor)) {
          self.handle.swap(next_cancellable);
        }
      }
    }
  }

  fn cancelled(&self) {
    self.task.cancelled();
  }

  fn runs_on_close(&self) -> bool {
    self.task.runs_on_close()
  }
}

struct FixedRateTask {
  scheduler: Weak<SchedulerInner>,
  interval_nanos: i64,
  next_run_nanos: Arc<AtomicI64>,
  task: Arc<dyn SchedulerTask>,
  executor: Arc<dyn TaskExecutor>,
  failure_catcher: Option<Arc<dyn FailureCatcher>>,
  handle: Arc<AtomicCancellable>,
}

impl Clone for FixedRateTask {
  fn clone(&self) -> Self {
    Self {
      scheduler: self.scheduler.clone(),
      interval_nanos: self.interval_nanos,
      next_run_nanos: Arc::clone(&self.next_run_nanos),
      task: Arc::clone(&self.task),
      executor: Arc::clone(&self.executor),
      failure_catcher: self.failure_catcher.clone(),
      handle: Arc::clone(&self.handle),
    }
  }
}

impl SchedulerTask for FixedRateTask {
  fn run(&self) {
    let control = SchedulerInner::run_round_with_catcher(self.failure_catcher.as_ref(), &self.task, &self.executor);
    let prev_expected = self.next_run_nanos.fetch_add(self.interval_nanos, Ordering::AcqRel);
    if control == RepeatControl::Continue && !self.handle.is_cancelled() {
      if let Some(scheduler) = self.scheduler.upgrade() {
        let drift_nanos = scheduler.fixed_rate_clock_nanos().wrapping_sub(prev_expected);
        let next_delay_nanos = self.interval_nanos.saturating_sub(drift_nanos).max(1) as u64;
        let next_task: Arc<dyn SchedulerTask> = Arc::from(Box::new(self.clone()) as Box<dyn SchedulerTask>);
        if let Ok(next_cancellable) =
          scheduler.schedule_raw(Duration::from_nanos(next_delay_nanos), next_task, Arc::clone(&self.executor))
        {
          self.handle.swap(next_cancellable);
        }
      }
    }
  }

  fn cancelled(&self) {
    self.task.cancelled();
  }

  fn runs_on_close(&self) -> bool {
    self.task.runs_on_close()
  }
}

/// Hashed-wheel [`Scheduler`] implementation driven by a monotonic [`Clock`].
///
/// Mirrors Apache Pekko's `LightArrayRevolverScheduler` in pure `no_std + alloc`
/// code. One-shot and fixed-delay schedules round positive delays up to full
/// multiples of `tick_duration` to prevent premature firing; fixed-rate
/// schedules compensate for clock and execution drift without rounding up
/// subsequent delays.
///
/// As in Pekko, a call only queues its task, and the delay starts when the
/// scheduler's thread takes the task out of the queue, within a tick. A system
/// that is driven by hand has no such thread, and there a delay starts at the
/// call. To test work registered with `ActorSystem::scheduler()`, install a
/// test-controlled clock with `ActorSystem::set_clock`, schedule the work,
/// advance that clock past the deadline, and drive the system. The test kit's
/// `ManualScheduler::time_passes` advances only its own clock and runs due
/// callbacks registered on that `ManualScheduler`.
pub struct LightArrayRevolverScheduler {
  pub(super) inner: Arc<SchedulerInner>,
}

impl LightArrayRevolverScheduler {
  /// Creates a new revolving-wheel scheduler configured by `settings` and timed
  /// by `clock`.
  ///
  /// A tick below the supported minimum is raised to it when
  /// [`SchedulerSettings::error_on_tick_duration_verification_failed`] is off.
  /// A scheduler made here has no log, so it does not warn about the change.
  ///
  /// # Panics
  ///
  /// Panics when the tick is below 1 ms, or below 10 ms on Windows, and
  /// [`SchedulerSettings::error_on_tick_duration_verification_failed`] is on,
  /// or when the tick exceeds `i64::MAX` nanoseconds.
  pub fn new(settings: SchedulerSettings, clock: Arc<dyn Clock>) -> Self {
    Self {
      inner: Arc::new(SchedulerInner::new(settings, SchedulerClock::new(ClockBase::Standalone(clock)), None, false)),
    }
  }

  /// Creates a new revolving-wheel scheduler with an optional [`FailureCatcher`]
  /// whose wheel origin is captured lazily on first use, avoiding eager clock
  /// reads during [`ActorSystem`](crate::kernel::actor::actor_system::ActorSystem)
  /// construction.
  pub(crate) fn new_with_catcher(
    settings: SchedulerSettings,
    boundary: Arc<dyn ShardBoundary>,
    failure_catcher: Option<Arc<dyn FailureCatcher>>,
  ) -> Self {
    let clock = SchedulerClock::new(ClockBase::System(boundary));
    Self { inner: Arc::new(SchedulerInner::new(settings, clock, failure_catcher, true)) }
  }

  /// Returns a handle sharing the same underlying wheel state.
  #[cfg(not(target_has_atomic = "ptr"))]
  pub(crate) fn clone_handle(&self) -> Self {
    Self { inner: Arc::clone(&self.inner) }
  }

  /// Returns `this` as a [`Scheduler`] trait object whose concrete `Any` type
  /// remains `LightArrayRevolverScheduler` on all targets.
  pub(crate) fn as_scheduler_arc(this: &Arc<Self>) -> Arc<dyn Scheduler> {
    #[cfg(target_has_atomic = "ptr")]
    {
      Arc::clone(this) as Arc<dyn Scheduler>
    }
    #[cfg(not(target_has_atomic = "ptr"))]
    {
      Arc::from(Box::new(this.clone_handle()) as Box<dyn Scheduler>)
    }
  }

  /// Starts a threaded system's scheduler on its own signal, from the setup
  /// or the execution host. The worker releases the scheduler before sleeping.
  ///
  /// Without `signals` and on a host whose [`new_wait_signal`] is `None`, no
  /// worker starts: the worker has nothing to sleep on. The scheduler then
  /// advances only when the platform's tick driver calls
  /// [`SchedulerTick::next_tick`], as the std and tokio adaptors' drivers do,
  /// or when the system is driven by hand; until then a delayed task, such as
  /// the shutdown of an idle dispatcher's executor, does not run. Pekko's
  /// scheduler always runs on a thread of its own
  /// (`LightArrayRevolverScheduler.scala:267, 373`). This is an environment
  /// difference (`docs/pekko-differences/1513-no-wait-signal-scheduler.yaml`).
  ///
  /// [`new_wait_signal`]: fraktor_actor_port::ExecutionHost::new_wait_signal
  ///
  /// # Errors
  ///
  /// Returns [`NoThread`] when the platform refuses the thread, as the start
  /// of the thread throws in Pekko. The scheduler then still has no driver.
  pub(crate) fn start_background(
    scheduler: &Arc<Self>,
    threads: Arc<dyn ThreadFactory>,
    signals: Option<&dyn WakeSignalFactory>,
  ) -> Result<(), NoThread> {
    let (signals, driver) = match signals {
      | Some(signals) => ((Some(signals.new_signal()), Some(signals.new_signal())), TickDriver::Background),
      | None => {
        let host = execution_host();
        ((host.new_wait_signal(), host.new_wait_signal()), TickDriver::PlatformClock)
      },
    };
    let (Some(signal), Some(done)) = signals else {
      return Ok(());
    };
    // The thread needs both signals from its first tick on. Without a thread
    // nobody waits for them.
    let signal = Arc::from(signal);
    let signal = Arc::clone(scheduler.inner.driver_wake.call_once(|| signal));
    let done: Arc<dyn WakeSignal> = Arc::from(done);
    scheduler.inner.tick_done.call_once(|| done);
    let thread = Self::make_driver_thread(Arc::downgrade(scheduler), threads, signal, driver);
    thread.start()?;
    // Only now does the wheel move without a drive.
    scheduler.inner.driver.call_once(|| driver);
    Ok(())
  }

  fn make_driver_thread(
    ticking: Weak<Self>,
    threads: Arc<dyn ThreadFactory>,
    signal: Arc<dyn WakeSignal>,
    driver: TickDriver,
  ) -> NewThread {
    let factory = Arc::clone(&threads);
    factory.new_thread(Box::new(move || {
      while let Some(current) = ticking.upgrade() {
        let catcher = current.inner.failure_catcher();
        let outcome = if let Some(catcher) = catcher {
          let mut tick_outcome = TickOutcome::Stopped;
          let run = catcher.run(&mut || {
            tick_outcome = current.inner.driver_tick(driver);
          });
          if let RunOutcome::Failed { message, cause_type, payload } = run {
            let rethrow = message.clone();
            let event = SchedulerLogEvent::DriverFailed { message, cause_type, payload };
            current.inner.driver_failed(&current, catcher.as_ref(), &threads, &signal, driver, event);
            drop(catcher);
            drop(current);
            drop(threads);
            drop(signal);
            match rethrow {
              | Some(text) => panic!("{text}"),
              | None => panic!("exception on LARS’ timer thread"),
            }
          }
          tick_outcome
        } else {
          current.inner.driver_tick(driver)
        };
        drop(current);
        match outcome {
          | TickOutcome::Advanced => {},
          | TickOutcome::Sleep(delay) => {
            signal.wait(delay);
          },
          | TickOutcome::Stopped => break,
        }
      }
    }))
  }

  /// Returns whether a thread of the scheduler moves the wheel, so that a task
  /// runs though nobody drives the system. A driver that follows the platform
  /// clock ends when a clock is installed.
  pub(crate) fn drives_itself(&self) -> bool {
    self.inner.drives_itself()
  }

  /// Makes a wheel created by the scheduler factory the wheel of a system.
  pub(crate) fn join_system(&self, catcher: Option<Arc<dyn FailureCatcher>>) {
    self.inner.in_system.store(true, Ordering::Release);
    self.set_failure_catcher(catcher);
  }

  /// Returns whether the caller is the background driver in one of its ticks.
  pub(crate) fn is_ticking_here(&self) -> bool {
    self.inner.tick_context.is_here()
  }

  /// Installs the system's failure catcher on a wheel created by the scheduler factory.
  pub(crate) fn set_failure_catcher(&self, catcher: Option<Arc<dyn FailureCatcher>>) {
    let replaced = self.inner.failure_catcher.with(|slot| mem::replace(slot, catcher));
    drop(replaced);
  }

  /// Installs the log for failures detected by the scheduler while running
  /// tasks, as Pekko's `LightArrayRevolverScheduler` does during close
  /// (`LightArrayRevolverScheduler.scala:188-205`).
  pub(crate) fn set_timer_task_log(&self, log: TimerTaskLog) {
    let previous = self.inner.timer_task_log.with(|slot| slot.replace(log));
    drop(previous);
  }

  /// Registers the callback that releases the background driver thread's
  /// uncaught-failure log handle once the scheduler closes or is dropped.
  pub(crate) fn set_driver_log_release(&self, release: DriverLogRelease) {
    let previous = self.inner.driver_log_release.with(|slot| slot.replace(release));
    if let Some(previous) = previous {
      previous();
    }
  }

  /// Shares the clock used for timers, including subsequent clock replacements.
  pub(crate) fn monotonic_clock(&self) -> Option<Arc<dyn Clock>> {
    let clock = &self.inner.clock;
    let installed = clock.installed.with(|clock| clock.is_some());
    let available = installed
      || match &clock.base {
        | ClockBase::Standalone(_) => true,
        | ClockBase::System(boundary) => boundary.monotonic_time().is_some(),
      };
    available.then(|| Arc::from(Box::new(clock.clone()) as Box<dyn Clock>))
  }

  /// Returns the wheel origin in the clock's duration coordinates for Executor timers.
  pub(crate) fn wheel_origin_nanos(&self, at: Duration) -> i128 {
    let at_nanos = at.as_nanos() as i128;
    let wheel_now = at_nanos as i64;
    let start = self.inner.wheel.with(|wheel| wheel.ensure_started(wheel_now));
    at_nanos - i128::from(wheel_now.wrapping_sub(start))
  }

  /// Returns the due time for a task that is to run at `at`, given the time
  /// `now`. A replaced clock does not move it on the wheel.
  ///
  /// # Errors
  ///
  /// Refuses a time further away than [`schedule_once`](Scheduler::schedule_once)
  /// accepts.
  pub(crate) fn due_time(&self, now: Duration, at: Duration) -> Result<WheelDue, ScheduleError> {
    let now_nanos = now.as_nanos() as i64;
    let elapsed = self.inner.wheel.with(|wheel| now_nanos.wrapping_sub(wheel.ensure_started(now_nanos)));
    let (delay, tick) = (at.saturating_sub(now), self.inner.tick_duration);
    WheelDue::after(elapsed, delay, tick)
      .ok_or_else(|| ScheduleError::DelayTooLong(check_max_delay(tick, delay).err().unwrap_or_default()))
  }

  /// Schedules `task` for the tick of `due`.
  ///
  /// A delay counts from the next tick boundary, so it cannot name that
  /// boundary itself once a tick has begun. A due time can.
  pub(crate) fn schedule_at(
    &self,
    due: WheelDue,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    if self.inner.is_closed() {
      return Err(ScheduleError::SchedulerShutDown(String::from(SHUTDOWN_MESSAGE)));
    }
    self.inner.enqueue(TaskHolder::due_at(task, due, executor).with_catcher(self.inner.failure_catcher()))
  }

  /// Installs the system clock and preserves its wheel and fixed-rate time bases.
  /// Returns the old clock so the caller can release it outside its lock.
  ///
  /// `previous_now` must be a time of the clock that is installed now. The
  /// caller checks that under the lock that all clock switches take (#2301).
  pub(crate) fn replace_clock(
    &self,
    clock: Arc<dyn Clock>,
    previous_now: Duration,
    installed_now: Duration,
  ) -> Option<Arc<dyn Clock>> {
    let old = self.inner.wheel.with(|wheel| {
      let old = self.inner.clock.replace(clock, previous_now, installed_now);
      wheel.rebase_clock(previous_now.as_nanos() as i64, installed_now.as_nanos() as i64);
      self.inner.clock_generation.fetch_add(1, Ordering::Release);
      old
    });
    old.map(|sample| sample.clock)
  }

  /// Advances the scheduler by a single step: ingests queued tasks and reports
  /// the remaining sleep duration when ahead of the clock, or executes one
  /// wheel bucket and increments the tick counter when due.
  pub(crate) fn next_tick(&self) -> TickOutcome {
    self.inner.next_tick(TickDriver::Manual)
  }

  /// Closes the scheduler idempotently, rejecting any future schedules and
  /// synchronously executing pending tasks whose
  /// [`SchedulerTask::runs_on_close`] returns `true`.
  pub fn close(&self) {
    self.inner.close();
  }

  /// Returns `true` once [`close`](Self::close) has been called.
  pub fn is_closed(&self) -> bool {
    self.inner.is_closed()
  }

  /// Returns the configured tick duration.
  pub fn tick_duration(&self) -> Duration {
    self.inner.tick_duration
  }
}

/// Lets a driver outside the kernel move the wheel (#946): a step, closing,
/// and whether the scheduler is closed, as the inherent methods do.
impl SchedulerTick for LightArrayRevolverScheduler {
  fn next_tick(&self) -> TickOutcome {
    self.next_tick()
  }

  fn close(&self) {
    self.inner.close();
  }

  fn is_closed(&self) -> bool {
    self.inner.is_closed()
  }
}

impl Drop for LightArrayRevolverScheduler {
  fn drop(&mut self) {
    self.inner.wake_driver();
    self.inner.discard_all();
    self.inner.release_driver_log();
  }
}

impl Scheduler for LightArrayRevolverScheduler {
  fn schedule_once(
    &self,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    let rounded = round_up(delay, self.inner.tick_duration);
    self.inner.schedule_raw(rounded, task, executor)
  }

  fn schedule_with_fixed_delay(
    &self,
    initial_delay: Duration,
    delay: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    SchedulerInner::check_period(delay)?;
    let rounded_delay = round_up(delay, self.inner.tick_duration);
    check_max_delay(self.inner.tick_duration, rounded_delay).map_err(ScheduleError::DelayTooLong)?;

    let handle = Arc::new(AtomicCancellable::new(Arc::from(Box::new(NotCancellable::new()) as Box<dyn Cancellable>)));
    let repeating = Arc::from(Box::new(FixedDelayTask {
      scheduler: Arc::downgrade(&self.inner),
      delay,
      task,
      executor: Arc::clone(&executor),
      failure_catcher: self.inner.failure_catcher(),
      handle: Arc::clone(&handle),
    }) as Box<dyn SchedulerTask>);
    let rounded_initial = round_up(initial_delay, self.inner.tick_duration);
    let first = self.inner.schedule_raw(rounded_initial, repeating, executor)?;
    handle.swap_if_unswapped(first);
    Ok(Arc::from(Box::new(handle) as Box<dyn Cancellable>))
  }

  fn schedule_at_fixed_rate(
    &self,
    initial_delay: Duration,
    interval: Duration,
    task: Arc<dyn SchedulerTask>,
    executor: Arc<dyn TaskExecutor>,
  ) -> Result<Arc<dyn Cancellable>, ScheduleError> {
    SchedulerInner::check_period(interval)?;
    let rounded_interval = round_up(interval, self.inner.tick_duration);
    check_max_delay(self.inner.tick_duration, rounded_interval).map_err(ScheduleError::DelayTooLong)?;

    let interval_nanos = i64::try_from(interval.as_nanos()).unwrap_or(i64::MAX);
    let initial_run_nanos = self.inner.fixed_rate_clock_nanos().wrapping_add(initial_delay.as_nanos() as i64);
    let next_run_nanos = Arc::new(AtomicI64::new(initial_run_nanos));

    let handle = Arc::new(AtomicCancellable::new(Arc::from(Box::new(NotCancellable::new()) as Box<dyn Cancellable>)));
    let repeating = Arc::from(Box::new(FixedRateTask {
      scheduler: Arc::downgrade(&self.inner),
      interval_nanos,
      next_run_nanos,
      task,
      executor: Arc::clone(&executor),
      failure_catcher: self.inner.failure_catcher(),
      handle: Arc::clone(&handle),
    }) as Box<dyn SchedulerTask>);
    let rounded_initial = round_up(initial_delay, self.inner.tick_duration);
    let first = self.inner.schedule_raw(rounded_initial, repeating, executor)?;
    handle.swap_if_unswapped(first);
    Ok(Arc::from(Box::new(handle) as Box<dyn Cancellable>))
  }

  fn close(&self) {
    LightArrayRevolverScheduler::close(self);
  }

  fn max_frequency(&self) -> f64 {
    1.0 / self.inner.tick_duration.as_secs_f64()
  }
}
