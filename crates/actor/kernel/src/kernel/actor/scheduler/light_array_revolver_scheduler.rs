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
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::any::type_name;
use core::mem;
use core::time::Duration;
use fraktor_actor_domain::actor::CatchUpTickBudget;
use fraktor_actor_port::scheduler::{SchedulerCloseError, SchedulerTick};
use portable_atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering};
use spin::Once;

use super::scheduled_tasks::ScheduledTasks;
use super::wheel::{SchedulerClock, TakenTasks, TickContext, TickDriver, WheelDue};
use super::wheel_state::WheelState;
use super::{
  round_up, AtomicCancellable, Cancellable, NotCancellable, RepeatControl, ScheduleError, Scheduler, SchedulerLogEvent,
  SchedulerTask, TaskExecutor, TaskHolder,
};
use crate::kernel::actor::actor_system::configuration::check_max_delay;
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::drop_one_by_one::DropOneByOne;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::sync::{arc_dyn, Arc, LockCell, SetOnce, SpinLockFactory, Weak};
use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::thread::{NewThread, NoThread, ThreadFactory};
use fraktor_actor_port::{execution_host, Clock, ExecutionFailure, WakeSignal, WakeSignalFactory};

#[cfg(test)]
#[path = "light_array_revolver_scheduler_test.rs"]
mod tests;

use alloc::format;
const SHUTDOWN_MESSAGE: &str = "cannot enqueue after timer shutdown";

/// Where the scheduler logs what its driver and its `close` report.
pub(crate) type TimerTaskLog = Arc<dyn Fn(SchedulerLogEvent) + Send + Sync>;

/// Makes the handles weak with which the background driver thread logs an
/// uncaught failure, once the scheduler closes.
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
  /// without it by a call that files its own task.
  scheduled_count: AtomicU64,
  pub(super) wheel: LockCell<WheelState>,
  /// The wheel is the one of an actor system, which moves it where no thread
  /// does. Any other wheel is stepped by its owner.
  pub(super) in_system: AtomicBool,
  /// The number of ticks in one turn of the wheel.
  pub(super) ticks_per_wheel: u64,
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
    let start_nanos = if lazy_start { None } else { Some(clock.sample_nanos()) };
    let in_system = clock.is_system();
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

  pub(super) fn clock_nanos(&self) -> i64 {
    self.clock.sample_nanos()
  }

  fn fixed_rate_clock_nanos(&self) -> i64 {
    self.clock.sample_nanos()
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
      executor
        .execute(Box::new(move || {
          task.run();
        }))
        .map_err(|failure| {
          let error = match &failure {
            | ExecutionFailure::Rejected(refused) => ScheduleError::TaskRefused(refused.to_string()),
            | ExecutionFailure::NoThread(refused) => ScheduleError::TaskKeptWithoutThread(refused.to_string()),
          };
          drop(DropOneByOne(Some(failure)));
          error
        })?;
      return Ok(Arc::from(Box::new(NotCancellable::new()) as Box<dyn Cancellable>));
    }
    if self.is_closed() {
      return Err(ScheduleError::SchedulerShutDown(String::from(SHUTDOWN_MESSAGE)));
    }

    check_max_delay(self.tick_duration, delay).map_err(ScheduleError::DelayTooLong)?;
    let ticks = (delay.as_nanos() / self.tick_duration.as_nanos()) as i32;
    self.enqueue(TaskHolder::new(task, ticks, executor).with_catcher(self.failure_catcher()))
  }

  /// Puts a task on the queue. The background driver takes it in before its next
  /// sleep, at most a tick later, and is not woken for it
  /// (`LightArrayRevolverScheduler.scala:235-236`, 331-338).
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
    Ok(holder.cancellation_handle())
  }

  pub(super) fn drives_itself(&self) -> bool {
    matches!(self.driver.get(), Some(TickDriver::Background | TickDriver::PlatformClock))
  }

  /// Returns how many tasks were scheduled so far.
  ///
  /// The clock may be code from outside the scheduler, so it is read before
  /// the wheel lock is taken, and another thread may schedule tasks in between.
  /// A call on a wheel that is moved by hand notes this count before it reads
  /// the clock and files only the tasks counted, as the delay of each task
  /// starts at its own call (`ExplicitlyTriggeredScheduler.scala:114`). The call
  /// of a later task files that one. A step needs no count: it takes the whole
  /// queue in at the time it read (`LightArrayRevolverScheduler.scala:332-337`).
  pub(super) fn scheduled_count(&self) -> u64 {
    self.scheduled_count.load(Ordering::Acquire)
  }

  /// Returns whether a task waits to be ingested or in the wheel.
  pub(super) fn has_scheduled(&self) -> bool {
    let queued = !self.queue.with(|queue| queue.is_empty());
    queued || self.wheel.with(|wheel| wheel.has_tasks())
  }

  /// Returns whether an uncancelled task waits to be ingested or in the wheel.
  pub(super) fn has_active_scheduled(&self) -> bool {
    let queued = self.queue.with(|queue| queue.has_active());
    queued || self.wheel.with(|wheel| wheel.has_active_tasks())
  }

  /// Reads the clock and then takes `step` on the wheel with that time.
  pub(super) fn on_wheel_now<R>(&self, step: fn(&Self, &mut WheelState, i64) -> R) -> R {
    self.on_wheel_at(|| self.clock_nanos(), step, |inner, wheel, step, now_nanos| step(inner, wheel, now_nanos))
  }

  /// Takes `step` on the wheel with a time that `read` gives while the wheel
  /// stands where it stands now. `step` runs under the lock of the wheel, so it
  /// is a plain function and gets what it needs besides as `context`.
  ///
  /// Only one thread moves Pekko's wheel (`LightArrayRevolverScheduler.scala:267`),
  /// so there the time of `nextTick` (332) is never older than the last move. A
  /// wheel without a thread moves on whichever threads drive the system or
  /// schedule. The clock may be code from outside the scheduler, so it is read
  /// without the lock of the wheel. When the wheel has moved by the time the lock
  /// is taken, the time is out of date and is read again (#3044). That happens
  /// only after another thread got on.
  fn on_wheel_at<C: Copy, R>(
    &self,
    read: impl Fn() -> i64,
    context: C,
    step: fn(&Self, &mut WheelState, C, i64) -> R,
  ) -> R {
    loop {
      let position = self.wheel.with(|wheel| wheel.position());
      let now_nanos = read();
      let taken =
        self.wheel.with(|wheel| (wheel.position() == position).then(|| step(self, wheel, context, now_nanos)));
      if let Some(result) = taken {
        return result;
      }
    }
  }

  /// Takes one step, as `nextTick` does
  /// (`LightArrayRevolverScheduler.scala:331-369`): reads the clock, and either
  /// runs the tick that is due or takes in all that is queued by then. So the
  /// delay of a task scheduled after the clock was read counts from that read.
  ///
  /// A wheel that has a thread is left to that thread (267): a step by hand
  /// changes nothing there. While the tasks of a step run on one thread, a step on
  /// another thread changes nothing either. The first one then answers `Advanced`, so
  /// that its driver goes on for the other (#3067).
  fn next_tick(&self, driver: TickDriver) -> TickOutcome {
    if self.is_closed() {
      return TickOutcome::Stopped;
    }
    if matches!(driver, TickDriver::Manual) && self.drives_itself() {
      return TickOutcome::Sleep(self.tick_duration);
    }
    let platform_clock = matches!(driver, TickDriver::PlatformClock);
    if platform_clock && !self.has_scheduled() {
      return TickOutcome::Sleep(self.tick_duration);
    }
    let read = || if platform_clock { self.clock.base_now().as_nanos() as i64 } else { self.clock_nanos() };
    let caller = TickContext::of_caller();
    let step = self.on_wheel_at(read, (platform_clock, caller), |inner, wheel, (platform_clock, caller), now_nanos| {
      if wheel.turns_away(caller) {
        return None;
      }
      let (sleep_nanos, tasks) = inner.take_tick(wheel, platform_clock, now_nanos);
      let ends_turn = !tasks.is_empty() && wheel.begin_turn(caller);
      Some((sleep_nanos, tasks, wheel.ticks_stepped(), ends_turn))
    });
    let Some((sleep_nanos, tasks, taken_at, ends_turn)) = step else {
      return TickOutcome::Sleep(self.tick_duration);
    };
    let goes_on = self.run_tasks(tasks, taken_at, ends_turn);

    if self.is_closed() {
      return TickOutcome::Stopped;
    }

    match sleep_nanos {
      | Some(nanos) if !goes_on => TickOutcome::Sleep(Duration::from_nanos(nanos.unsigned_abs())),
      | _ => TickOutcome::Advanced,
    }
  }

  /// Takes the tasks of the next step out of the wheel, and returns them with the time
  /// to sleep, unless the step advanced.
  fn take_tick(
    &self,
    wheel: &mut WheelState,
    platform_clock: bool,
    now_nanos: i64,
  ) -> (Option<i64>, Vec<Arc<TaskHolder>>) {
    if wheel.has_pending_due() {
      return (None, wheel.take_pending_due());
    }
    if platform_clock {
      wheel.skip_empty_ticks(now_nanos);
    }
    let sleep_time = wheel.sleep_time_nanos(now_nanos);
    if sleep_time > 0 {
      let immediate = self.queue.with(|queue| wheel.ingest_queue(queue.take_all(), now_nanos));
      (Some(sleep_time), immediate)
    } else {
      (None, wheel.advance_bucket())
    }
  }

  /// The step of `next_tick` that sleeps, without the step that advances:
  /// once the wheel has caught up with the clock, takes the queue in and
  /// runs the tasks due at once. A wheel behind the clock or with overdue tasks is left
  /// as it is, and so is one that another thread steps.
  ///
  /// Another drive may come for a task that is due at once while those tasks run. It
  /// is turned away, so this looks at the queue again for it (#3067). A tick or an
  /// overdue task that came up meanwhile is left to the next turn of the driver
  /// (`is_catching_up`).
  pub(super) fn take_in_queue(&self) {
    while self.take_in_queue_once() {}
  }

  fn take_in_queue_once(&self) -> bool {
    if self.is_closed() {
      return false;
    }
    let (immediate, taken_at, ends_turn) = self.on_wheel_at(
      || self.clock_nanos(),
      TickContext::of_caller(),
      |inner, wheel, caller, now_nanos| {
        if wheel.turns_away(caller) || wheel.steps_behind(now_nanos) > 0 {
          return (Vec::new(), wheel.ticks_stepped(), false);
        }
        let (_, tasks) = inner.take_tick(wheel, false, now_nanos);
        let ends_turn = !tasks.is_empty() && wheel.begin_turn(caller);
        (tasks, wheel.ticks_stepped(), ends_turn)
      },
    );
    self.run_tasks(immediate, taken_at, ends_turn)
  }

  /// Runs `tasks_to_run` through each task's executor outside the wheel lock, and
  /// returns whether the step has to go on for another context ([`TakenTasks::run`]).
  ///
  /// Matches `LightArrayRevolverScheduler.TaskHolder.executeTask`
  /// (`LightArrayRevolverScheduler.scala:403-413`) and `executeBucket`
  /// (`LightArrayRevolverScheduler.scala:344-363`): each `execute` failure is
  /// reported to its own executor's `report_failure_with_cause`. When a
  /// failure escapes `execute_task_with_catcher` or a `TaskHolder` destructor
  /// panics on a background driver, [`TakenTasks`] returns any
  /// unexecuted remaining tasks to scheduler-owned state before unwinding so
  /// the replacement driver thread still executes them (or `discard_all`
  /// discards them if restart fails) (`LightArrayRevolverScheduler.scala:307-363`,
  /// #2723, #2880).
  fn run_tasks(&self, tasks_to_run: Vec<Arc<TaskHolder>>, taken_at: i64, ends_turn: bool) -> bool {
    if tasks_to_run.is_empty() {
      return false;
    }
    let taken = TakenTasks::new(&self.wheel, tasks_to_run, taken_at, ends_turn);
    taken.run(self.failure_catcher().as_ref())
  }

  /// Stops the scheduler, waits up to `shutdown_timeout` for the background
  /// driver's tick in progress, then runs the tasks that run on close.
  ///
  /// Pekko's `close` waits the same way
  /// (`Await.result(stop(), getShutdownTimeout)`,
  /// `LightArrayRevolverScheduler.scala:188-206`): the tasks the tick took
  /// out run before `close` returns. When the wait runs out, as it does when
  /// the driver itself calls `close` from a task, `close` runs nothing,
  /// drops the tasks left and returns the timeout, which Pekko's `close` throws.
  ///
  /// In each case the driver's thread stops holding the log of the system
  /// (#2829). It still logs a late failure as long as the system exists. A
  /// scheduler that stopped itself, as its thread could not be replaced
  /// (`LightArrayRevolverScheduler.scala:313-323`), lets go here too. While
  /// another `close` waits for a tick, this is left to that one.
  fn close(&self) -> Result<(), SchedulerCloseError> {
    if self.stopped.swap(true, Ordering::SeqCst) {
      if !self.in_tick.load(Ordering::SeqCst) {
        self.release_driver_log();
      }
      return Ok(());
    }
    self.wake_driver();
    let tick_ended = self.await_driver_tick();
    // A panic of the log leaves the loop below, and the tasks that still wait drop in that unwind.
    let drained = DropOneByOne(self.wheel.with(|wheel| self.queue.with(|queue| wheel.clear_all(queue.take_all()))));
    if !tick_ended {
      self.release_driver_log();
      for holder in drained {
        holder.discard();
      }
      return Err(SchedulerCloseError::TimedOut { timeout: self.shutdown_timeout });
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
    Ok(())
  }

  /// Makes the background driver thread's handles to the log of the system
  /// weak, outside the lock.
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
    match log {
      | Some(log) => log(event),
      | None => drop(DropOneByOne(Some(event))),
    }
  }

  /// Logs `event` under `catcher`. Nobody hears of a log that fails.
  fn log_under(&self, catcher: &dyn FailureCatcher, event: SchedulerLogEvent) {
    let mut event = Some(event);
    let outcome = catcher.run(&mut || {
      if let Some(event) = event.take() {
        self.log(event);
      }
    });
    drop(DropOneByOne(Some(outcome)));
  }

  /// Handles a failure that escaped `driver_tick` on a background timer thread
  /// (`LightArrayRevolverScheduler.scala:307-329`, #2723):
  ///
  /// 1. Logs `"exception on LARS’ timer thread"`.
  /// 2. If not stopped, creates a new thread from `threads`, logs
  ///    `"starting new LARS thread"`, and starts it. If starting fails, logs
  ///    `"LARS cannot start new thread, ship’s going down!"`, marks the
  ///    scheduler stopped so later schedules fail, and drops remaining tasks
  ///    unless an active `close` already claimed shutdown.
  /// 3. If already stopped, leaves pending tasks for the active `close` to
  ///    drain and run `runs_on_close` tasks.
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
    self.log_under(catcher, event);
    if !self.is_closed() {
      let replacement = LightArrayRevolverScheduler::make_driver_thread(
        Arc::downgrade(scheduler),
        Arc::clone(threads),
        Arc::clone(signal),
        driver,
      );
      self.log_under(catcher, SchedulerLogEvent::DriverGoesOn);
      if let Err(refused) = replacement.start() {
        let restart_event = SchedulerLogEvent::DriverRestartFailed {
          message: Some(format!("{}", refused.cause())),
          cause_type: type_name::<NoThread>(),
          payload: Some(Box::new(refused)),
        };
        self.log_under(catcher, restart_event);
        if !self.stopped.swap(true, Ordering::SeqCst) {
          self.discard_all();
        }
      }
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

/// The task of a repeating reservation, which each round books again, as
/// Pekko's `swap(schedule(executor, this, …))` does
/// (`LightArrayRevolverScheduler.scala:157`).
///
/// It is weak, because the task holds it. The holder of the round that runs, or
/// waits, keeps the task.
struct OwnTask(SetOnce<Weak<dyn SchedulerTask>>);

impl OwnTask {
  /// Makes the task with `make`, and lets it find itself.
  fn reserve<T: SchedulerTask + 'static>(make: impl FnOnce(Arc<Self>) -> T) -> Arc<dyn SchedulerTask> {
    let own = Arc::new(Self(SetOnce::new()));
    let task: Arc<dyn SchedulerTask> = arc_dyn(make(Arc::clone(&own)), |task| task);
    drop(own.0.set(Box::new(Arc::downgrade(&task))));
    task
  }

  /// Returns the task, which is there as long as one of its rounds runs.
  fn get(&self) -> Option<Arc<dyn SchedulerTask>> {
    self.0.get().and_then(Weak::upgrade)
  }
}

struct FixedDelayTask {
  own: Arc<OwnTask>,
  scheduler: Weak<SchedulerInner>,
  delay: Duration,
  task: Arc<dyn SchedulerTask>,
  executor: Arc<dyn TaskExecutor>,
  failure_catcher: Option<Arc<dyn FailureCatcher>>,
  handle: Arc<AtomicCancellable>,
}

impl SchedulerTask for FixedDelayTask {
  fn run(&self) {
    let control = SchedulerInner::run_round_with_catcher(self.failure_catcher.as_ref(), &self.task, &self.executor);
    if control == RepeatControl::Continue && !self.handle.is_cancelled() {
      if let (Some(scheduler), Some(next_task)) = (self.scheduler.upgrade(), self.own.get()) {
        let next_delay = round_up(self.delay, scheduler.tick_duration);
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
  own: Arc<OwnTask>,
  scheduler: Weak<SchedulerInner>,
  interval_nanos: i64,
  next_run_nanos: AtomicI64,
  task: Arc<dyn SchedulerTask>,
  executor: Arc<dyn TaskExecutor>,
  failure_catcher: Option<Arc<dyn FailureCatcher>>,
  handle: Arc<AtomicCancellable>,
}

impl SchedulerTask for FixedRateTask {
  fn run(&self) {
    let control = SchedulerInner::run_round_with_catcher(self.failure_catcher.as_ref(), &self.task, &self.executor);
    let prev_expected = self.next_run_nanos.fetch_add(self.interval_nanos, Ordering::AcqRel);
    if control == RepeatControl::Continue && !self.handle.is_cancelled() {
      if let (Some(scheduler), Some(next_task)) = (self.scheduler.upgrade(), self.own.get()) {
        let drift_nanos = scheduler.fixed_rate_clock_nanos().wrapping_sub(prev_expected);
        let next_delay_nanos = self.interval_nanos.saturating_sub(drift_nanos).max(1) as u64;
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
    Self { inner: Arc::new(SchedulerInner::new(settings, SchedulerClock::standalone(clock), None, false)) }
  }

  /// Creates a new revolving-wheel scheduler with an optional [`FailureCatcher`]
  /// and an optional fixed [`Clock`] whose wheel origin is captured lazily on
  /// first use, avoiding eager clock reads during
  /// [`ActorSystem`](crate::kernel::actor::actor_system::ActorSystem) construction.
  pub(crate) fn new_with_clock(
    settings: SchedulerSettings,
    boundary: Arc<dyn ShardBoundary>,
    failure_catcher: Option<Arc<dyn FailureCatcher>>,
    installed_clock: Option<Arc<dyn Clock>>,
  ) -> Self {
    let clock = SchedulerClock::system_with_clock(boundary, installed_clock);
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

  /// Registers the callback that makes the background driver thread's handles
  /// to the log of the system weak once the scheduler closes or is dropped.
  pub(crate) fn set_driver_log_release(&self, release: DriverLogRelease) {
    let previous = self.inner.driver_log_release.with(|slot| slot.replace(release));
    if let Some(previous) = previous {
      previous();
    }
  }

  /// Shares the clock used for timers.
  pub(crate) fn monotonic_clock(&self) -> Option<Arc<dyn Clock>> {
    self.inner.clock.monotonic_clock()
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

  /// Advances the scheduler by a single step: ingests queued tasks and reports
  /// the remaining sleep duration when ahead of the clock, or executes one
  /// wheel bucket and increments the tick counter when due. A wheel that has a
  /// thread of its own is left alone, and the answer is then a sleep of a tick.
  pub(crate) fn next_tick(&self) -> TickOutcome {
    self.inner.next_tick(TickDriver::Manual)
  }

  /// Closes the scheduler idempotently, rejecting any future schedules and
  /// synchronously executing pending tasks whose
  /// [`SchedulerTask::runs_on_close`] returns `true`.
  ///
  /// # Errors
  ///
  /// Returns [`SchedulerCloseError::TimedOut`] when the tick in progress on the
  /// scheduler's thread outlasts the shutdown timeout of its settings, also when that
  /// tick itself calls `close`. No pending task runs then. Once the scheduler has
  /// stopped, a further call succeeds.
  pub fn close(&self) -> Result<(), SchedulerCloseError> {
    self.inner.close()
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

  fn close(&self) -> Result<(), SchedulerCloseError> {
    self.inner.close()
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
    let repeating = OwnTask::reserve(|own| FixedDelayTask {
      own,
      scheduler: Arc::downgrade(&self.inner),
      delay,
      task,
      executor: Arc::clone(&executor),
      failure_catcher: self.inner.failure_catcher(),
      handle: Arc::clone(&handle),
    });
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
    let next_run_nanos = AtomicI64::new(initial_run_nanos);

    let handle = Arc::new(AtomicCancellable::new(Arc::from(Box::new(NotCancellable::new()) as Box<dyn Cancellable>)));
    let repeating = OwnTask::reserve(|own| FixedRateTask {
      own,
      scheduler: Arc::downgrade(&self.inner),
      interval_nanos,
      next_run_nanos,
      task,
      executor: Arc::clone(&executor),
      failure_catcher: self.inner.failure_catcher(),
      handle: Arc::clone(&handle),
    });
    let rounded_initial = round_up(initial_delay, self.inner.tick_duration);
    let first = self.inner.schedule_raw(rounded_initial, repeating, executor)?;
    handle.swap_if_unswapped(first);
    Ok(Arc::from(Box::new(handle) as Box<dyn Cancellable>))
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    LightArrayRevolverScheduler::close(self)
  }

  fn is_ticking_here(&self) -> bool {
    LightArrayRevolverScheduler::is_ticking_here(self)
  }

  fn max_frequency(&self) -> f64 {
    1.0 / self.inner.tick_duration.as_secs_f64()
  }
}
