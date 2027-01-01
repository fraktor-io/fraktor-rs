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

//! The handles with which the scheduler's thread logs an uncaught failure become weak
//! when `close` returns, whether or not the tick in progress ended in time. A failure
//! after that is logged as long as the system exists (#2829).

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use core::any::Any;
use core::time::Duration;
use std::sync::mpsc;
use std::sync::{Condvar, Mutex as StdMutex};
use std::thread::{self, JoinHandle};
use std::time::Instant;

use fraktor_actor_port::scheduler::SchedulerCloseError;
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{Clock, ExecutionFailure, WakeSignal, WakeSignalFactory};
use portable_atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use spin::Mutex;

use super::{dilated, kind, RealClock};
use crate::kernel::actor::actor_system::configuration::SchedulerSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::logging::{filter::LoggingFilter, ActorLogClass, Error, LogClass, LogEvent, LogPublisher};
use crate::kernel::actor::scheduler::{FnSchedulerTask, LightArrayRevolverScheduler, Scheduler, TaskExecutor};
use crate::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory;
use crate::kernel::event::{EventClass, EventStream, EventStreamBus, EventStreamBusWeak};
use crate::kernel::sync::{Arc, Weak};
use crate::kernel::tests::{ChannelBoundary, CondvarSignal, UnwindCatcher};

const LIMIT: Duration = Duration::from_secs(5);

/// How the task that holds a tick ends it.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum TickEnd {
  Cleanly,
  /// The failure of the task escapes the tick, as its report fails too.
  WithDriverFailure,
  /// As before, and the platform refuses a new thread.
  WithDriverFailureForGood,
}

/// Runs a task inline, and fails when it reports a failure.
struct FailingReports;

impl TaskExecutor for FailingReports {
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
    panic!("the report failed");
  }
}

/// Counts the running threads, and refuses further ones when told to.
struct Threads {
  started: Arc<AtomicUsize>,
  ended: Arc<AtomicUsize>,
  refuses: Arc<AtomicBool>,
}

impl ThreadSpawner for Threads {
  fn spawn(&self, _name: &str, body: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    if self.refuses.load(Ordering::SeqCst) {
      return Err(NoThread::new("no more threads".into()));
    }
    self.started.fetch_add(1, Ordering::SeqCst);
    let ended = Arc::clone(&self.ended);
    thread::spawn(move || {
      // The factory has caught what the body threw.
      body();
      ended.fetch_add(1, Ordering::SeqCst);
    });
    Ok(())
  }
}

/// Lets every level pass.
struct OpenFilter;

impl LoggingFilter for OpenFilter {
  fn is_error_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_warning_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_info_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    true
  }
}

/// What an actor system owns of its log, one strong handle of each.
struct SystemLog {
  _bus: EventStreamBus,
  _log_level: Arc<AtomicU8>,
  _filter: Arc<OpenFilter>,
}

/// Sees who else holds the log of the system.
struct LogWatch {
  bus: EventStreamBusWeak,
  log_level: Weak<AtomicU8>,
  filter: Weak<OpenFilter>,
}

#[derive(Default)]
struct WaitState {
  raised: bool,
  time_over: bool,
  waiting: bool,
}

/// The signal `close` waits on. Its time is over when the test says so.
#[derive(Default)]
struct TickDone {
  state: StdMutex<WaitState>,
  changed: Condvar,
}

impl TickDone {
  fn change(&self, change: impl FnOnce(&mut WaitState)) {
    change(&mut self.state.lock().expect("lock the signal"));
    self.changed.notify_all();
  }

  fn has_waiter(&self) -> bool {
    self.state.lock().expect("lock the signal").waiting
  }
}

/// What `start_background` takes: the signal of the thread's sleep, then `TickDone`.
struct Signals {
  made: AtomicUsize,
  tick_done: Arc<TickDone>,
}

struct SharedTickDone(Arc<TickDone>);

impl WakeSignal for SharedTickDone {
  fn notify(&self) {
    self.0.change(|state| state.raised = true);
  }

  fn wait(&self, _max: Duration) -> bool {
    let mut state = self.0.state.lock().expect("lock the signal");
    state.waiting = true;
    while !state.raised && !state.time_over {
      state = self.0.changed.wait(state).expect("wait for the signal");
    }
    state.waiting = false;
    let raised = state.raised;
    state.raised = false;
    raised
  }
}

impl WakeSignalFactory for Signals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    if self.made.fetch_add(1, Ordering::SeqCst) == 0 {
      Box::new(CondvarSignal::new())
    } else {
      Box::new(SharedTickDone(Arc::clone(&self.tick_done)))
    }
  }
}

/// A scheduler with its thread, which logs through the handles that the thread factory of
/// an actor system makes for it.
pub(super) struct Rig {
  scheduler: Option<Arc<LightArrayRevolverScheduler>>,
  system: Option<SystemLog>,
  log: LogWatch,
  /// Owns the subscriber that writes `uncaught`.
  _observer: ActorSystem,
  uncaught: Arc<Mutex<Vec<String>>>,
  releases: Arc<AtomicUsize>,
  logged: Arc<Mutex<Vec<String>>>,
  in_tick: Arc<AtomicBool>,
  end: Option<mpsc::Sender<TickEnd>>,
  started: Arc<AtomicUsize>,
  ended: Arc<AtomicUsize>,
  refuses: Arc<AtomicBool>,
  tick_done: Arc<TickDone>,
  closer: Option<JoinHandle<()>>,
  /// What the `close` on the thread of its own returned.
  close_answer: Arc<Mutex<Option<Result<(), SchedulerCloseError>>>>,
}

impl Rig {
  pub(super) fn start() -> Self {
    let settings = SchedulerSettings::new(Duration::from_millis(10));
    let clock = Arc::new(RealClock { origin: Instant::now() });
    let scheduler = Arc::new(LightArrayRevolverScheduler::new(settings, clock as Arc<dyn Clock>));
    scheduler.set_failure_catcher(Some(Arc::new(UnwindCatcher)));
    let logged = Arc::new(Mutex::new(Vec::new()));
    let log_target = Arc::clone(&logged);
    scheduler.set_timer_task_log(Arc::new(move |event| log_target.lock().push(kind(&event))));
    let (started, ended) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let refuses = Arc::new(AtomicBool::new(false));
    let threads = Threads { started: Arc::clone(&started), ended: Arc::clone(&ended), refuses: Arc::clone(&refuses) };

    let mut observer = ActorSystem::new("DriverLogObserver", Arc::new(ChannelBoundary::new()));
    let uncaught = Arc::new(Mutex::new(Vec::new()));
    let lines = Arc::clone(&uncaught);
    let listener = observer.function_ref("uncaught-failures", move |_sender, message| {
      let line = message.downcast_ref::<Error>().and_then(|error| error.message().map(String::from));
      lines.lock().extend(line);
    });
    let stream = EventStream::new(observer.downgrade(), false);
    assert!(stream.subscribe(Some(listener), EventClass::of::<Error>()));
    let filter = Arc::new(OpenFilter);
    let log = LogPublisher::with_filter(&stream, "system", LogClass::new(0), Arc::<OpenFilter>::clone(&filter));
    let (factory, release) = MonitorableThreadFactory::new("wheel", Some(Arc::new(threads)))
      .with_uncaught_handler(Arc::new(UnwindCatcher), stream.bus(), stream.log_level_handle(), log)
      .for_managed_thread("wheel-scheduler");
    let release = release.expect("the factory has a log");
    let system = SystemLog { _bus: stream.bus(), _log_level: stream.log_level_handle(), _filter: filter };
    let log = LogWatch {
      bus: stream.downgrade(),
      log_level: Arc::downgrade(&system._log_level),
      filter: Arc::downgrade(&system._filter),
    };
    drop(stream);
    let tick_done = Arc::new(TickDone::default());
    let signals = Signals { made: AtomicUsize::new(0), tick_done: Arc::clone(&tick_done) };
    LightArrayRevolverScheduler::start_background(&scheduler, Arc::new(factory), Some(&signals))
      .expect("the thread starts");
    let releases = Arc::new(AtomicUsize::new(0));
    let released = Arc::clone(&releases);
    scheduler.set_driver_log_release(Box::new(move || {
      released.fetch_add(1, Ordering::SeqCst);
      release();
    }));
    Self {
      scheduler: Some(scheduler),
      system: Some(system),
      log,
      _observer: observer,
      uncaught,
      releases,
      logged,
      in_tick: Arc::new(AtomicBool::new(false)),
      end: None,
      started,
      ended,
      refuses,
      tick_done,
      closer: None,
      close_answer: Arc::new(Mutex::new(None)),
    }
  }

  fn scheduler(&self) -> &Arc<LightArrayRevolverScheduler> {
    self.scheduler.as_ref().expect("the scheduler is not dropped")
  }

  fn await_that(&self, what: &str, holds: impl Fn(&Self) -> bool) {
    let deadline = Instant::now() + dilated(LIMIT);
    while !holds(self) {
      assert!(Instant::now() < deadline, "not in time: {what}");
      thread::sleep(dilated(Duration::from_millis(1)));
    }
  }

  /// Holds the thread in a tick until [`Rig::end_tick`].
  pub(super) fn begin_tick(&mut self) {
    let (end, ended) = mpsc::channel();
    let ended = StdMutex::new(ended);
    let in_tick = Arc::clone(&self.in_tick);
    let task = Arc::new(FnSchedulerTask::new(move || {
      in_tick.store(true, Ordering::SeqCst);
      let end = ended.lock().expect("lock the end").recv().unwrap_or(TickEnd::Cleanly);
      assert!(end == TickEnd::Cleanly, "the task failed");
    }));
    self
      .scheduler()
      .schedule_once(Duration::from_millis(1), task, Arc::new(FailingReports))
      .expect("the task is scheduled");
    self.end = Some(end);
    self.await_that("the thread is in the tick", Self::is_in_tick);
  }

  /// Lets the tick in progress end, and waits for what follows from it.
  pub(super) fn end_tick(&mut self, how: TickEnd) {
    self.refuses.store(how == TickEnd::WithDriverFailureForGood, Ordering::SeqCst);
    self.in_tick.store(false, Ordering::SeqCst);
    let ended = self.ended.load(Ordering::SeqCst);
    self.end.take().expect("a tick in progress").send(how).expect("the task listens");
    let threads_left = if how == TickEnd::WithDriverFailureForGood || self.scheduler().is_closed() { 0 } else { 1 };
    if how != TickEnd::Cleanly {
      self.await_that("the failed thread has ended", |rig| rig.ended.load(Ordering::SeqCst) > ended);
    }
    self.await_that("the thread has left the tick", |rig| rig.threads() == threads_left);
    if self.closer.is_some() {
      self.await_that("close returns after the tick", Self::close_has_returned);
    }
  }

  /// Closes the scheduler on a thread of its own, until `close` returns or waits.
  pub(super) fn close(&mut self) {
    let scheduler = Arc::clone(self.scheduler());
    let answer = Arc::clone(&self.close_answer);
    self.closer = Some(thread::spawn(move || *answer.lock() = Some(scheduler.close())));
    if self.is_in_tick() {
      self.await_that("close waits for the tick", |rig| rig.tick_done.has_waiter());
    } else {
      self.await_that("close returns", Self::close_has_returned);
      self.await_that("the thread has ended", |rig| rig.threads() == 0);
    }
  }

  pub(super) fn close_again(&self) {
    self.scheduler().close().expect("the scheduler has stopped before");
  }

  pub(super) fn wait_runs_out(&self) {
    self.tick_done.change(|state| state.time_over = true);
    self.await_that("close gives up", Self::close_has_returned);
  }

  pub(super) fn drop_scheduler(&mut self) {
    drop(self.scheduler.take());
    self.await_that("the thread has ended", |rig| rig.threads() == 0);
  }

  pub(super) fn is_in_tick(&self) -> bool {
    self.in_tick.load(Ordering::SeqCst)
  }

  pub(super) fn threads(&self) -> usize {
    // In this order no thread can end that was not counted as started.
    let ended = self.ended.load(Ordering::SeqCst);
    self.started.load(Ordering::SeqCst) - ended
  }

  pub(super) fn close_was_called(&self) -> bool {
    self.closer.is_some()
  }

  pub(super) fn close_has_returned(&self) -> bool {
    self.closer.as_ref().is_some_and(JoinHandle::is_finished)
  }

  pub(super) fn is_stopped(&self) -> Option<bool> {
    self.scheduler.as_ref().map(|scheduler| scheduler.is_closed())
  }

  /// The system goes, and with it all that it owns of its log.
  pub(super) fn drop_system(&mut self) {
    drop(self.system.take());
  }

  pub(super) fn has_system(&self) -> bool {
    self.system.is_some()
  }

  /// Returns whether the scheduler or its thread holds the log of the system.
  ///
  /// The bus does not count its handles, so it answers once the system is gone.
  pub(super) fn holds_log(&self) -> bool {
    let of_the_system = usize::from(self.has_system());
    let level = self.log.log_level.strong_count() > of_the_system;
    let filter = self.log.filter.strong_count() > of_the_system;
    assert_eq!(level, filter, "the handles go together");
    assert!(self.has_system() || self.log.bus.upgrade().is_some() == level, "the bus goes with the others");
    level
  }

  /// The threads whose uncaught failure was logged, in order.
  pub(super) fn uncaught(&self) -> Vec<String> {
    self.uncaught.lock().clone()
  }

  pub(super) fn releases(&self) -> usize {
    self.releases.load(Ordering::SeqCst)
  }
}

/// A scheduler whose `close` gave up on a tick that outlasts `shutdown-timeout`
/// (`LightArrayRevolverScheduler.scala:199`).
fn timed_out() -> Rig {
  let mut rig = Rig::start();
  rig.begin_tick();
  rig.close();
  assert!(rig.holds_log(), "close still waits for the tick");
  rig.wait_runs_out();
  let timeout = SchedulerSettings::DEFAULT_SHUTDOWN_TIMEOUT;
  assert_eq!(*rig.close_answer.lock(), Some(Err(SchedulerCloseError::TimedOut { timeout })));
  assert!(rig.is_in_tick(), "the tick outlasts close");
  assert!(!rig.holds_log(), "close that timed out keeps the log of the system");
  assert_eq!(rig.releases(), 1);
  rig
}

/// The timeout itself is no line of the log: `close` returned it.
fn assert_logged_after_timeout(rig: &Rig, reports: &[&str]) {
  assert_eq!(*rig.logged.lock(), *reports);
}

#[test]
fn a_thread_that_wakes_up_after_close_timed_out_ends_quietly() {
  let mut rig = timed_out();
  rig.end_tick(TickEnd::Cleanly);
  assert_logged_after_timeout(&rig, &[]);
  assert!(rig.uncaught().is_empty());
  rig.close_again();
  rig.drop_scheduler();
  assert_eq!(rig.releases(), 1, "the handles go once");
}

/// The handler of uncaught failures belongs to the system (`ActorSystem.scala:875-880`),
/// so it outlives the scheduler's interest in its thread.
#[test]
fn a_thread_that_fails_after_close_timed_out_is_logged_while_the_system_exists() {
  let mut rig = timed_out();
  rig.end_tick(TickEnd::WithDriverFailure);
  assert_logged_after_timeout(&rig, &["driver failed: the report failed"]);
  assert_eq!(rig.uncaught(), ["Uncaught error from thread [wheel-scheduler-1]"]);
  assert!(!rig.holds_log(), "the thread gives back what it took to log");
}

#[test]
fn a_thread_that_fails_after_its_system_is_gone_ends_without_a_log() {
  let mut rig = timed_out();
  rig.drop_system();
  assert!(!rig.holds_log(), "the stuck thread keeps the log of a system that is gone");
  rig.end_tick(TickEnd::WithDriverFailure);
  assert!(rig.uncaught().is_empty());
}

#[test]
fn close_between_ticks_releases_the_log_of_the_thread() {
  let mut rig = Rig::start();
  assert!(rig.holds_log(), "an open scheduler keeps the handles");
  rig.close();
  assert!(!rig.holds_log());
  rig.drop_scheduler();
  assert_eq!(rig.releases(), 1);
}

/// A thread that cannot be replaced stops the scheduler itself
/// (`LightArrayRevolverScheduler.scala:313-323`), so the `close` of the system finds it
/// stopped. The handles go then, as no other `close` will come for them.
#[test]
fn close_after_a_refused_replacement_releases_the_log_of_the_thread() {
  let mut rig = Rig::start();
  rig.begin_tick();
  rig.end_tick(TickEnd::WithDriverFailureForGood);
  assert_eq!(rig.is_stopped(), Some(true));
  assert_eq!(rig.uncaught(), ["Uncaught error from thread [wheel-scheduler-1]"]);
  assert!(rig.holds_log(), "nobody has closed the scheduler yet");
  rig.close();
  assert!(!rig.holds_log(), "close of a stopped scheduler keeps the log of the system");
  rig.drop_scheduler();
  assert_eq!(rig.releases(), 1);
}

/// Another `close` while the first one waits leaves the handles to the first one.
#[test]
fn a_second_close_leaves_the_log_to_the_one_that_waits() {
  let mut rig = Rig::start();
  rig.begin_tick();
  rig.close();
  rig.close_again();
  assert!(rig.holds_log(), "the first close still waits");
  rig.end_tick(TickEnd::Cleanly);
  assert!(!rig.holds_log());
  assert_eq!(rig.releases(), 1);
}
