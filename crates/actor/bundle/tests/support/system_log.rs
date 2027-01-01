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

//! A system that has something to write to its own log, and the logging filter it asks (#3990).

use std::any::{Any, TypeId};
use std::mem;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::StdThreadSpawner;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::{FatalErrorSettings, SchedulerSettings};
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::filter::{LoggingFilter, LoggingFilterSetup};
use fraktor_actor_kernel::kernel::actor::logging::{ActorLogClass, Error, Info, LogEvent, LogLevel, Warning};
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::scheduler::{
  FnSchedulerTask, InlineTaskExecutor, ScheduleError, TaskExecutor,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::{Message, MessageEnvelope};
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::ExecutionFailure;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use super::spawner_boundary::SpawnerBoundary;

const SYSTEM: &str = "SystemLog";
const TICK: Duration = Duration::from_millis(10);
/// Every system raises this tick to its minimum, and warns of it.
const TOO_SHORT_TICK: Duration = Duration::from_nanos(1);
/// How long `close` waits for a tick that does not end.
const SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(100);
/// A tick that ends does so long before this.
const LIMIT: Duration = Duration::from_secs(10);
/// The class of what the system writes to its own log.
pub(crate) const SYSTEM_CLASS: i32 = 0;
/// The source of what the default dispatcher reports.
pub(crate) const DISPATCHER: &str = "org.apache.pekko.dispatch.Dispatcher";
/// The class of what the default dispatcher reports.
pub(crate) const DISPATCHER_CLASS: i32 = 3;
/// The source of the coordinated shutdown of [`SYSTEM`], which has a log of its own
/// (`CoordinatedShutdown.scala:393`, `event/Logging.scala:361-364`).
const COORDINATED_SHUTDOWN: &str = "CoordinatedShutdown(fraktor://SystemLog)";
/// No task with this delay is due before the scheduler closes.
const NOT_BEFORE_CLOSE: Duration = Duration::from_secs(3600);

/// The levels that the filter of the user lets pass. It refuses the debug level.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Allowed {
  pub(crate) errors: bool,
  pub(crate) warnings: bool,
  pub(crate) infos: bool,
}

/// An event that came to the event stream.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LogLine {
  pub(crate) level: LogLevel,
  pub(crate) source: String,
  pub(crate) class: i32,
  pub(crate) message: String,
  pub(crate) cause: Option<(String, Option<String>)>,
}

impl LogLine {
  fn of(event: &dyn LogEvent) -> Self {
    Self {
      level: event.level(),
      source: event.log_source().to_owned(),
      class: event.log_class(),
      message: event.message().unwrap_or_default().to_owned(),
      cause: event.cause_name().map(|name| (name.to_owned(), event.cause_message().map(str::to_owned))),
    }
  }
}

/// What the filter was asked. A source that is no actor has no class there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Question {
  pub(crate) level: LogLevel,
  pub(crate) source: String,
  pub(crate) class: Option<ActorLogClass>,
}

/// The filter of the user. It notes each question.
struct NotingFilter {
  allowed: Allowed,
  asked: Arc<Mutex<Vec<Question>>>,
}

impl NotingFilter {
  fn answer(&self, level: LogLevel, class: Option<ActorLogClass>, source: &str, is_allowed: bool) -> bool {
    self.asked.lock().expect("questions").push(Question { level, source: source.to_owned(), class });
    is_allowed
  }
}

impl LoggingFilter for NotingFilter {
  fn is_error_enabled(&self, log_class: Option<ActorLogClass>, log_source: &str) -> bool {
    self.answer(LogLevel::Error, log_class, log_source, self.allowed.errors)
  }

  fn is_warning_enabled(&self, log_class: Option<ActorLogClass>, log_source: &str) -> bool {
    self.answer(LogLevel::Warning, log_class, log_source, self.allowed.warnings)
  }

  fn is_info_enabled(&self, log_class: Option<ActorLogClass>, log_source: &str) -> bool {
    self.answer(LogLevel::Info, log_class, log_source, self.allowed.infos)
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    false
  }
}

/// Starts real threads, until the scheduler shall get no new one.
#[derive(Default)]
struct Threads {
  refuses_the_scheduler: AtomicBool,
  /// How many threads of the scheduler have ended, and so logged what ended them.
  ended: Arc<AtomicUsize>,
}

impl ThreadSpawner for Threads {
  fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    if !name.contains("-scheduler-") {
      return StdThreadSpawner.spawn(name, task);
    }
    if self.refuses_the_scheduler.load(Ordering::SeqCst) {
      return Err(NoThread::new("no thread is left".into()));
    }
    let ended = Arc::clone(&self.ended);
    StdThreadSpawner.spawn(
      name,
      Box::new(move || {
        task();
        ended.fetch_add(1, Ordering::SeqCst);
      }),
    )
  }
}

/// Panics when the receive timeout is looked at, which Pekko does outside the `try` of
/// the actor (`ActorCell.scala:568-585`).
struct Timeless;

impl MessageEnvelope for Timeless {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<String>()
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    panic!("no receive timeout type")
  }
}

/// Has a receive timeout, so the kernel looks at it for each message.
struct Waiting;

impl Actor for Waiting {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(NOT_BEFORE_CLOSE));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Runs a task inline, and fails when it reports a failure. So a failing task takes the
/// thread of the scheduler with it.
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

/// A real system with a scheduler on a thread of its own.
pub(crate) struct SystemLog {
  /// Dropped before `observer`, which owns the subscriber.
  system: ActorSystem,
  observer: ActorSystem,
  waiting: ActorRef,
  factor: TestTimeFactor,
  threads: Arc<Threads>,
  lines: Arc<Mutex<Vec<LogLine>>>,
  asked: Arc<Mutex<Vec<Question>>>,
}

impl SystemLog {
  /// Starts a system whose filter lets `allowed` pass. Its scheduler warns of the
  /// configured tick when `is_tick_raised`.
  pub(crate) fn start(allowed: Allowed, is_tick_raised: bool) -> Self {
    let factor = TestTimeFactor::from_env();
    let mut observer = ActorSystem::new("SystemLogObserver", Arc::new(ChannelBoundary::new()));
    let lines = Arc::<Mutex<Vec<LogLine>>>::default();
    let seen = Arc::clone(&lines);
    let listener = observer.function_ref("system-log", move |_sender, message| {
      let error = message.downcast_ref::<Error>().map(|event| LogLine::of(event));
      let warning = message.downcast_ref::<Warning>().map(|event| LogLine::of(event));
      let info = message.downcast_ref::<Info>().map(|event| LogLine::of(event));
      seen.lock().expect("lines").extend(error.or(warning).or(info));
    });
    let asked = Arc::<Mutex<Vec<Question>>>::default();
    let questions = Arc::clone(&asked);
    let filter = LoggingFilterSetup::new(move |stream| {
      for class in [EventClass::of::<Error>(), EventClass::of::<Warning>(), EventClass::of::<Info>()] {
        stream.subscribe(Some(listener.clone()), class);
      }
      Arc::new(NotingFilter { allowed, asked: Arc::clone(&questions) })
    });
    let settings = SchedulerSettings::new(if is_tick_raised { TOO_SHORT_TICK } else { TICK })
      .with_error_on_tick_duration_verification_failed(false)
      .with_shutdown_timeout(factor.dilated(SHUTDOWN_TIMEOUT));
    let threads = Arc::<Threads>::default();
    let spawner = Arc::clone(&threads) as Arc<dyn ThreadSpawner>;
    let boundary = Arc::new(SpawnerBoundary::new(ChannelBoundary::new(), spawner, None));
    // A panic that ends the system shows in this process instead of ending it.
    let fatal = FatalErrorSettings::new(false);
    let setup = ActorSystemSetup::empty().with_setup(settings).with_setup(filter).with_setup(fatal);
    let mut system = ActorSystem::with_setup(SYSTEM, boundary, setup);
    let waiting = system.actor_of(Props::new(|| Waiting));
    system.run_until_idle();
    Self { system, observer, waiting, factor, threads, lines, asked }
  }

  /// The source of what the system writes to its own log (`ActorSystem.scala:992-994`).
  pub(crate) fn source() -> String {
    format!("org.apache.pekko.actor.ActorSystemImpl({SYSTEM})")
  }

  /// Returns what was published since the last call, without the lines of the coordinated
  /// shutdown.
  pub(crate) fn take_lines(&self) -> Vec<LogLine> {
    let mut lines = mem::take(&mut *self.lines.lock().expect("lines"));
    lines.retain(|line| line.source != COORDINATED_SHUTDOWN);
    lines
  }

  /// Returns what the filter was asked since the last call, without the questions of the
  /// coordinated shutdown.
  pub(crate) fn take_asked(&self) -> Vec<Question> {
    let mut asked = mem::take(&mut *self.asked.lock().expect("questions"));
    asked.retain(|question| question.source != COORDINATED_SHUTDOWN);
    asked
  }

  /// Lets a run of an actor fail where no supervisor answers for it.
  pub(crate) fn fail_a_run(&mut self) {
    self.waiting.tell(Message::from_envelope(Timeless), self.waiting.no_sender());
    self.system.run_until_idle();
  }

  /// Lets the thread of the scheduler fail, and waits until it has ended and a new one
  /// runs a task.
  pub(crate) fn fail_the_thread(&self) {
    let ended = self.threads.ended.load(Ordering::SeqCst);
    self.book_the_failure();
    let (ran, runs) = mpsc::channel();
    let ran = Mutex::new(ran);
    let probe = FnSchedulerTask::new(move || ran.lock().expect("probe").send(()).expect("the test waits"));
    // A few ticks later, so that the failure comes first.
    let booked = self.system.scheduler().schedule_once(TICK * 5, Arc::new(probe), Arc::new(InlineTaskExecutor::new()));
    booked.expect("the scheduler is open");
    runs.recv_timeout(self.factor.dilated(LIMIT)).expect("a new thread runs the task");
    self.wait_for_the_end_after(ended);
  }

  /// Lets the thread of the scheduler fail while no new one can start, and waits until it
  /// has ended.
  pub(crate) fn fail_the_last_thread(&self) {
    let ended = self.threads.ended.load(Ordering::SeqCst);
    self.threads.refuses_the_scheduler.store(true, Ordering::SeqCst);
    self.book_the_failure();
    self.wait_for_the_end_after(ended);
    let task = Arc::new(FnSchedulerTask::new(|| {}));
    let booked = self.system.scheduler().schedule_once(NOT_BEFORE_CLOSE, task, Arc::new(InlineTaskExecutor::new()));
    assert!(matches!(booked, Err(ScheduleError::SchedulerShutDown(_))), "the scheduler goes on without a thread");
  }

  fn wait_for_the_end_after(&self, ended: usize) {
    let deadline = Instant::now() + self.factor.dilated(LIMIT);
    while self.threads.ended.load(Ordering::SeqCst) == ended {
      assert!(Instant::now() < deadline, "the thread that failed goes on");
      thread::sleep(self.factor.dilated(Duration::from_millis(1)));
    }
  }

  fn book_the_failure(&self) {
    let task = Arc::new(FnSchedulerTask::new(|| panic!("the task failed")));
    let booked = self.system.scheduler().schedule_once(TICK, task, Arc::new(FailingReports));
    booked.expect("the scheduler is open");
  }

  /// Ends the system. The task that its scheduler runs on close fails.
  pub(crate) fn end_with_a_failing_task(&mut self) {
    let task = Arc::new(FnSchedulerTask::run_on_close(|| panic!("the task failed on close")));
    let booked = self.system.scheduler().schedule_once(NOT_BEFORE_CLOSE, task, Arc::new(InlineTaskExecutor::new()));
    booked.expect("the scheduler is open");
    self.system.terminate_and_run();
  }

  /// Ends the system while a task holds the thread of its scheduler for longer than
  /// `close` waits.
  pub(crate) fn end_with_a_task_that_runs_on(&mut self) {
    let (started, starts) = mpsc::channel();
    let (release, released) = mpsc::channel::<()>();
    let (started, released) = (Mutex::new(started), Mutex::new(released));
    let limit = self.factor.dilated(LIMIT);
    let task = FnSchedulerTask::new(move || {
      started.lock().expect("start").send(()).expect("the test waits");
      released.lock().expect("release").recv_timeout(limit).unwrap_or_default();
    });
    let booked = self.system.scheduler().schedule_once(TICK, Arc::new(task), Arc::new(InlineTaskExecutor::new()));
    booked.expect("the scheduler is open");
    starts.recv_timeout(limit).expect("the thread runs the task");
    self.system.terminate_and_run();
    release.send(()).expect("the task waits");
  }

  /// Ends the system.
  pub(crate) fn end(&mut self) {
    self.system.terminate_and_run();
  }
}

impl Drop for SystemLog {
  fn drop(&mut self) {
    self.system.terminate_and_run();
    self.observer.terminate_and_run();
  }
}
