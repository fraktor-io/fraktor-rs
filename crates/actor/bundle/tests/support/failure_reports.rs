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

//! Failures whose `Drop` panics, reported to a log handler that panics as well (#3960).

use std::any::{Any, TypeId};
use std::error::Error as StdError;
use std::fmt;
use std::panic::{catch_unwind, panic_any, resume_unwind, AssertUnwindSafe};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{mpsc, Arc, Mutex};
use std::thread::{self, JoinHandle, ThreadId};
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::filter::{LoggingFilter, LoggingFilterSetup};
use fraktor_actor_kernel::kernel::actor::logging::{
  ActorLogClass, Error, EventSink, LogClass, LogEvent, LogLevel, LogPublisher, LoggerSpec, LoggersSetup, Warning,
};
use fraktor_actor_kernel::kernel::actor::receive_timeout::ReceiveTimeoutSetting;
use fraktor_actor_kernel::kernel::actor::scheduler::{FnSchedulerTask, InlineTaskExecutor, Scheduler, TaskExecutor};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::{Message, MessageEnvelope};
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use serde::Deserialize;

use super::SpawnerBoundary;

/// What every handler panics with.
const HANDLER_PANIC: &str = "expected panic of a log handler";
/// What the drop of a failure panics with.
const DROP_PANIC: &str = "expected panic of the drop of a failure";
/// How many messages a run of the dispatcher takes.
const THROUGHPUT: u32 = 5;
/// The type that a reporter is told.
const FAULT: &str = "Fault";
/// A delay that no test waits for: the tasks with it run as their scheduler closes.
const NEVER: Duration = Duration::from_secs(3600);

/// Who reports the failure.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Reporter {
  /// The execution context of the system, for a task that has panicked.
  DispatcherTask,
  /// The same, for a failure that its caller hands over.
  DispatcherFailure,
  /// The same, for the failure of a task that its caller hands over.
  DispatcherTaskFailure,
  /// The default task executor of the system, for a failure that its caller hands over.
  ExecutorFailure,
  /// The same, for the failure of a task that its caller hands over.
  ExecutorTaskFailure,
  /// A thread of the system whose task has panicked.
  ThreadOfSystem,
  /// The scheduler of an extension, for a task that has panicked as the scheduler closes.
  ExtensionScheduler,
  /// The scheduler of the system, for the same.
  SystemScheduler,
  /// The same, while another task waits that drops a failure as well.
  BusyScheduler,
  /// The same, for a task that keeps a value whose drop fails like that of the failure.
  SchedulerOfLoudTask,
  /// A publisher that logs an error of the user.
  PublishedError,
  /// A publisher that logs a warning about an error of the user.
  PublishedWarning,
  /// A dispatcher whose executor refuses a mailbox twice and says why.
  RefusedMailbox,
  /// The same, for a mailbox that still has messages at the end of a run.
  RefusedRun,
  /// An executor of the user that only prints texts, as the default of its trait asks it to.
  OwnExecutor,
  /// The executor on the stack of the caller, which writes to the standard error.
  InlineExecutor,
  /// The end of the system, for the executor of a dispatcher that has panicked as it shuts down.
  TerminatedSystem,
  /// The event stream itself, for an event of the user.
  EventStream,
  /// An actor whose last hook has failed.
  StoppedActor,
  /// A run of an actor that has failed where no supervisor answers for it.
  UncaughtRun,
  /// An actor whose hook before a restart has failed.
  RestartedActor,
}

/// Which part of the log panics, or refuses the event.
#[derive(Clone, Copy, Debug, Deserialize, Eq, Ord, PartialEq, PartialOrd)]
#[serde(tag = "tag")]
pub(crate) enum Handler {
  Quiet,
  Sink,
  Subscriber,
  Filter,
  /// The filter lets no error and no warning pass.
  Refusal,
}

/// Which panic has reached the catcher around the reporter.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag")]
pub(crate) enum Raised {
  NoPanic,
  ByHandler,
  ByDrop,
  /// The process has ended.
  Aborted,
}

impl Raised {
  fn of(outcome: thread::Result<()>) -> Self {
    let Err(payload) = outcome else {
      return Self::NoPanic;
    };
    match payload.downcast_ref::<&'static str>().copied() {
      | Some(HANDLER_PANIC) => Self::ByHandler,
      | Some(DROP_PANIC) => Self::ByDrop,
      | other => panic!("an unexpected panic: {other:?}"),
    }
  }
}

/// The three places of the user where an event passes, one of which may panic once.
struct Log {
  panics: Handler,
  has_panicked: AtomicBool,
  armed: AtomicBool,
  sunk: AtomicUsize,
  received: AtomicUsize,
  dropped: Arc<AtomicUsize>,
  other_dropped: Arc<AtomicUsize>,
  gone_early: AtomicBool,
  is_asked: AtomicBool,
}

impl Log {
  fn new(panics: Handler) -> Self {
    Self {
      panics,
      has_panicked: AtomicBool::new(false),
      armed: AtomicBool::new(false),
      sunk: AtomicUsize::new(0),
      received: AtomicUsize::new(0),
      dropped: Arc::new(AtomicUsize::new(0)),
      other_dropped: Arc::new(AtomicUsize::new(0)),
      gone_early: AtomicBool::new(false),
      is_asked: AtomicBool::new(false),
    }
  }

  /// Counts an event in `place`. What comes before the failure, such as the one that an actor
  /// restarts for, is none of its report.
  fn count(&self, place: &AtomicUsize) {
    if self.armed.load(Ordering::SeqCst) {
      place.fetch_add(1, Ordering::SeqCst);
    }
  }

  /// Only the first place looks at the failure: a refused mailbox makes two reports.
  fn pass(&self, place: Handler) {
    if !self.armed.load(Ordering::SeqCst) {
      return;
    }
    if !self.is_asked.swap(true, Ordering::SeqCst) {
      self.gone_early.store(self.dropped.load(Ordering::SeqCst) > 0, Ordering::SeqCst);
    }
    if self.panics == place && !self.has_panicked.swap(true, Ordering::SeqCst) {
      panic_any(HANDLER_PANIC);
    }
  }
}

impl EventSink for Log {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() <= LogLevel::Warning && event.has_throwable() {
      self.count(&self.sunk);
      self.pass(Handler::Sink);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

struct Asked(Arc<Log>);

impl LoggingFilter for Asked {
  fn is_error_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    self.0.pass(Handler::Filter);
    self.0.panics != Handler::Refusal
  }

  fn is_warning_enabled(&self, log_class: Option<ActorLogClass>, log_source: &str) -> bool {
    self.is_error_enabled(log_class, log_source)
  }

  fn is_info_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    false
  }

  fn is_debug_enabled(&self, _log_class: Option<ActorLogClass>, _log_source: &str) -> bool {
    false
  }
}

/// The failure of a user.
struct Fault {
  panics: bool,
  dropped: Arc<AtomicUsize>,
}

impl Drop for Fault {
  fn drop(&mut self) {
    self.dropped.fetch_add(1, Ordering::SeqCst);
    if self.panics {
      panic_any(DROP_PANIC);
    }
  }
}

impl StdError for Fault {}

impl fmt::Debug for Fault {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("the failure of a user")
  }
}

impl fmt::Display for Fault {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    fmt::Debug::fmt(self, f)
  }
}

/// What the executor says about the next tasks of one thread, the last one first. The runs that the
/// start of the system has left on other threads may still hand tasks over.
struct Refusals {
  sender: ThreadId,
  causes: Vec<Option<Fault>>,
}

/// Starts the threads of the system and of its default dispatcher, and keeps their handles.
#[derive(Clone, Default)]
struct Threads {
  /// The threads that the thread factory of the system has started.
  started: Arc<Mutex<Vec<JoinHandle<()>>>>,
  /// One thread for each task of the default dispatcher.
  tasks: Arc<Mutex<Vec<JoinHandle<()>>>>,
  /// The tasks that the executor refuses next, with what it says about them.
  refusals: Arc<Mutex<Option<Refusals>>>,
  /// What the shutdown of the executor panics with.
  last: Arc<Mutex<Option<Fault>>>,
}

impl Threads {
  /// Waits for the thread that started last. The panic that left it goes on here: the standard
  /// library catches it for every thread.
  fn join_started(&self) {
    let last = self.started.lock().expect("no panic holds the threads").pop();
    last.expect("a thread has started").join().unwrap_or_else(|payload| resume_unwind(payload));
  }

  /// Waits for every task, and for those that they start.
  fn join_tasks(&self) {
    loop {
      let last = self.tasks.lock().expect("no panic holds the threads").pop();
      let Some(last) = last else { return };
      last.join().unwrap_or_else(|payload| resume_unwind(payload));
    }
  }

  /// Refuses the next task of `sender` twice, the second time with `cause`.
  fn refuse_twice(&self, sender: ThreadId, cause: Fault) {
    let refusals = Refusals { sender, causes: vec![Some(cause), None] };
    *self.refusals.lock().expect("no panic holds the refusals") = Some(refusals);
  }

  fn next_refusal(&self) -> Option<Option<Fault>> {
    let mut refusals = self.refusals.lock().expect("no panic holds the refusals");
    refusals.as_mut().filter(|refusals| refusals.sender == thread::current().id())?.causes.pop()
  }
}

impl ThreadSpawner for Threads {
  fn spawn(&self, _name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    self.started.lock().expect("no panic holds the threads").push(thread::spawn(task));
    Ok(())
  }
}

impl DispatcherExecutor for Threads {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if let Some(cause) = self.next_refusal() {
      let refusal = RejectedExecution::new(task);
      return Err(ExecutionFailure::Rejected(match cause {
        | Some(cause) => refusal.with_cause(Box::new(cause)),
        | None => refusal,
      }));
    }
    // The thread runs only while the list is held, so whoever hears of it finds it in the list.
    let mut tasks = self.tasks.lock().expect("no panic holds the threads");
    tasks.push(thread::spawn(move || task.run()));
    Ok(())
  }

  fn shutdown(&self) {
    let last = self.last.lock().expect("no panic holds the failure").take();
    if let Some(fault) = last {
      panic_any(fault);
    }
  }
}

impl DispatcherExecutorFactory for Threads {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Prints to the log, and takes no cause.
struct OwnExecutor(Arc<Log>);

impl TaskExecutor for OwnExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    task();
    Ok(())
  }

  fn report_failure(&self, _message: Option<&str>) {
    self.0.sunk.fetch_add(1, Ordering::SeqCst);
    self.0.pass(Handler::Sink);
  }
}

/// An actor that tells of the thread of each message, waits when the message says so, and whose last hook may fail.
struct Idle {
  fault: Option<Fault>,
  handled: mpsc::Sender<ThreadId>,
}

/// Keeps the actor in its run until the other side is gone.
struct Wait(Mutex<mpsc::Receiver<()>>);

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.handled.send(thread::current().id()).expect("the test listens");
    if let Some(Wait(released)) = message.downcast_ref::<Wait>() {
      released.lock().expect("one reader").recv().expect_err("nobody sends");
    }
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    match self.fault.take() {
      | Some(fault) => panic_any(fault),
      | None => Ok(()),
    }
  }
}

/// Has a receive timeout, so the kernel looks at it for each message.
struct Waiting;

impl Actor for Waiting {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.set_receive_timeout(ReceiveTimeoutSetting::Finite(NEVER));
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

/// Fails when the receive timeout is looked at, which Pekko does outside the `try` of the actor
/// (`ActorCell.scala:568-585`).
struct Timeless(Mutex<Option<Fault>>);

impl MessageEnvelope for Timeless {
  type Message = String;

  fn message_type_id(&self) -> TypeId {
    TypeId::of::<String>()
  }

  fn receive_timeout_type_id(&self) -> TypeId {
    panic_any(self.0.lock().expect("one reader").take().expect("one failure"))
  }
}

/// An actor that fails for its first message, and then in the hook before its restart.
struct Restarting {
  fault: Option<Fault>,
  log: Arc<Log>,
}

impl Actor for Restarting {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Err(ActorError::message("expected failure of a message"))
  }

  fn pre_restart(
    &mut self,
    _context: &mut ActorContext<'_>,
    _reason: &FailureCause,
    _message: Option<&Message>,
  ) -> Result<(), ActorError> {
    let fault = self.fault.take().expect("the actor restarts once");
    self.log.armed.store(true, Ordering::SeqCst);
    panic_any(fault)
  }
}

/// What a report has shown.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Shown {
  /// How many events the sink has received.
  pub(crate) sunk: usize,
  /// How many events the subscriber has received.
  pub(crate) received: usize,
  /// How often the failure is gone.
  pub(crate) dropped: usize,
  /// How often the other value of a scheduler is gone: the failure of the task that waits, or what
  /// the failed task keeps.
  pub(crate) other_dropped: usize,
  /// Whether it was gone before the log heard of it.
  pub(crate) gone_early: bool,
  /// Which panic has reached the catcher.
  pub(crate) raised: Raised,
}

impl Shown {
  pub(crate) const NOTHING: Self =
    Self { sunk: 0, received: 0, dropped: 0, other_dropped: 0, gone_early: false, raised: Raised::NoPanic };
}

/// The line in which a child process tells its parent what [`Shown::parse`] reads.
impl fmt::Display for Shown {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    let Self { sunk, received, dropped, other_dropped, gone_early, raised } = self;
    write!(f, "{sunk} {received} {dropped} {other_dropped} {gone_early} {raised:?}")
  }
}

impl Shown {
  pub(crate) fn parse(line: &str) -> Self {
    let words: Vec<_> = line.split_whitespace().collect();
    let [sunk, received, dropped, other_dropped, gone_early, raised] = words[..] else {
      panic!("not a report: {line}");
    };
    let count = |word: &str| word.parse().expect("a count");
    let raised =
      [Raised::NoPanic, Raised::ByHandler, Raised::ByDrop].into_iter().find(|of| format!("{of:?}") == raised);
    Self {
      sunk: count(sunk),
      received: count(received),
      dropped: count(dropped),
      other_dropped: count(other_dropped),
      gone_early: gone_early.parse().expect("yes or no"),
      raised: raised.expect("a panic, or none"),
    }
  }
}

/// Lets `reporter` report one failure, whose drop panics when `drop_panics` says so, to a log
/// where `handler` panics. No actor listens, so nobody but the reporter holds the failure.
pub(crate) fn report(reporter: Reporter, handler: Handler, drop_panics: bool) -> Shown {
  let log = Arc::new(Log::new(handler));
  let threads = Threads::default();
  let mut system = start(&log, &threads, reporter);
  let fault = Fault { panics: drop_panics, dropped: Arc::clone(&log.dropped) };
  let outcome = catch_unwind(AssertUnwindSafe(|| hand_over(&mut system, &log, &threads, reporter, fault)));
  log.armed.store(false, Ordering::SeqCst);
  Shown {
    sunk: log.sunk.load(Ordering::SeqCst),
    received: log.received.load(Ordering::SeqCst),
    dropped: log.dropped.load(Ordering::SeqCst),
    other_dropped: log.other_dropped.load(Ordering::SeqCst),
    gone_early: log.gone_early.load(Ordering::SeqCst),
    raised: Raised::of(outcome),
  }
}

fn start(log: &Arc<Log>, threads: &Threads, reporter: Reporter) -> ActorSystem {
  let filter = Arc::clone(log);
  let setup = ActorSystemSetup::empty()
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(LoggingFilterSetup::new(move |_| Arc::new(Asked(Arc::clone(&filter)))))
    .with_setup(SchedulerSettings::new(Duration::from_millis(100)));
  let has_own_executor = matches!(
    reporter,
    Reporter::DispatcherTask | Reporter::RefusedMailbox | Reporter::RefusedRun | Reporter::TerminatedSystem
  );
  let setup = if has_own_executor {
    let threads = Arc::new(threads.clone());
    setup.with_setup(std_dispatcher_prerequisites()).with_setup(Dispatchers::with_defaults().with_executor(
      DEFAULT_DISPATCHER_ID,
      threads,
      Throughput::new(THROUGHPUT),
    ))
  } else {
    setup
  };
  let boundary = SpawnerBoundary::new(ChannelBoundary::new(), Arc::new(threads.clone()), None);
  let mut system = ActorSystem::with_setup("FailureReports", Arc::new(boundary), setup);
  system.set_event_sink(Arc::clone(log) as Arc<dyn EventSink>);
  let received = Arc::clone(log);
  let subscriber = system.function_ref("subscriber", move |_: Option<&ActorRef>, message: Message| {
    let is_error = message.downcast_ref::<Error>().is_some_and(LogEvent::has_throwable);
    if is_error || message.is::<Warning>() || message.is::<Fault>() {
      received.count(&received.received);
      received.pass(Handler::Subscriber);
    }
  });
  for class in [EventClass::of::<Error>(), EventClass::of::<Warning>(), EventClass::of::<Fault>()] {
    assert!(system.event_stream().subscribe(Some(subscriber.clone()), class), "it is a new subscription");
  }
  system
}

/// Brings `fault` to `reporter` as a panic of the user, or as the error that it logs.
fn hand_over(system: &mut ActorSystem, log: &Arc<Log>, threads: &Threads, reporter: Reporter, fault: Fault) {
  let publisher =
    LogPublisher::with_filter(&system.event_stream(), "publisher", LogClass::ACTOR, Arc::new(Asked(Arc::clone(log))));
  let arm = || log.armed.store(true, Ordering::SeqCst);
  match reporter {
    | Reporter::DispatcherTask => {
      arm();
      system.execution_context().execute(Box::new(move || panic_any(fault))).expect("the dispatcher runs");
      threads.join_tasks();
    },
    | Reporter::DispatcherFailure => {
      arm();
      system.execution_context().report_failure_with_cause(None, FAULT, Some(Box::new(fault)));
    },
    | Reporter::DispatcherTaskFailure => {
      arm();
      system.execution_context().report_task_failure(None, FAULT, Some(Box::new(fault)));
    },
    | Reporter::ExecutorFailure => {
      arm();
      system.default_task_executor().report_failure_with_cause(None, FAULT, Some(Box::new(fault)));
    },
    | Reporter::ExecutorTaskFailure => {
      arm();
      system.default_task_executor().report_task_failure(None, FAULT, Some(Box::new(fault)));
    },
    | Reporter::ThreadOfSystem => {
      arm();
      system.thread_factory().new_thread(Box::new(move || panic_any(fault))).start().expect("the thread starts");
      threads.join_started();
    },
    | Reporter::ExtensionScheduler => {
      let settings = SchedulerSettings::new(Duration::from_millis(10));
      let scheduler = system.downgrade().start_extension_scheduler(settings, "extension", publisher);
      let scheduler = scheduler.expect("it starts");
      assert!(scheduler.is_dedicated(), "the system ticks too seldom");
      run_on_close(&scheduler, fault, None);
      arm();
      scheduler.close().expect("no tick is in progress");
    },
    | Reporter::SystemScheduler | Reporter::BusyScheduler | Reporter::SchedulerOfLoudTask => {
      let scheduler = system.scheduler();
      let another = || Fault { panics: fault.panics, dropped: Arc::clone(&log.other_dropped) };
      let waiting = (reporter == Reporter::BusyScheduler).then(another);
      let kept = (reporter == Reporter::SchedulerOfLoudTask).then(another);
      run_on_close(&*scheduler, fault, kept);
      if let Some(waiting) = waiting {
        run_on_close(&*scheduler, waiting, None);
      }
      arm();
      scheduler.close().expect("no tick is in progress");
    },
    | Reporter::PublishedError => {
      arm();
      publisher.error::<_, &str>(Arc::new(fault), "a failure", &[]);
    },
    | Reporter::PublishedWarning => {
      arm();
      publisher.warning_with_cause::<_, &str>(fault, "a failure", &[]);
    },
    | Reporter::RefusedMailbox => {
      let (handled, runs) = mpsc::channel();
      let actor = system.actor_of(Props::new(move || Idle { fault: None, handled: handled.clone() }));
      actor.tell((), actor.no_sender());
      runs.recv().expect("the actor runs");
      threads.join_tasks();
      threads.refuse_twice(thread::current().id(), fault);
      arm();
      actor.tell((), actor.no_sender());
    },
    | Reporter::RefusedRun => {
      let (handled, runs) = mpsc::channel();
      let actor = system.actor_of(Props::new(move || Idle { fault: None, handled: handled.clone() }));
      let (release, released) = mpsc::channel();
      actor.tell(Wait(Mutex::new(released)), actor.no_sender());
      let runner = runs.recv().expect("the actor runs");
      (0..THROUGHPUT).for_each(|_| actor.tell((), actor.no_sender()));
      threads.refuse_twice(runner, fault);
      arm();
      drop(release);
      threads.join_tasks();
    },
    | Reporter::OwnExecutor => {
      let executor: Arc<dyn TaskExecutor> = Arc::new(OwnExecutor(Arc::clone(log)));
      arm();
      executor.report_failure_with_cause(None, FAULT, Some(Box::new(fault)));
    },
    | Reporter::InlineExecutor => {
      arm();
      InlineTaskExecutor::new().report_failure_with_cause(None, FAULT, Some(Box::new(fault)));
    },
    | Reporter::TerminatedSystem => {
      *threads.last.lock().expect("no panic holds the failure") = Some(fault);
      arm();
      system.terminate_and_run();
    },
    | Reporter::EventStream => {
      let stream = system.event_stream();
      arm();
      stream.publish(fault);
    },
    | Reporter::StoppedActor => {
      let fault = Mutex::new(Some(fault));
      let (handled, _runs) = mpsc::channel();
      let actor = system.actor_of(Props::new(move || {
        let fault = fault.lock().expect("one start").take();
        Idle { fault, handled: handled.clone() }
      }));
      system.run_until_idle();
      arm();
      system.stop(&actor);
      system.run_until_idle();
    },
    | Reporter::UncaughtRun => {
      let actor = system.actor_of(Props::new(|| Waiting));
      system.run_until_idle();
      arm();
      actor.tell(Message::from_envelope(Timeless(Mutex::new(Some(fault)))), actor.no_sender());
      system.run_until_idle();
    },
    | Reporter::RestartedActor => {
      let (fault, log) = (Mutex::new(Some(fault)), Arc::clone(log));
      let actor = system.actor_of(Props::new(move || {
        let fault = fault.lock().expect("no panic holds it").take();
        Restarting { fault, log: Arc::clone(&log) }
      }));
      actor.tell((), actor.no_sender());
      system.run_until_idle();
    },
  }
}

/// Gives `scheduler` a task that keeps `kept` and fails with `fault` as the scheduler closes.
fn run_on_close(scheduler: &dyn Scheduler, fault: Fault, kept: Option<Fault>) {
  let fault = Mutex::new(Some(fault));
  let task = move || {
    let _kept = &kept;
    panic_any(fault.lock().expect("one reader").take().expect("one failure"))
  };
  let task = Arc::new(FnSchedulerTask::run_on_close(task));
  scheduler.schedule_once(NEVER, task, Arc::new(InlineTaskExecutor::new())).expect("it is open");
}
