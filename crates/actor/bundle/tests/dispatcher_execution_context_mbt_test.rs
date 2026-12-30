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

//! Replays `crates/actor/kernel/specs/interface/dispatcher_execution_context_contract.qnt` walks
//! against a real [`ActorSystem`] and its [`ActorSystem::execution_context`]
//! via `quint-connect` (#1913, #2595).

use core::result;
use std::{
  any::{self, Any, TypeId},
  cell::RefCell,
  collections::BTreeSet,
  env, io, iter, mem,
  num::NonZeroUsize,
  panic::{self, AssertUnwindSafe},
  rc::Rc,
  sync::{
    atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread::{self, ThreadId},
  time::{Duration, Instant},
};

#[cfg(feature = "tokio")]
use fraktor_actor::adaptor;
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::ActorSystem,
    logging::{Error, EventSink, LogEvent, LogLevel, LoggerSpec, LoggersSetup},
    scheduler::{FnSchedulerTask, SchedulerTask, TaskExecutor},
    setup::{ActorSystemSetup, ClockSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  event::EventClass,
  execution_context::SerializedSuspendableExecutionContext,
  executor::ShardBoundary,
  message::{Envelope, Message},
  pattern::circuit_breaker::{config::CircuitBreakerSettings, CircuitBreaker},
};
use fraktor_actor_port::{
  scheduler::TickOutcome, thread::NoThread, Clock, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure,
  RejectedExecution, Runnable,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result, State, Step,
};
use serde::Deserialize;
#[cfg(feature = "tokio")]
use tokio::{runtime::Builder, time::timeout};

const SPEC: &str = "../kernel/specs/interface/dispatcher_execution_context_contract.qnt";
const SEED: &str = "0x2595";
const SAMPLES: usize = 40;
const STEPS: usize = 8;
const WAIT: Duration = Duration::from_secs(5);
const DISPATCHER_SOURCE: &str = "org.apache.pekko.dispatch.Dispatcher";
const TASK_INVOCATION_SOURCE: &str = "TaskInvocation";

struct ManualClock {
  nanos: AtomicU64,
}

impl ManualClock {
  fn new(initial: Duration) -> Self {
    Self { nanos: AtomicU64::new(initial.as_nanos() as u64) }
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

fn drain_scheduler_ticks(system: &ActorSystem) {
  for _ in 0..10_000 {
    match system.advance_scheduler_tick() {
      | TickOutcome::Advanced => {},
      | TickOutcome::Sleep(_) | TickOutcome::Stopped => break,
    }
  }
}

/// How a task the replay hands to the execution context ends.
#[derive(Clone, Copy, PartialEq, Eq)]
enum TaskEnd {
  Return,
  Panic,
  PanicWithoutMessage,
}

/// A panic payload with no text, as a `Throwable` whose `getMessage` is
/// `null`.
struct NoText;

#[derive(Debug, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ModelState {
  executor_mode: String,
  shut_down: bool,
  caller_blocked: bool,
  caller_panicked: bool,
  last_log_source: String,
  last_log_message: String,
  last_log_message_missing: bool,
  last_log_has_cause: bool,
  last_log_cause_message: String,
  last_log_cause_message_missing: bool,
  last_ran_off_caller: bool,
  executors: i64,
  last_ran_on: i64,
  last_failure: String,
  kept_ran: i64,
  last_retired: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct Observed {
  executor_mode: String,
  shut_down: bool,
  caller_blocked: bool,
  caller_panicked: bool,
  last_log_source: String,
  last_log_message: String,
  last_log_message_missing: bool,
  last_log_has_cause: bool,
  last_log_cause_message: String,
  last_log_cause_message_missing: bool,
  last_ran_off_caller: bool,
  executors: i64,
  last_ran_on: i64,
  last_failure: String,
  kept_ran: i64,
  last_retired: bool,
}

impl From<&ModelState> for Observed {
  fn from(state: &ModelState) -> Self {
    Self {
      executor_mode: state.executor_mode.clone(),
      shut_down: state.shut_down,
      caller_blocked: state.caller_blocked,
      caller_panicked: state.caller_panicked,
      last_log_source: state.last_log_source.clone(),
      last_log_message: state.last_log_message.clone(),
      last_log_message_missing: state.last_log_message_missing,
      last_log_has_cause: state.last_log_has_cause,
      last_log_cause_message: state.last_log_cause_message.clone(),
      last_log_cause_message_missing: state.last_log_cause_message_missing,
      last_ran_off_caller: state.last_ran_off_caller,
      executors: state.executors,
      last_ran_on: state.last_ran_on,
      last_failure: state.last_failure.clone(),
      kept_ran: state.kept_ran,
      last_retired: state.last_retired,
    }
  }
}

struct InlineOnlyBoundary {
  inner: ChannelBoundary,
}

impl ShardBoundary for InlineOnlyBoundary {
  fn post(&self, envelope: Envelope) {
    self.inner.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.inner.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.inner.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.inner.has_pending()
  }

  fn close(&self) {
    self.inner.close();
  }

  fn monotonic_time(&self) -> Option<Duration> {
    self.inner.monotonic_time()
  }
}

/// A task that an executor has taken, until it ends or is dropped.
struct TakenTask(Arc<AtomicUsize>);

impl TakenTask {
  fn count(taken: &Arc<AtomicUsize>) -> Self {
    taken.fetch_add(1, Ordering::AcqRel);
    Self(Arc::clone(taken))
  }
}

impl Drop for TakenTask {
  fn drop(&mut self) {
    self.0.fetch_sub(1, Ordering::AcqRel);
  }
}

/// The threads that the executors of a walk do not get.
///
/// An executor without a thread keeps the task, as a pool with a core of 0 does. Its next thread runs
/// the kept tasks first. Up to the end of the system that is the thread of a task of the walk, so
/// that the guardians, which hand over tasks from threads of their own, do not bring it early.
#[derive(Default)]
struct ThreadShortage {
  armed: AtomicBool,
  kept_on: AtomicUsize,
  system_ends: AtomicBool,
}

/// Tells of each message that it handles.
struct Telling(mpsc::Sender<()>);

impl Actor for Telling {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> result::Result<(), ActorError> {
    self.0.send(()).unwrap_or(());
    Ok(())
  }
}

/// Makes executors that refuse while armed, each with an id of its own, and
/// keeps the id of the executor that took the last task.
///
/// The guardians start the actors of the system on threads of their own, also while a test arms the
/// refusals. With `refused_thread`, the refusals are only for the tasks that this thread hands over.
struct ArmableFactory {
  inner: ThreadPoolExecutorFactory,
  refusals: Arc<AtomicUsize>,
  refused_thread: Option<ThreadId>,
  made: AtomicUsize,
  accepted: Arc<AtomicUsize>,
  taken: Arc<AtomicUsize>,
  shortage: Arc<ThreadShortage>,
  shutdown_tx: Option<mpsc::Sender<usize>>,
}

struct ArmableExecutor {
  inner: Box<dyn DispatcherExecutor>,
  refusals: Arc<AtomicUsize>,
  refused_thread: Option<ThreadId>,
  id: usize,
  accepted: Arc<AtomicUsize>,
  taken: Arc<AtomicUsize>,
  shortage: Arc<ThreadShortage>,
  kept: Mutex<Vec<Runnable>>,
  shutdown_tx: Option<mpsc::Sender<usize>>,
}

impl ArmableFactory {
  fn wrap(&self, inner: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    let id = self.made.fetch_add(1, Ordering::AcqRel) + 1;
    Box::new(ArmableExecutor {
      inner,
      refusals: Arc::clone(&self.refusals),
      refused_thread: self.refused_thread,
      id,
      accepted: Arc::clone(&self.accepted),
      taken: Arc::clone(&self.taken),
      shortage: Arc::clone(&self.shortage),
      kept: Mutex::default(),
      shutdown_tx: self.shutdown_tx.clone(),
    })
  }
}

impl DispatcherExecutorFactory for ArmableFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.wrap(self.inner.create(name))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.wrap(self.inner.create_pinned(name))
  }
}

impl ArmableExecutor {
  /// Takes one of the armed refusals, if the task comes from a thread that they are for,
  /// and returns why the executor refuses.
  fn refuses_next(&self) -> Option<&'static str> {
    if !self.is_for_this_thread() {
      return None;
    }
    let armed = self.refusals.try_update(Ordering::AcqRel, Ordering::Acquire, |left| left.checked_sub(1)).ok()?;
    Some(if armed == 2 { "first refusal" } else { "second refusal" })
  }

  fn is_for_this_thread(&self) -> bool {
    self.refused_thread.is_none_or(|refused| refused == thread::current().id())
  }

  /// Whether the executor gets no thread for the next task.
  fn lacks_thread(&self) -> bool {
    self.is_for_this_thread() && self.shortage.armed.swap(false, Ordering::AcqRel)
  }

  /// The kept tasks that the thread of the next task runs first.
  fn kept_for_next_thread(&self) -> Vec<Runnable> {
    if self.is_for_this_thread() || self.shortage.system_ends.load(Ordering::Acquire) {
      mem::take(&mut *self.kept.lock().unwrap())
    } else {
      Vec::new()
    }
  }
}

impl DispatcherExecutor for ArmableExecutor {
  fn execute(&self, task: Runnable) -> result::Result<(), ExecutionFailure> {
    if let Some(reason) = self.refuses_next() {
      return Err(RejectedExecution::new(task).with_cause(reason.into()).into());
    }
    if self.lacks_thread() {
      self.kept.lock().unwrap().push(task);
      self.shortage.kept_on.store(self.id, Ordering::Release);
      return Err(NoThread::new("the walk has none".into()).into());
    }
    let counted = TakenTask::count(&self.taken);
    let kept = self.kept_for_next_thread();
    let taken = self.inner.execute(Runnable::new(move || {
      let _counted = counted;
      kept.into_iter().for_each(Runnable::run);
      task.run();
    }));
    if taken.is_ok() {
      self.accepted.store(self.id, Ordering::Release);
    }
    taken
  }

  fn shutdown(&self) {
    self.inner.shutdown();
    let never_run = mem::take(&mut *self.kept.lock().unwrap());
    drop(never_run);
    if let Some(tx) = &self.shutdown_tx {
      let _ = tx.send(self.id);
    }
  }
}

#[derive(Debug, Clone)]
struct LoggedError {
  source: String,
  message: Option<String>,
  cause_name: Option<String>,
  cause_message: Option<String>,
  cause_type_id: Option<TypeId>,
  refused_because: Option<String>,
}

/// The reason of the last refusal that the event stream has published.
type LastRefusal = Arc<Mutex<Option<String>>>;

/// Follows the event stream, which publishes an error before the sink gets it. Only
/// the event itself has the refusal.
fn follow_refusals(system: &mut ActorSystem) -> LastRefusal {
  let last = LastRefusal::default();
  let heard = Arc::clone(&last);
  let follower = system.function_ref("refusals", move |_, message| {
    let Some(error) = message.downcast_ref::<Error>() else { return };
    let reason = error.with_cause_ref(|refused: &RejectedExecution| refused.cause().map(ToString::to_string));
    *heard.lock().unwrap() = reason.expect("nobody else reads the cause").flatten();
  });
  assert!(system.event_stream().subscribe(Some(follower), EventClass::of::<Error>()), "the subscription is new");
  last
}

struct ErrorChannelSink {
  tx: mpsc::Sender<LoggedError>,
  refusals: LastRefusal,
}

impl EventSink for ErrorChannelSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      let _ = self.tx.send(LoggedError {
        source: event.log_source().to_string(),
        message: event.message().map(String::from),
        cause_name: event.cause_name().map(String::from),
        cause_message: event.cause_message().map(String::from),
        cause_type_id: event.cause_type_id(),
        refused_because: self.refusals.lock().unwrap().take(),
      });
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// `lastFailure` of the model.
const fn failure_name(result: &result::Result<(), ExecutionFailure>) -> &'static str {
  match result {
    | Ok(()) => "",
    | Err(ExecutionFailure::Rejected(_)) => "rejected",
    | Err(ExecutionFailure::NoThread(_)) => "no-thread",
  }
}

struct Harness {
  system: ActorSystem,
  actor: ActorRef,
  clock: Arc<ManualClock>,
  mode: String,
  refusals: Arc<AtomicUsize>,
  accepted: Arc<AtomicUsize>,
  taken: Arc<AtomicUsize>,
  shortage: Arc<ThreadShortage>,
  kept_ran: Arc<AtomicUsize>,
  ran_on: Vec<usize>,
  last_ran_on: i64,
  errors: mpsc::Receiver<LoggedError>,
  shutdowns: mpsc::Receiver<usize>,
  shut_down: bool,
  caller_blocked: bool,
  caller_panicked: bool,
  last_log_source: String,
  last_log_message: String,
  last_log_message_missing: bool,
  last_log_has_cause: bool,
  last_log_cause_message: String,
  last_log_cause_message_missing: bool,
  last_ran_off_caller: bool,
  last_failure: &'static str,
  last_retired: bool,
}

impl Harness {
  fn new(mode: &str) -> Self {
    let refusals = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::new(AtomicUsize::new(0));
    let taken = Arc::new(AtomicUsize::new(0));
    let shortage = Arc::new(ThreadShortage::default());
    let (shutdown_tx, shutdowns) = mpsc::channel();
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let clock_setup = ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>);
    let mut system = if mode == "inline" {
      ActorSystem::with_setup(
        "mbt-ec-inline",
        Arc::new(InlineOnlyBoundary { inner: ChannelBoundary::new() }),
        ActorSystemSetup::empty().with_setup(clock_setup),
      )
    } else {
      let factory = Arc::new(ArmableFactory {
        inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()),
        refusals: Arc::clone(&refusals),
        refused_thread: Some(thread::current().id()),
        made: AtomicUsize::new(0),
        accepted: Arc::clone(&accepted),
        taken: Arc::clone(&taken),
        shortage: Arc::clone(&shortage),
        shutdown_tx: Some(shutdown_tx),
      });
      let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
      let setup = ActorSystemSetup::empty()
        .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
        .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
        .with_setup(dispatchers)
        .with_setup(clock_setup);
      ActorSystem::with_setup("mbt-ec-pool", Arc::new(ChannelBoundary::new()), setup)
    };
    let (tx, rx) = mpsc::channel();
    let reasons = follow_refusals(&mut system);
    system.set_event_sink(Arc::new(ErrorChannelSink { tx, refusals: reasons }));
    let (handled_tx, handled) = mpsc::channel();
    let actor = system.actor_of(Props::new(move || Telling(handled_tx.clone())));
    if mode == "pool" {
      actor.tell("started", system.dead_letters());
      handled.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("the actor has started");
    }
    Self {
      system,
      actor,
      clock,
      mode: mode.to_owned(),
      refusals,
      accepted,
      taken,
      shortage,
      kept_ran: Arc::new(AtomicUsize::new(0)),
      ran_on: Vec::new(),
      last_ran_on: 0,
      errors: rx,
      shutdowns,
      shut_down: false,
      caller_blocked: false,
      caller_panicked: false,
      last_log_source: String::new(),
      last_log_message: String::new(),
      last_log_message_missing: false,
      last_log_has_cause: false,
      last_log_cause_message: String::new(),
      last_log_cause_message_missing: false,
      last_ran_off_caller: false,
      last_failure: "",
      last_retired: false,
    }
  }

  fn logged(&mut self, error: LoggedError) {
    self.last_log_source = error.source;
    self.last_log_message_missing = error.message.is_none();
    self.last_log_message = error.message.unwrap_or_default();
    self.last_log_has_cause = error.cause_name.is_some();
    let canonical_cause = if error.cause_type_id == Some(TypeId::of::<RejectedExecution>()) {
      Some(error.refused_because.unwrap_or_else(|| String::from("rejected")))
    } else {
      error.cause_message
    };
    self.last_log_cause_message_missing = canonical_cause.is_none();
    self.last_log_cause_message = canonical_cause.unwrap_or_default();
  }

  /// The step is over without a failure of `execute`, and with no executor of its own.
  fn succeeded(&mut self) {
    self.last_failure = "";
    self.last_retired = false;
  }

  fn cleared(&mut self) {
    self.last_log_source.clear();
    self.last_log_message.clear();
    self.last_log_message_missing = false;
    self.last_log_has_cause = false;
    self.last_log_cause_message.clear();
    self.last_log_cause_message_missing = false;
  }

  fn record_pool_executor(&mut self) -> Option<usize> {
    if self.mode == "pool" {
      let id = self.accepted.load(Ordering::Acquire);
      let position = match self.ran_on.iter().position(|ran| *ran == id) {
        | Some(position) => position,
        | None => {
          self.ran_on.push(id);
          self.ran_on.len() - 1
        },
      };
      self.last_ran_on = i64::try_from(position + 1).expect("a small count");
      Some(id)
    } else {
      None
    }
  }

  /// Whether the executor is shut down after its task, as the system has ended.
  fn retires_after_shutdown(&self, executor_id: usize) -> bool {
    let limit = TestTimeFactor::from_env().dilated(WAIT);
    iter::from_fn(|| self.shutdowns.recv_timeout(limit).ok()).any(|retired| retired == executor_id)
  }

  fn execute_task(&mut self, end: TaskEnd) {
    let should_panic = end != TaskEnd::Return;
    let caller = thread::current().id();
    let (ran_tx, ran_rx) = mpsc::channel();
    let exec = self.system.execution_context();
    // `callerPanicked` of the model is the throw of `executeTask`, which is an `Err` here.
    let call_result = exec.execute(Box::new(move || {
      let _ = ran_tx.send(thread::current().id());
      match end {
        | TaskEnd::Return => {},
        | TaskEnd::Panic => panic!("task-panic"),
        | TaskEnd::PanicWithoutMessage => panic::panic_any(NoText),
      }
    }));
    self.caller_blocked = false;
    self.last_retired = false;
    self.last_failure = failure_name(&call_result);
    match call_result {
      | Err(_) => {
        self.caller_panicked = true;
        self.last_ran_off_caller = false;
        let logged =
          self.errors.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("double rejection emits Error");
        assert_eq!(
          logged.cause_type_id,
          Some(TypeId::of::<RejectedExecution>()),
          "double rejection must carry RejectedExecution as cause"
        );
        self.logged(logged);
      },
      | Ok(()) => {
        self.caller_panicked = false;
        let worker = ran_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("task ran");
        self.last_ran_off_caller = worker != caller;
        let executor_id = self.record_pool_executor();
        if should_panic {
          let logged =
            self.errors.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("task panic emits Error");
          self.logged(logged);
        } else {
          self.cleared();
        }
        if self.shut_down {
          if let Some(id) = executor_id {
            self.last_retired = self.retires_after_shutdown(id);
          }
        }
      },
    }
  }

  /// Hands over a task that the executor keeps without a thread. The task counts once
  /// it has run on a thread of the executor.
  fn execute_task_without_thread(&mut self) {
    let caller = thread::current().id();
    let ran = Arc::clone(&self.kept_ran);
    self.shortage.armed.store(true, Ordering::Release);
    let result = self.system.execution_context().execute(Box::new(move || {
      if thread::current().id() != caller {
        ran.fetch_add(1, Ordering::AcqRel);
      }
    }));
    self.caller_blocked = false;
    self.caller_panicked = result.is_err();
    self.last_failure = failure_name(&result);
    self.last_ran_off_caller = false;
    // The dispatcher logs before `execute` returns, on the thread of the caller.
    match self.errors.try_recv() {
      | Ok(logged) => self.logged(logged),
      | Err(_) => self.cleared(),
    }
    self.last_retired = self.shut_down && self.retires_after_shutdown(self.shortage.kept_on.load(Ordering::Acquire));
  }

  /// Sends a message to an idle actor while the executor refuses twice. The cell of
  /// the actor reports the refusal after the dispatcher has.
  fn send_refused_twice(&mut self) {
    let limit = Instant::now() + TestTimeFactor::from_env().dilated(WAIT);
    while self.taken.load(Ordering::Acquire) > 0 {
      assert!(Instant::now() < limit, "the actor is idle");
      thread::yield_now();
    }
    let (actor, sender) = (self.actor.clone(), self.system.dead_letters());
    let sent = panic::catch_unwind(AssertUnwindSafe(|| actor.tell("refused", sender)));
    self.caller_blocked = false;
    self.caller_panicked = sent.is_err();
    self.succeeded();
    self.last_ran_off_caller = false;
    let [by_dispatcher, by_cell] = [(); 2]
      .map(|()| self.errors.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("a refused run emits Error"));
    assert_eq!(by_cell.source, self.actor.path().to_string(), "the cell reports second");
    self.logged(by_dispatcher);
  }

  fn execute_repeating_panicking_task(&mut self) {
    let caller = thread::current().id();
    let (ran_tx, ran_rx) = mpsc::channel();
    let exec = self.system.execution_context();
    let task: Arc<dyn SchedulerTask> = Arc::new(FnSchedulerTask::new(move || {
      let _ = ran_tx.send(thread::current().id());
      panic!("task-panic");
    }));
    let handle = self
      .system
      .scheduler()
      .schedule_with_fixed_delay(Duration::ZERO, Duration::from_millis(20), task, exec)
      .expect("schedule repeating task");
    self.clock.advance(Duration::from_millis(20));
    drain_scheduler_ticks(&self.system);
    self.system.run_until_idle();
    let worker = ran_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("repeating task ran");
    let logged =
      self.errors.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("repeating task panic emits Error");
    let _ = handle.cancel();
    self.caller_blocked = false;
    self.caller_panicked = false;
    self.succeeded();
    self.last_ran_off_caller = worker != caller;
    let _ = self.record_pool_executor();
    self.logged(logged);
  }

  /// Ends the system and returns whether it has ended. The refusals are for the tasks
  /// of the walk. The model drops them here, and the system hands its own end to the
  /// same executor, whose threads then also run the kept tasks.
  fn end_system(&mut self) -> bool {
    self.refusals.store(0, Ordering::Release);
    self.shortage.system_ends.store(true, Ordering::Release);
    self.system.terminate_and_run().is_completed()
  }

  fn step(&mut self, action: &str) -> Result {
    match action {
      | init if init.starts_with("init") => {},
      | "setModeInline" => *self = Self::new("inline"),
      | "armOneRejection" => {
        self.refusals.store(1, Ordering::Release);
      },
      | "armTwoRejections" => {
        self.refusals.store(2, Ordering::Release);
      },
      | "shutdown" => {
        assert!(self.end_system(), "system terminated");
        while self.shutdowns.try_recv().is_ok() {}
        self.shut_down = true;
        self.caller_blocked = false;
        self.caller_panicked = false;
        self.succeeded();
        self.cleared();
      },
      | "reportFailure"
      | "reportFailureWithEmptyMessage"
      | "reportFailureWithoutMessage"
      | "reportFailureWithCause"
      | "reportFailureWithCauseEmptyMessage"
      | "reportFailureWithCauseWithoutMessage" => {
        let (message, with_cause) = match action {
          | "reportFailure" => (Some("report-failure"), false),
          | "reportFailureWithEmptyMessage" => (Some(""), false),
          | "reportFailureWithoutMessage" => (None, false),
          | "reportFailureWithCause" => (Some("report-failure"), true),
          | "reportFailureWithCauseEmptyMessage" => (Some(""), true),
          | _ => (None, true),
        };
        if with_cause {
          let payload = message.map(|text| Box::new(text) as Box<dyn Any + Send>);
          self.system.execution_context().report_failure_with_cause(message, any::type_name::<&'static str>(), payload);
        } else {
          self.system.execution_context().report_failure(message);
        }
        let logged =
          self.errors.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("reportFailure emits Error");
        self.caller_blocked = false;
        self.caller_panicked = false;
        self.succeeded();
        self.logged(logged);
      },
      | "executeTaskOk" => self.execute_task(TaskEnd::Return),
      | "executeTaskPanicking" => self.execute_task(TaskEnd::Panic),
      | "executeTaskPanickingWithoutMessage" => self.execute_task(TaskEnd::PanicWithoutMessage),
      | "executeTaskWithoutThread" => self.execute_task_without_thread(),
      | "sendRefusedTwice" => self.send_refused_twice(),
      | "executeRepeatingTaskPanicking" => self.execute_repeating_panicking_task(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe(&self) -> Observed {
    Observed {
      executor_mode: self.mode.clone(),
      shut_down: self.shut_down,
      caller_blocked: self.caller_blocked,
      caller_panicked: self.caller_panicked,
      last_log_source: self.last_log_source.clone(),
      last_log_message: self.last_log_message.clone(),
      last_log_message_missing: self.last_log_message_missing,
      last_log_has_cause: self.last_log_has_cause,
      last_log_cause_message: self.last_log_cause_message.clone(),
      last_log_cause_message_missing: self.last_log_cause_message_missing,
      last_ran_off_caller: self.last_ran_off_caller,
      executors: i64::try_from(self.ran_on.len()).expect("a small count"),
      last_ran_on: self.last_ran_on,
      last_failure: self.last_failure.to_owned(),
      kept_ran: i64::try_from(self.kept_ran.load(Ordering::Acquire)).expect("a small count"),
      last_retired: self.last_retired,
    }
  }
}

impl Drop for Harness {
  fn drop(&mut self) {
    if !self.shut_down {
      self.end_system();
    }
  }
}

#[derive(Debug)]
struct Divergence {
  action: String,
  field: &'static str,
}

#[derive(Debug, Default)]
struct Walks {
  action: String,
  diverged: bool,
  found: Vec<Divergence>,
  compared: BTreeSet<String>,
}

impl Walks {
  fn compare(&mut self, model: &Observed, real: &Observed) {
    if self.diverged {
      return;
    }
    self.compared.insert(self.action.clone());
    if let Some(field) = first_differing_field(model, real) {
      self.diverged = true;
      self.found.push(Divergence { action: self.action.clone(), field });
    }
  }
}

#[derive(Debug)]
enum Side {
  Model(Observed),
  Real(Observed, Rc<RefCell<Walks>>),
}

impl<'de> Deserialize<'de> for Side {
  fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> result::Result<Self, D::Error> {
    ModelState::deserialize(deserializer).map(|state| Self::Model(Observed::from(&state)))
  }
}

impl PartialEq for Side {
  fn eq(&self, other: &Self) -> bool {
    let (Self::Model(model), Self::Real(real, walks)) = (self, other) else { return false };
    walks.borrow_mut().compare(model, real);
    true
  }
}

impl Eq for Side {}

#[derive(Default)]
struct EcDriver {
  harness: Option<Harness>,
  walks: Rc<RefCell<Walks>>,
}

impl State<EcDriver> for Side {
  fn from_driver(driver: &EcDriver) -> Result<Self> {
    let Some(harness) = driver.harness.as_ref() else {
      return Err(io::Error::other("driver not initialized").into());
    };
    Ok(Self::Real(harness.observe(), Rc::clone(&driver.walks)))
  }
}

fn first_differing_field(expected: &Observed, actual: &Observed) -> Option<&'static str> {
  if expected.last_log_source != actual.last_log_source {
    return Some("lastLogSource");
  }
  if expected.last_log_has_cause != actual.last_log_has_cause {
    return Some("lastLogHasCause");
  }
  if expected.last_log_cause_message != actual.last_log_cause_message {
    return Some("lastLogCauseMessage");
  }
  if expected.last_log_cause_message_missing != actual.last_log_cause_message_missing {
    return Some("lastLogCauseMessageMissing");
  }
  if expected.last_log_message != actual.last_log_message {
    return Some("lastLogMessage");
  }
  if expected.last_log_message_missing != actual.last_log_message_missing {
    return Some("lastLogMessageMissing");
  }
  if expected.last_failure != actual.last_failure {
    return Some("lastFailure");
  }
  if expected.kept_ran != actual.kept_ran {
    return Some("keptRan");
  }
  if expected.last_retired != actual.last_retired {
    return Some("lastRetired");
  }
  if expected.caller_panicked != actual.caller_panicked {
    return Some("callerPanicked");
  }
  if expected.last_ran_off_caller != actual.last_ran_off_caller {
    return Some("lastRanOffCaller");
  }
  if expected.executors != actual.executors {
    return Some("executors");
  }
  if expected.last_ran_on != actual.last_ran_on {
    return Some("lastRanOn");
  }
  if expected.shut_down != actual.shut_down {
    return Some("shutDown");
  }
  if expected.executor_mode != actual.executor_mode {
    return Some("executorMode");
  }
  if expected.caller_blocked != actual.caller_blocked {
    return Some("callerBlocked");
  }
  None
}

impl ReplayDriver for EcDriver {
  type State = Side;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action.starts_with("init") {
      self.harness = Some(Harness::new("pool"));
      self.walks.borrow_mut().diverged = false;
    }
    self.walks.borrow_mut().action = action.to_owned();
    let harness = self.harness.as_mut().ok_or_else(|| io::Error::other("step before init"))?;
    harness.step(action)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for EcDriver {
  type State = Side;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn replay(init: &str) -> Walks {
  let seed = env::var("QUINT_SEED").ok().filter(|seed| !seed.is_empty()).unwrap_or_else(|| SEED.to_owned());
  let driver = EcDriver::default();
  let walks = Rc::clone(&driver.walks);
  let config = Config {
    test_name: init.to_owned(),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: None,
      init: Some(init.to_owned()),
      step: Some("step".to_owned()),
      max_samples: Some(SAMPLES),
      max_steps: Some(STEPS),
      seed,
    },
  };
  {
    if ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE") == ReplayMode::Cache {
      ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
    } else {
      run_test(driver, config)
    }
  }
  .unwrap_or_else(|error| panic!("{init} stopped the replay: {error:#}"));
  walks.take()
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dispatcher_execution_context_replays_every_run_of_the_spec() {
  let walks = replay("init");
  assert!(walks.found.is_empty(), "the system diverged from the model: {:#?}", walks.found.first());
  for action in [
    "executeTaskOk",
    "executeTaskPanicking",
    "executeRepeatingTaskPanicking",
    "armTwoRejections",
    "executeTaskWithoutThread",
    "sendRefusedTwice",
    "reportFailure",
    "shutdown",
  ] {
    assert!(walks.compared.contains(action), "no walk reached `{action}`: {:?}", walks.compared);
  }
}

const MUTANTS: [(&str, (&str, &str)); 9] = [
  ("initBugNoRejectionCause", ("executeTaskOk", "lastLogHasCause")),
  ("initBugRepeatingUsesDispatcher", ("executeRepeatingTaskPanicking", "lastLogSource")),
  ("initBugReportUsesDispatcherId", ("reportFailure", "lastLogSource")),
  ("initBugTaskReportsSecondRefusal", ("executeTaskOk", "lastLogCauseMessage")),
  ("initBugRunReportsFirstRefusal", ("sendRefusedTwice", "lastLogCauseMessage")),
  ("initBugNoThreadIsLogged", ("executeTaskWithoutThread", "lastLogSource")),
  ("initBugNoThreadIsARejection", ("executeTaskWithoutThread", "lastFailure")),
  ("initBugNoThreadKeepsInhabitant", ("executeTaskWithoutThread", "lastRetired")),
  ("initBugKeptTaskIsLost", ("executeTaskOk", "keptRan")),
];

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn dispatcher_execution_context_rejects_each_mutant() {
  for (init, expected) in MUTANTS {
    let found = replay(init).found;
    assert!(!found.is_empty(), "{init}: mutant was not rejected");
    for divergence in &found {
      assert_eq!(
        divergence.field, expected.1,
        "{init}: expected divergence on field `{}` at `{}`, got `{}` at `{}`",
        expected.1, expected.0, divergence.field, divergence.action
      );
    }
  }
}

/// The walk of `threadlessTaskReachesTheCallerAndRunsLaterTest` and `endOfTheSystemRunsKeptTasksTest`
/// on the real dispatcher, without quint.
#[test]
fn a_threadless_task_fails_unlogged_and_runs_with_the_next_thread() {
  let mut harness = Harness::new("pool");
  let mut after = |action: &str| {
    harness.step(action).expect("the walk knows the action");
    let seen = harness.observe();
    (seen.last_failure, seen.last_log_source, seen.kept_ran, seen.last_retired)
  };
  let threadless = |ran, retired| (String::from("no-thread"), String::new(), ran, retired);
  let fine = |ran, retired| (String::new(), String::new(), ran, retired);

  assert_eq!(after("executeTaskWithoutThread"), threadless(0, false), "the caller alone learns of it");
  after("armOneRejection");
  assert_eq!(after("executeTaskWithoutThread"), threadless(0, false), "one refusal before it is not logged");
  assert_eq!(after("executeTaskOk"), fine(2, false), "the next thread runs both kept tasks");
  assert_eq!(after("executeTaskWithoutThread"), threadless(2, false));
  let (_, source, ran, _) = after("executeRepeatingTaskPanicking");
  assert_eq!((source.as_str(), ran), (TASK_INVOCATION_SOURCE, 3), "a scheduled task brings a thread too");
  assert_eq!(after("executeTaskWithoutThread"), threadless(3, false));
  assert_eq!(after("shutdown"), fine(4, false), "the end of the system runs the kept task");
  assert_eq!(after("executeTaskWithoutThread"), threadless(4, true), "the kept task is no inhabitant");
  assert_eq!(after("executeTaskOk"), fine(4, true), "a new executor runs the next task");
}

/// `/system` starts the dead letter listener on the default dispatcher from a thread of its own, also
/// after a walk has armed its refusals. That start must not take them.
#[test]
fn a_task_from_another_thread_leaves_the_refusals_to_the_walk() {
  let refusals = Arc::new(AtomicUsize::new(2));
  let factory = ArmableFactory {
    inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap()),
    refusals: Arc::clone(&refusals),
    refused_thread: Some(thread::current().id()),
    made: AtomicUsize::new(0),
    accepted: Arc::new(AtomicUsize::new(0)),
    taken: Arc::new(AtomicUsize::new(0)),
    shortage: Arc::default(),
    shutdown_tx: None,
  };
  let executor = factory.create("refusals-of-the-walk");
  let hand_over = || executor.execute(Runnable::new(|| {})).is_ok();

  let from_a_guardian = thread::scope(|scope| scope.spawn(hand_over).join().expect("the hand-over returns"));
  let from_the_walk = [hand_over(), hand_over(), hand_over()];
  executor.shutdown();

  assert!(from_a_guardian, "the refusals are not for this thread");
  assert_eq!(from_the_walk, [false, false, true], "the walk gets both refusals, and no more");
}

/// Covers all four acceptance criteria of #2595 directly on the real runtime:
/// 1. Repeating task on `execution_context()` that panics -> `TaskInvocation` + cause.
/// 2. `SerializedSuspendableExecutionContext` reporting a panic via `report_failure_with_cause`
///    logs `org.apache.pekko.dispatch.Dispatcher`, while `CircuitBreaker::on_open` executing on
///    `default_task_executor()` logs `TaskInvocation` (#2396).
/// 3. Task refused twice -> `executeTask was rejected twice!` with `RejectedExecution` cause.
/// 4. Mailbox refused twice -> `registerForExecution was rejected twice!` with `RejectedExecution` cause.
#[test]
fn failure_log_sources_and_rejection_causes_match_pekko() {
  // 1. Repeating task on execution_context() that panics.
  {
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
    let mut system = ActorSystem::with_setup("RepeatingPanicSource", Arc::new(ChannelBoundary::new()), setup);
    let (tx, rx) = mpsc::channel();
    system.set_event_sink(Arc::new(ErrorChannelSink { tx, refusals: LastRefusal::default() }));
    let task: Arc<dyn SchedulerTask> = Arc::new(FnSchedulerTask::new(|| panic!("repeat-boom")));
    let handle = system
      .scheduler()
      .schedule_with_fixed_delay(Duration::ZERO, Duration::from_millis(20), task, system.execution_context())
      .expect("schedule");
    clock.advance(Duration::from_millis(20));
    drain_scheduler_ticks(&system);
    system.run_until_idle();
    let _ = handle.cancel();
    let logged = rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("logged error");
    assert_eq!(logged.source, TASK_INVOCATION_SOURCE);
    assert_eq!(logged.message.as_deref(), Some("repeat-boom"));
    assert_eq!(logged.cause_type_id, Some(TypeId::of::<&'static str>()));
    assert!(rx.try_recv().is_err(), "repeating panic must log exactly one Error");
  }

  // 2. CircuitBreaker and SerializedSuspendableExecutionContext on default_task_executor().
  {
    let clock = Arc::new(ManualClock::new(Duration::ZERO));
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::clone(&clock) as Arc<dyn Clock>));
    let mut system = ActorSystem::with_setup("DefaultTaskExecutorSource", Arc::new(ChannelBoundary::new()), setup);
    let (tx, rx) = mpsc::channel();
    system.set_event_sink(Arc::new(ErrorChannelSink { tx, refusals: LastRefusal::default() }));

    let sec = SerializedSuspendableExecutionContext::new(NonZeroUsize::new(4).unwrap(), system.default_task_executor());
    sec.execute(Box::new(|| panic!("sec-boom"))).expect("the executor takes the task");
    let sec_err = rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("sec error");
    assert_eq!(sec_err.source, DISPATCHER_SOURCE);
    assert_eq!(sec_err.message.as_deref(), Some("sec-boom"));
    assert_eq!(sec_err.cause_type_id, Some(TypeId::of::<&'static str>()));

    let settings = CircuitBreakerSettings::new(1, Duration::from_secs(1), Duration::from_secs(1));
    let breaker = CircuitBreaker::new(
      system.scheduler(),
      system.default_task_executor(),
      settings,
      Arc::clone(&clock) as Arc<dyn Clock>,
    );
    breaker.on_open(|| -> () { panic!("cb-open-boom") });
    let _ = breaker.call_with_sync_circuit_breaker(|| Err::<(), &str>("trip"));
    let cb_err = rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("cb error");
    assert_eq!(cb_err.source, TASK_INVOCATION_SOURCE);
    assert_eq!(cb_err.message.as_deref(), Some("cb-open-boom"));
    assert!(cb_err.cause_name.is_some());
    drop(system.terminate_and_run());
  }

  // 3. Task refused twice on execution_context() carries RejectedExecution as cause.
  {
    let refusals = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::new(AtomicUsize::new(0));
    let factory = Arc::new(ArmableFactory {
      inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap()),
      refusals: Arc::clone(&refusals),
      refused_thread: Some(thread::current().id()),
      made: AtomicUsize::new(0),
      accepted,
      taken: Arc::new(AtomicUsize::new(0)),
      shortage: Arc::default(),
      shutdown_tx: None,
    });
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
      .with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("TaskRejectedTwiceCause", Arc::new(ChannelBoundary::new()), setup);
    let (tx, rx) = mpsc::channel();
    system.set_event_sink(Arc::new(ErrorChannelSink { tx, refusals: LastRefusal::default() }));
    refusals.store(2, Ordering::Release);
    let exec = system.execution_context();
    let result = exec.execute(Box::new(|| {}));
    assert!(matches!(result, Err(ExecutionFailure::Rejected(_))), "double rejection must reach the caller");
    let logged = rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("rejection error");
    assert_eq!(logged.source, DISPATCHER_SOURCE);
    assert_eq!(logged.message.as_deref(), Some("executeTask was rejected twice!"));
    assert_eq!(logged.cause_type_id, Some(TypeId::of::<RejectedExecution>()));
    assert!(logged.cause_name.as_deref().is_some_and(|name| name.contains("RejectedExecution")));
    drop(system.terminate_and_run());
  }

  // 4. Mailbox refused twice carries RejectedExecution as cause.
  {
    let refusals = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::new(AtomicUsize::new(0));
    let factory = Arc::new(ArmableFactory {
      inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap()),
      refusals: Arc::clone(&refusals),
      refused_thread: None,
      made: AtomicUsize::new(0),
      accepted,
      taken: Arc::new(AtomicUsize::new(0)),
      shortage: Arc::default(),
      shutdown_tx: None,
    });
    let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("MailboxRejectedTwiceCause", Arc::new(ChannelBoundary::new()), setup);
    let (tx, rx) = mpsc::channel();
    system.set_event_sink(Arc::new(ErrorChannelSink { tx, refusals: LastRefusal::default() }));
    let target = system.actor_of(Props::empty());
    system.run_until_idle();
    // Arm enough refusals so both registerForExecution attempts fail.
    refusals.store(10, Ordering::Release);
    target.tell("hello", target.no_sender());
    let logged = rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("mailbox rejection error");
    assert_eq!(logged.source, DISPATCHER_SOURCE);
    assert_eq!(logged.message.as_deref(), Some("registerForExecution was rejected twice!"));
    assert_eq!(logged.cause_type_id, Some(TypeId::of::<RejectedExecution>()));
    assert!(logged.cause_name.as_deref().is_some_and(|name| name.contains("RejectedExecution")));
    refusals.store(0, Ordering::Release);
    drop(system.terminate_and_run());
  }
}

/// The default dispatcher on a registered executor takes a task after its
/// system is dropped, on a boundary that makes no executors itself (#2699).
/// The task must never run inline on the caller.
#[test]
fn pool_backed_system_without_boundary_factory_runs_tasks_off_the_caller_after_drop() {
  let factory = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  let (tx, errors) = mpsc::channel();
  let exec = {
    let mut system = ActorSystem::with_setup(
      "pool-backed-drop",
      Arc::new(InlineOnlyBoundary { inner: ChannelBoundary::new() }),
      setup,
    );
    system.set_event_sink(Arc::new(ErrorChannelSink { tx, refusals: LastRefusal::default() }));
    let exec = system.execution_context();
    let ended = system.terminate_and_run();
    assert!(ended.is_completed(), "system terminated");
    exec
  };

  let (ran, ran_on) = mpsc::channel();
  exec.execute(Box::new(move || ran.send(thread::current().id()).unwrap())).expect("the executor takes the task");

  let thread = ran_on.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("the task runs");
  assert_ne!(thread, thread::current().id(), "task must not fall back to inline execution");
  assert!(errors.try_recv().is_err(), "the dispatcher refused nothing");
}

#[cfg(feature = "tokio")]
#[test]
fn a_system_on_tokio_with_an_empty_setup_runs_execution_context_off_caller() {
  let runtime = Builder::new_current_thread().enable_all().build().expect("build tokio runtime");
  runtime.block_on(async {
    let setup = adaptor::TokioRuntimeSetup::current();
    let system = ActorSystem::create_with_setup("tokio-ec-default", setup).expect("the system starts");
    let exec = system.execution_context();
    let caller = thread::current().id();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel();

    exec
      .execute(Box::new(move || {
        let worker = thread::current().id();
        let name = thread::current().name().unwrap_or("").to_string();
        started_tx.send((worker, name)).expect("send worker info");
        release_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("caller releases gate");
        done_tx.send(()).expect("send completion");
      }))
      .expect("the executor takes the task");

    let (worker, name) =
      started_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("task started off caller thread");
    assert_ne!(worker, caller, "TokioBoundary execution_context must not run on caller thread");
    assert!(
      name.starts_with("tokio-ec-default-pekko.actor.default-dispatcher-"),
      "unexpected worker thread name: {name:?}"
    );
    release_tx.send(()).expect("release worker");
    done_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("task finished");
    timeout(TestTimeFactor::from_env().dilated(WAIT), system.terminate()).await.expect("the system ends");
  });
}
