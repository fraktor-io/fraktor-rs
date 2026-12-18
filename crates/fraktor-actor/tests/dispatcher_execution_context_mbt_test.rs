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

//! Replays `crates/fraktor-actor/specs/dispatcher_execution_context.qnt` traces
//! (written by `scripts/quint_fixtures/dispatcher_execution_context.py`) against
//! a real [`ActorSystem`] and its [`ActorSystem::execution_context`] (#1913).

use std::{
  any::{self, Any},
  num::NonZeroUsize,
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
  },
  thread,
  time::{Duration, Instant},
};

#[cfg(feature = "tokio")]
use fraktor_actor::adaptor;
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{EventSink, LogEvent, LogLevel},
    setup::ActorSystemSetup,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;
#[cfg(feature = "tokio")]
use tokio::runtime::{Builder, Handle};
const WAIT: Duration = Duration::from_secs(5);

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

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct State {
  action: String,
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
}

/// The variables of the spec that the replay reads back from the system after a step.
#[derive(Debug, PartialEq, Eq)]
struct Observed {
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
}

impl State {
  fn observed(&self) -> Observed {
    Observed {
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
      executors: self.executors,
      last_ran_on: self.last_ran_on,
    }
  }
}

#[derive(Debug)]
struct Divergence {
  step: usize,
  action: String,
  actual: Observed,
  expected: Observed,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Traces {
  #[serde(default)]
  pool_executes_off_caller_and_catches_panic_test: Vec<State>,
  #[serde(default)]
  retry_once_accepts_and_double_rejection_panics_test: Vec<State>,
  #[serde(default)]
  shutdown_recreates_executor_test: Vec<State>,
  #[serde(default)]
  inline_mode_runs_and_catches_panic_test: Vec<State>,
  #[serde(default)]
  missing_and_empty_messages_stay_apart_test: Vec<State>,
  #[serde(default)]
  cause_message_stays_with_cause_test: Vec<State>,
}

impl Traces {
  fn runs(self) -> Vec<(&'static str, Vec<State>)> {
    [
      ("poolExecutesOffCallerAndCatchesPanicTest", self.pool_executes_off_caller_and_catches_panic_test),
      ("retryOnceAcceptsAndDoubleRejectionPanicsTest", self.retry_once_accepts_and_double_rejection_panics_test),
      ("shutdownRecreatesExecutorTest", self.shutdown_recreates_executor_test),
      ("inlineModeRunsAndCatchesPanicTest", self.inline_mode_runs_and_catches_panic_test),
      ("missingAndEmptyMessagesStayApartTest", self.missing_and_empty_messages_stay_apart_test),
      ("causeMessageStaysWithCauseTest", self.cause_message_stays_with_cause_test),
    ]
    .into_iter()
    .filter(|(_, states)| !states.is_empty())
    .collect()
  }
}

fn traces(fixture: &str) -> Traces {
  itf::from_str::<Traces>(fixture).expect("decode dispatcher_execution_context traces")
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
}

/// Makes executors that refuse while armed, each with an id of its own, and
/// keeps the id of the executor that took the last task.
struct ArmableFactory {
  inner: ThreadPoolExecutorFactory,
  refusals: Arc<AtomicUsize>,
  made: AtomicUsize,
  accepted: Arc<AtomicUsize>,
}

struct ArmableExecutor {
  inner: Box<dyn DispatcherExecutor>,
  refusals: Arc<AtomicUsize>,
  id: usize,
  accepted: Arc<AtomicUsize>,
}

impl ArmableFactory {
  fn wrap(&self, inner: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    let id = self.made.fetch_add(1, Ordering::AcqRel) + 1;
    Box::new(ArmableExecutor { inner, refusals: Arc::clone(&self.refusals), id, accepted: Arc::clone(&self.accepted) })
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

impl DispatcherExecutor for ArmableExecutor {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), RejectedExecution> {
    let remaining = self.refusals.load(Ordering::Acquire);
    if remaining > 0 {
      self.refusals.fetch_sub(1, Ordering::AcqRel);
      return Err(RejectedExecution::new(task));
    }
    let taken = self.inner.execute(task);
    if taken.is_ok() {
      self.accepted.store(self.id, Ordering::Release);
    }
    taken
  }

  fn shutdown(&self) {
    self.inner.shutdown();
  }
}

/// The source, message, cause presence, and cause message of a logged Error, `None` when absent.
type LoggedError = (String, Option<String>, bool, Option<String>);

struct ErrorChannelSink {
  tx: mpsc::Sender<LoggedError>,
}

impl EventSink for ErrorChannelSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error {
      let _ = self.tx.send((
        event.log_source().to_string(),
        event.message().map(String::from),
        event.cause_name().is_some(),
        event.cause_message().map(String::from),
      ));
    }
  }

  fn into_any(self: Arc<Self>) -> Arc<dyn Any + Send + Sync> {
    self
  }
}

struct Harness {
  system: ActorSystem,
  refusals: Arc<AtomicUsize>,
  accepted: Arc<AtomicUsize>,
  /// The ids of the executors that ran a task, in the order they first did.
  ran_on: Vec<usize>,
  last_ran_on: i64,
  errors: mpsc::Receiver<LoggedError>,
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
}

impl Harness {
  fn new(mode: &str) -> Self {
    let refusals = Arc::new(AtomicUsize::new(0));
    let accepted = Arc::new(AtomicUsize::new(0));
    let system = if mode == "inline" {
      ActorSystem::new("mbt-ec-inline", Arc::new(InlineOnlyBoundary { inner: ChannelBoundary::new() }))
    } else {
      let factory = Arc::new(ArmableFactory {
        inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()),
        refusals: Arc::clone(&refusals),
        made: AtomicUsize::new(0),
        accepted: Arc::clone(&accepted),
      });
      let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
      let setup = ActorSystemSetup::empty()
        .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
        .with_setup(dispatchers);
      ActorSystem::with_setup("mbt-ec-pool", Arc::new(ChannelBoundary::new()), setup)
    };
    let (tx, rx) = mpsc::channel();
    system.set_event_sink(Arc::new(ErrorChannelSink { tx }));
    Self {
      system,
      refusals,
      accepted,
      ran_on: Vec::new(),
      last_ran_on: 0,
      errors: rx,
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
    }
  }

  /// Keeps the source, message, cause presence, and cause message of a logged Error; a missing
  /// message or cause message is kept apart from empty text.
  fn logged(&mut self, (source, message, has_cause, cause_message): LoggedError) {
    self.last_log_source = source;
    self.last_log_message_missing = message.is_none();
    self.last_log_message = message.unwrap_or_default();
    self.last_log_has_cause = has_cause;
    self.last_log_cause_message_missing = cause_message.is_none();
    self.last_log_cause_message = cause_message.unwrap_or_default();
  }

  fn cleared(&mut self) {
    self.last_log_source.clear();
    self.last_log_message.clear();
    self.last_log_message_missing = false;
    self.last_log_has_cause = false;
    self.last_log_cause_message.clear();
    self.last_log_cause_message_missing = false;
  }

  fn step(&mut self, action: &str, mode: &str) {
    if action == "init" {
      return;
    }
    if action == "setMode(\"inline\")" {
      *self = Self::new("inline");
      return;
    }
    if let Some(rest) = action.strip_prefix("armRejections(").and_then(|s| s.strip_suffix(')')) {
      let count: usize = rest.parse().expect("rejection count");
      self.refusals.store(count, Ordering::Release);
      self.caller_blocked = false;
      self.caller_panicked = false;
      return;
    }
    if action == "shutdown" {
      let terminated = self.system.terminate_and_run();
      assert!(terminated.is_completed(), "system terminated");
      self.shut_down = true;
      self.caller_blocked = false;
      self.caller_panicked = false;
      self.cleared();
      return;
    }
    let reported = match action {
      | "reportFailure" => Some((Some("report-failure"), false)),
      | "reportFailureWithEmptyMessage" => Some((Some(""), false)),
      | "reportFailureWithoutMessage" => Some((None, false)),
      | "reportFailureWithCause" => Some((Some("report-failure"), true)),
      | "reportFailureWithCauseEmptyMessage" => Some((Some(""), true)),
      | "reportFailureWithCauseWithoutMessage" => Some((None, true)),
      | _ => None,
    };
    if let Some((message, with_cause)) = reported {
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
      self.logged(logged);
      return;
    }
    let task = match action {
      | "executeTaskPanickingWithoutMessage" => Some(TaskEnd::PanicWithoutMessage),
      | _ => action.strip_prefix("executeTask(").and_then(|s| s.strip_suffix(')')).map(|panics| {
        if panics == "true" {
          TaskEnd::Panic
        } else {
          TaskEnd::Return
        }
      }),
    };
    if let Some(end) = task {
      let should_panic = end != TaskEnd::Return;
      let caller = thread::current().id();
      let (ran_tx, ran_rx) = mpsc::channel();
      let exec = self.system.execution_context();
      let call_result = panic::catch_unwind(AssertUnwindSafe(move || {
        exec.execute(Box::new(move || {
          let _ = ran_tx.send(thread::current().id());
          match end {
            | TaskEnd::Return => {},
            | TaskEnd::Panic => panic!("task-panic"),
            | TaskEnd::PanicWithoutMessage => panic::panic_any(NoText),
          }
        }));
      }));
      self.caller_blocked = false;
      match call_result {
        | Err(_) => {
          self.caller_panicked = true;
          self.last_ran_off_caller = false;
          let logged =
            self.errors.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("double rejection emits Error");
          self.logged(logged);
        },
        | Ok(()) => {
          self.caller_panicked = false;
          let worker = ran_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("task ran");
          self.last_ran_off_caller = worker != caller;
          if mode == "pool" {
            let id = self.accepted.load(Ordering::Acquire);
            let position = match self.ran_on.iter().position(|ran| *ran == id) {
              | Some(position) => position,
              | None => {
                self.ran_on.push(id);
                self.ran_on.len() - 1
              },
            };
            self.last_ran_on = i64::try_from(position + 1).expect("a small count");
          }
          if should_panic {
            let logged =
              self.errors.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("task panic emits Error");
            self.logged(logged);
          } else {
            self.cleared();
          }
        },
      }
      if mode == "inline" {
        assert!(!self.last_ran_off_caller);
      }
      return;
    }
    panic!("unexpected action: {action}");
  }

  fn observe(&self) -> Observed {
    Observed {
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
    }
  }
}

fn replay(states: &[State]) -> Result<(), Box<Divergence>> {
  let mut harness = Harness::new("pool");
  for (step, state) in states.iter().enumerate() {
    harness.step(&state.action, &state.executor_mode);
    let actual = harness.observe();
    let expected = state.observed();
    if actual != expected {
      return Err(Box::new(Divergence { step, action: state.action.clone(), actual, expected }));
    }
  }
  drop(harness.system.terminate_and_run());
  Ok(())
}

fn first_divergence(original: &[State], mutant: &[State]) -> usize {
  original
    .iter()
    .zip(mutant)
    .position(|(original, mutant)| original.action != mutant.action || original.observed() != mutant.observed())
    .expect("the mutant run departs from the original spec")
}

#[test]
fn dispatcher_execution_context_replays_every_run_of_the_spec() {
  for (run, states) in traces(include_str!("dispatcher_execution_context_traces.json")).runs() {
    if let Err(divergence) = replay(&states) {
      panic!("run {run} diverged: {divergence:?}");
    }
  }
}

#[test]
fn dispatcher_execution_context_rejects_each_mutant() {
  // Each run of a mutant must part from the system at the first step where it departs from the
  // same run of the original spec, in the state the original spec holds there.
  let original: Vec<(&str, Vec<State>)> = traces(include_str!("dispatcher_execution_context_traces.json")).runs();
  let mutants = [
    (
      "panic_propagates_to_caller",
      include_str!("dispatcher_execution_context_panic_propagates_to_caller_traces.json"),
      "executeTask(true)",
    ),
    (
      "report_failure_uses_dispatcher_id",
      include_str!("dispatcher_execution_context_report_failure_uses_dispatcher_id_traces.json"),
      "reportFailure",
    ),
    (
      "pool_runs_inline_on_caller",
      include_str!("dispatcher_execution_context_pool_runs_inline_on_caller_traces.json"),
      "executeTask(false)",
    ),
    (
      "missing_message_logged_empty",
      include_str!("dispatcher_execution_context_missing_message_logged_empty_traces.json"),
      "reportFailureWithoutMessage",
    ),
    (
      "report_cause_message_dropped",
      include_str!("dispatcher_execution_context_report_cause_message_dropped_traces.json"),
      "reportFailureWithCause",
    ),
    (
      "panic_cause_message_dropped",
      include_str!("dispatcher_execution_context_panic_cause_message_dropped_traces.json"),
      "executeTask(true)",
    ),
    (
      "shutdown_keeps_executor",
      include_str!("dispatcher_execution_context_shutdown_keeps_executor_traces.json"),
      "executeTask(false)",
    ),
  ];
  for (name, fixture, departs_at) in mutants {
    let runs = traces(fixture).runs();
    assert!(!runs.is_empty(), "mutant {name} holds a run");
    for (run, states) in runs {
      let (_, model) = original.iter().find(|(original_run, _)| *original_run == run).expect("the run of the spec");
      let step = first_divergence(model, &states);
      let divergence = replay(&states).expect_err("the system follows the mutant");
      assert_eq!((divergence.step, divergence.action.as_str()), (step, departs_at), "{name}: {run}");
      assert_eq!(divergence.actual, model[step].observed(), "{name}: {run}: state of the original spec");
      assert_eq!(divergence.expected, states[step].observed(), "{name}: {run}: state of the mutant");
    }
  }
}

#[test]
fn pool_backed_system_without_boundary_factory_rejects_after_drop() {
  let factory = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()));
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  let (tx, rx) = mpsc::channel();
  let exec = {
    let mut system = ActorSystem::with_setup(
      "pool-backed-drop",
      Arc::new(InlineOnlyBoundary { inner: ChannelBoundary::new() }),
      setup,
    );
    system.set_event_sink(Arc::new(ErrorChannelSink { tx }));
    let exec = system.execution_context();
    let ended = system.terminate_and_run();
    assert!(ended.is_completed(), "system terminated");
    exec
  };

  // A pool thread finishing its last ticket may keep the dropped system's
  // dispatcher a moment longer. Until it lets go, a task still runs there,
  // on an executor made again as after the system terminated (#1513); what
  // must never happen is a task running inline on the caller.
  let caller = thread::current().id();
  let inline = Arc::new(AtomicUsize::new(0));
  let deadline = Instant::now() + TestTimeFactor::from_env().dilated(WAIT);
  let rejected = loop {
    let flag = Arc::clone(&inline);
    let exec = Arc::clone(&exec);
    let result = panic::catch_unwind(AssertUnwindSafe(move || {
      exec.execute(Box::new(move || {
        if thread::current().id() == caller {
          flag.fetch_add(1, Ordering::Relaxed);
        }
      }));
    }));
    if result.is_err() || Instant::now() >= deadline {
      break result.is_err();
    }
    thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(10)));
  };
  assert!(rejected, "execution_context must reject once the pooled system is gone");
  assert_eq!(inline.load(Ordering::Relaxed), 0, "task must not fall back to inline execution");
  let (source, message, has_cause, cause_message) =
    rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("double rejection emits Error");
  assert_eq!(source, "org.apache.pekko.dispatch.Dispatcher");
  assert_eq!(message.as_deref(), Some("executeTask was rejected twice!"));
  assert!(!has_cause);
  assert_eq!(cause_message, None);
}

#[cfg(feature = "tokio")]
#[test]
fn tokio_spawn_system_with_empty_setup_runs_execution_context_off_caller() {
  let runtime = Builder::new_current_thread().enable_all().build().expect("build tokio runtime");
  runtime.block_on(async {
    let handle = Handle::current();
    let (spawned, exec) = adaptor::spawn_system(&handle, "tokio-ec-default", ActorSystemSetup::empty(), |system| {
      system.execution_context()
    });
    let caller = thread::current().id();
    let (started_tx, started_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let (done_tx, done_rx) = mpsc::channel();

    exec.execute(Box::new(move || {
      let worker = thread::current().id();
      let name = thread::current().name().unwrap_or("").to_string();
      started_tx.send((worker, name)).expect("send worker info");
      release_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("caller releases gate");
      done_tx.send(()).expect("send completion");
    }));

    let (worker, name) =
      started_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("task started off caller thread");
    assert_ne!(worker, caller, "TokioBoundary execution_context must not run on caller thread");
    assert!(
      name.starts_with("tokio-ec-default-pekko.actor.default-dispatcher-"),
      "unexpected worker thread name: {name:?}"
    );
    release_tx.send(()).expect("release worker");
    done_rx.recv_timeout(TestTimeFactor::from_env().dilated(WAIT)).expect("task finished");
    spawned.shutdown().await.expect("driver joined").expect("system terminated");
  });
}
