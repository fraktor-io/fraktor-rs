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

//! Tests automatic startup of configured loggers during `ActorSystem` boot
//! (`pekko.loggers` / `pekko.loggers-dispatcher`, #2024) in `no_std` builds.

use alloc::{
  string::{String, ToString},
  vec,
  vec::Vec,
};
use core::{
  sync::atomic::{AtomicBool, Ordering},
  time::Duration,
};

use crate::kernel::actor::actor_system::configuration::LoggingSettings;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dispatch_settings::DispatchSettings;
use crate::kernel::actor::dispatch_settings::MailboxDefinition;
use crate::kernel::actor::error::InvalidActorNameError;
use crate::kernel::actor::logging::std_out::StandardOutLogger;
use crate::kernel::actor::logging::Info;
use crate::kernel::actor::logging::InitializeLogger;
use crate::kernel::actor::logging::LogEvent;
use crate::kernel::actor::logging::LogLevel;
use crate::kernel::actor::logging::LoggerInitializationError;
use crate::kernel::actor::logging::LoggerInitialized;
use crate::kernel::actor::logging::LoggerSpec;
use crate::kernel::actor::logging::LoggersSetup;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::Actor;
use crate::kernel::actor::ActorContext;
use crate::kernel::actor::Props;
use crate::kernel::event::EventLogLevel;
use crate::kernel::message::Message;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

use crate::kernel::actor::supervision::ActorError;
use crate::kernel::execution_host::catch_unwind;
use crate::kernel::tests::UnwindCatcher;
#[cfg(feature = "blocking-api")]
use crate::kernel::tests::{with_wait_hook, WaitHook};
#[cfg(feature = "blocking-api")]
use alloc::rc::Rc;
use core::error;
use core::slice;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::supervision::RunOutcome;
#[cfg(feature = "blocking-api")]
use std::sync::{Condvar, Mutex};

/// Tells the threads of a pool when the thread that starts a system finds no
/// work: it is about to sleep in its wait.
#[cfg(feature = "blocking-api")]
#[derive(Default)]
struct StartupIdle {
  /// How often the starting thread went to sleep, and whether its start is over.
  sleeps: Mutex<(usize, bool)>,
  changed: Condvar,
}

#[cfg(feature = "blocking-api")]
impl StartupIdle {
  /// Runs `start`, whose sleeps the pool's threads hear of.
  fn watch<R>(self: &Arc<Self>, start: impl FnOnce() -> R) -> R {
    let started = with_wait_hook(Rc::new(IdleHook(Arc::clone(self))), start);
    self.change(|(_, is_over)| *is_over = true);
    started
  }

  fn change(&self, change: impl FnOnce(&mut (usize, bool))) {
    change(&mut self.sleeps.lock().expect("no thread panics with the count"));
    self.changed.notify_all();
  }

  /// Waits until the starting thread has found no work after this call began,
  /// or its start is over.
  fn wait_for_the_next(&self) {
    let sleeps = self.sleeps.lock().expect("no thread panics with the count");
    let before = sleeps.0;
    drop(
      self
        .changed
        .wait_while(sleeps, |(count, is_over)| *count == before && !*is_over)
        .expect("no thread panics with the count"),
    );
  }
}

#[cfg(feature = "blocking-api")]
struct IdleHook(Arc<StartupIdle>);

#[cfg(feature = "blocking-api")]
impl WaitHook for IdleHook {
  fn wait_time(&self, now: Duration) -> Duration {
    now
  }

  fn before_sleep(&self, max: Duration) -> Duration {
    self.0.change(|(count, _)| *count += 1);
    max
  }
}

struct RecordingLogger {
  answer: Option<&'static str>,
  started: Arc<spin::Mutex<Vec<String>>>,
  received: Arc<spin::Mutex<Vec<String>>>,
  stopped: Arc<AtomicBool>,
}

impl Actor for RecordingLogger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<InitializeLogger>() {
      self.started.lock().push(context.self_ref().path().name().to_string());
      match self.answer {
        | Some("LoggerInitialized") => context.tell(&context.sender(), LoggerInitialized),
        | Some(other) => context.tell(&context.sender(), String::from(other)),
        | None => {},
      }
      return Ok(());
    }
    if let Some(info) = message.downcast_ref::<Info>() {
      self.received.lock().push(info.message().expect("an info event carries a message").to_string());
    };
    Ok(())
  }

  fn post_stop(&mut self) -> Result<(), ActorError> {
    self.stopped.store(true, Ordering::SeqCst);
    Ok(())
  }
}

fn recording_logger_props(
  answer: Option<&'static str>,
  started: &Arc<spin::Mutex<Vec<String>>>,
  received: &Arc<spin::Mutex<Vec<String>>>,
  stopped: &Arc<AtomicBool>,
) -> Props {
  let started = Arc::clone(started);
  let received = Arc::clone(received);
  let stopped = Arc::clone(stopped);
  Props::new(move || RecordingLogger {
    answer,
    started: Arc::clone(&started),
    received: Arc::clone(&received),
    stopped: Arc::clone(&stopped),
  })
}

#[test]
fn actor_system_new_starts_default_logger_under_system_log1() {
  let system = ActorSystem::new("DefaultLoggerBoot", Arc::new(ChannelBoundary::new()));
  let resolved = system.resolve_actor_ref(&system.system_guardian().path().with_child("log1-DefaultLogger"));
  assert_eq!(resolved.path().name(), "log1-DefaultLogger");
  assert!(!resolved.is_terminated(), "DefaultLogger must be alive under /system/log1-DefaultLogger");
  assert_eq!(system.event_stream().log_level(), Some(LogLevel::Info));
}

#[test]
fn empty_loggers_setup_falls_back_to_default_logger() {
  let setup = ActorSystemSetup::empty().and(LoggersSetup::defaults().with_loggers(Vec::new()));
  let system = ActorSystem::with_setup("EmptyLoggersFallback", Arc::new(ChannelBoundary::new()), setup);
  let resolved = system.resolve_actor_ref(&system.system_guardian().path().with_child("log1-DefaultLogger"));
  assert_eq!(resolved.path().name(), "log1-DefaultLogger");
  assert!(!resolved.is_terminated(), "empty pekko.loggers must fall back to DefaultLogger");
}

#[test]
fn standard_out_logger_entry_keeps_stdout_subscribed_without_spawning_actor() {
  let setup =
    ActorSystemSetup::empty().and(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let system = ActorSystem::with_setup("StdoutOnlyLogger", Arc::new(ChannelBoundary::new()), setup);
  let resolved = system.resolve_actor_ref(&system.system_guardian().path().with_child("log1-DefaultLogger"));
  assert!(resolved.is_terminated(), "StandardOutLogger entry must not spawn /system/log1-DefaultLogger");
  assert!(
    system.event_stream().unsubscribe(Some(StandardOutLogger::actor_ref()), EventLogLevel::Warning.event_class()),
    "StandardOutLogger must remain subscribed when explicitly configured",
  );
}

#[test]
fn custom_loggers_start_in_order_with_configured_dispatcher() {
  let started = Arc::new(spin::Mutex::new(Vec::new()));
  let received = Arc::new(spin::Mutex::new(Vec::new()));
  let stopped = Arc::new(AtomicBool::new(false));
  let mut dispatch = DispatchSettings::new();
  dispatch.define_dispatcher("custom-loggers-dispatcher", MailboxDefinition::new(None, None));
  let setup = ActorSystemSetup::empty()
    .and(dispatch)
    .and(LoggingSettings::defaults().with_log_level(LogLevel::Info))
    .and(LoggersSetup::defaults().with_loggers_dispatcher("custom-loggers-dispatcher").with_loggers(vec![
      LoggerSpec::new("First", recording_logger_props(Some("LoggerInitialized"), &started, &received, &stopped)),
      LoggerSpec::for_actor::<RecordingLogger>(recording_logger_props(
        Some("LoggerInitialized"),
        &started,
        &received,
        &stopped,
      )),
    ]));
  let mut system = ActorSystem::with_setup("CustomLoggersBoot", Arc::new(ChannelBoundary::new()), setup);
  assert_eq!(*started.lock(), vec![String::from("log1-First"), String::from("log2-RecordingLogger")]);

  system.event_stream().publish(Info::new(String::from("test"), 0, "hello configured loggers"));
  system.run_until_idle();
  assert_eq!(
    *received.lock(),
    vec![String::from("hello configured loggers"), String::from("hello configured loggers")]
  );
}

#[test]
fn try_with_setup_returns_error_and_terminates_system_when_logger_fails_to_initialize() {
  let started = Arc::new(spin::Mutex::new(Vec::new()));
  let received = Arc::new(spin::Mutex::new(Vec::new()));
  let first_stopped = Arc::new(AtomicBool::new(false));
  let second_stopped = Arc::new(AtomicBool::new(false));
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_logger_startup_timeout(Duration::from_millis(20)))
    .and(LoggersSetup::defaults().with_loggers(vec![
      LoggerSpec::new(
        "GoodLogger",
        recording_logger_props(Some("LoggerInitialized"), &started, &received, &first_stopped),
      ),
      LoggerSpec::new("BadLogger", recording_logger_props(Some("wrong"), &started, &received, &second_stopped)),
    ]));

  let failure = ActorSystem::try_with_setup("FailingLoggerBoot", Arc::new(ChannelBoundary::new()), setup)
    .expect_err("system startup must fail when a configured logger rejects InitializeLogger");

  let cause = failure.with_cause_ref::<LoggerInitializationError, _>(|cause| String::from(cause.message()));
  assert_eq!(
    cause,
    Ok(Some(String::from("Logger log2-BadLogger did not respond with LoggerInitialized, sent instead wrong")))
  );
  assert!(first_stopped.load(Ordering::SeqCst), "half-started system must terminate and stop earlier loggers");
}

#[test]
fn try_with_setup_returns_error_and_terminates_system_when_logger_times_out() {
  let started = Arc::new(spin::Mutex::new(Vec::new()));
  let received = Arc::new(spin::Mutex::new(Vec::new()));
  let first_stopped = Arc::new(AtomicBool::new(false));
  let silent_stopped = Arc::new(AtomicBool::new(false));
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_logger_startup_timeout(Duration::from_millis(20)))
    .and(LoggersSetup::defaults().with_loggers(vec![
      LoggerSpec::new(
        "GoodLogger",
        recording_logger_props(Some("LoggerInitialized"), &started, &received, &first_stopped),
      ),
      LoggerSpec::new("SilentLogger", recording_logger_props(None, &started, &received, &silent_stopped)),
    ]));

  let failure = ActorSystem::try_with_setup("TimeoutLoggerBoot", Arc::new(ChannelBoundary::new()), setup)
    .expect_err("system startup must fail when a configured logger times out");

  let cause = failure.with_cause_ref::<LoggerInitializationError, _>(|cause| String::from(cause.message()));
  assert_eq!(
    cause,
    Ok(Some(String::from("Logger log2-SilentLogger did not respond with LoggerInitialized, sent instead [TIMEOUT]")))
  );
  assert!(first_stopped.load(Ordering::SeqCst), "half-started system must terminate on timeout");
}

#[test]
fn try_with_setup_returns_error_when_loggers_dispatcher_is_missing() {
  let setup =
    ActorSystemSetup::empty().and(LoggersSetup::defaults().with_loggers_dispatcher("missing-logger-dispatcher"));

  let failure = ActorSystem::try_with_setup("MissingDispatcherBoot", Arc::new(ChannelBoundary::new()), setup)
    .expect_err("system startup must fail when pekko.loggers-dispatcher does not exist");

  assert!(failure.to_string().contains("Could not start logger due to"), "unexpected failure message: {failure}");
  let cause = error::Error::source(&failure)
    .expect("ConfigurationError must preserve the inner verify_configuration error as source");
  assert!(
    cause.to_string().contains("Dispatcher [missing-logger-dispatcher] not configured"),
    "unexpected source cause: {cause}",
  );
}

#[test]
fn try_with_setup_preserves_invalid_name_cause_when_logger_name_is_invalid() {
  let setup = ActorSystemSetup::empty()
    .and(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::new("bad/name", Props::empty())]));

  let failure = ActorSystem::try_with_setup("InvalidLoggerNameBoot", Arc::new(ChannelBoundary::new()), setup)
    .expect_err("system startup must fail when a configured logger name is invalid");

  let invalid_name = failure.with_cause_ref::<InvalidActorNameError, _>(|cause| cause.to_string());
  assert!(
    matches!(invalid_name, Ok(Some(ref text)) if text.contains("bad/name")),
    "expected InvalidActorNameError cause, got {invalid_name:?}",
  );
}

#[test]
fn start_default_loggers_unsubscribes_replaced_loggers_and_keeps_retained_ones() {
  let started = Arc::new(spin::Mutex::new(Vec::new()));
  let received_a = Arc::new(spin::Mutex::new(Vec::new()));
  let received_b = Arc::new(spin::Mutex::new(Vec::new()));
  let received_c = Arc::new(spin::Mutex::new(Vec::new()));
  let stopped = Arc::new(AtomicBool::new(false));
  let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Info)).and(
    LoggersSetup::defaults().with_loggers(vec![
      LoggerSpec::new("Alpha", recording_logger_props(Some("LoggerInitialized"), &started, &received_a, &stopped)),
      LoggerSpec::new("Beta", recording_logger_props(Some("LoggerInitialized"), &started, &received_b, &stopped)),
    ]),
  );
  let mut system = ActorSystem::with_setup("ReplaceLoggersBoot", Arc::new(ChannelBoundary::new()), setup);
  let logger_a = system.resolve_actor_ref(&system.system_guardian().path().with_child("log1-Alpha"));
  let logger_b = system.resolve_actor_ref(&system.system_guardian().path().with_child("log2-Beta"));
  let logger_c = system.actor_of(recording_logger_props(Some("LoggerInitialized"), &started, &received_c, &stopped));

  system.event_stream().publish(Info::new(String::from("test"), 0, "before-replace"));
  system.run_until_idle();
  assert_eq!(*received_a.lock(), vec![String::from("before-replace")]);
  assert_eq!(*received_b.lock(), vec![String::from("before-replace")]);

  system
    .event_stream()
    .start_default_loggers(&[logger_b, logger_c], LogLevel::Info)
    .expect("replacing loggers must succeed");
  assert!(
    !system.event_stream().unsubscribe(Some(logger_a), EventLogLevel::Info.event_class()),
    "replaced logger Alpha must already be unsubscribed",
  );

  system.event_stream().publish(Info::new(String::from("test"), 0, "after-replace"));
  system.run_until_idle();
  assert_eq!(*received_a.lock(), vec![String::from("before-replace")], "Alpha must not receive events after removal");
  assert_eq!(
    *received_b.lock(),
    vec![String::from("before-replace"), String::from("after-replace")],
    "retained logger Beta must keep receiving events",
  );
  assert_eq!(*received_c.lock(), vec![String::from("after-replace")], "new logger Gamma must receive events");
}

#[test]
fn start_default_loggers_unsubscribes_auto_started_default_logger() {
  let started = Arc::new(spin::Mutex::new(Vec::new()));
  let received = Arc::new(spin::Mutex::new(Vec::new()));
  let stopped = Arc::new(AtomicBool::new(false));
  let mut system = ActorSystem::new("ReplaceDefaultLogger", Arc::new(ChannelBoundary::new()));
  let default_logger = system.resolve_actor_ref(&system.system_guardian().path().with_child("log1-DefaultLogger"));
  let custom = system.actor_of(recording_logger_props(Some("LoggerInitialized"), &started, &received, &stopped));

  system
    .event_stream()
    .start_default_loggers(slice::from_ref(&custom), LogLevel::Info)
    .expect("replacing auto-started DefaultLogger must succeed");

  assert!(
    !system.event_stream().unsubscribe(Some(default_logger), EventLogLevel::Info.event_class()),
    "auto-started DefaultLogger must be unsubscribed when replaced by start_default_loggers",
  );
}

#[test]
fn with_setup_and_failure_catcher_catches_panicking_configured_logger_during_startup() {
  struct PanickingLogger;

  impl Actor for PanickingLogger {
    fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      assert!(!message.is::<InitializeLogger>(), "logger boom");
      Ok(())
    }
  }

  struct RecordingCatcher {
    caught: Arc<AtomicBool>,
  }

  impl FailureCatcher for RecordingCatcher {
    fn run(&self, body: &mut dyn FnMut()) -> RunOutcome {
      let outcome = UnwindCatcher.run(body);
      if matches!(outcome, fraktor_actor_port::supervision::RunOutcome::Failed { .. }) {
        self.caught.store(true, Ordering::SeqCst);
      }
      outcome
    }
  }

  let caught = Arc::new(AtomicBool::new(false));
  let catcher = Arc::new(RecordingCatcher { caught: Arc::clone(&caught) });
  let setup = ActorSystemSetup::empty()
    .and(LoggingSettings::defaults().with_logger_startup_timeout(Duration::from_millis(20)))
    .and(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::new("Panicking", Props::new(|| PanickingLogger))]));

  let outcome = catch_unwind(|| {
    let _system = ActorSystem::with_setup_and_failure_catcher(
      "PanickingLoggerBoot",
      Arc::new(ChannelBoundary::new()),
      setup,
      catcher,
    );
  });

  assert!(caught.load(Ordering::SeqCst), "explicit failure_catcher must be active before configured loggers start");
  assert!(outcome.is_err(), "system startup must fail when the configured logger panics during initialization");
}

/// #2770: In a mixed-dispatcher system where some dispatchers have threads
/// and `pekko.actor.default-dispatcher` is caller-driven, waiting for a
/// configured logger during startup must keep driving pending work on the
/// caller-driven list until the logger replies or the startup timeout elapses.
#[cfg(feature = "blocking-api")]
#[test]
fn mixed_dispatcher_startup_drives_caller_driven_work_while_waiting_for_logger() {
  use alloc::boxed::Box;
  use core::result::Result as CoreResult;
  use fraktor_actor_port::{
    DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable, WakeSignal, WakeSignalFactory,
  };
  use std::thread;

  use crate::kernel::actor::actor_ref::ActorRef;
  use crate::kernel::dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
  use crate::kernel::tests::{dilated, CondvarSignal};

  struct CondvarSignals;
  impl WakeSignalFactory for CondvarSignals {
    fn new_signal(&self) -> Box<dyn WakeSignal> {
      Box::new(CondvarSignal::new())
    }
  }

  struct ThreadPerTask;
  impl DispatcherExecutor for ThreadPerTask {
    fn execute(&self, runnable: Runnable) -> CoreResult<(), ExecutionFailure> {
      thread::spawn(move || runnable.run());
      Ok(())
    }

    fn shutdown(&self) {}
  }

  struct ThreadPerTaskFactory;
  impl DispatcherExecutorFactory for ThreadPerTaskFactory {
    fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
      Box::new(ThreadPerTask)
    }

    fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
      Box::new(ThreadPerTask)
    }
  }

  struct CallerDrivenReplier;
  impl Actor for CallerDrivenReplier {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if let Some(reply_to) = message.downcast_ref::<ActorRef>() {
        context.tell(reply_to, LoggerInitialized);
      }
      Ok(())
    }
  }

  struct PooledDelegatingLogger(Arc<StartupIdle>);
  impl Actor for PooledDelegatingLogger {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.is::<InitializeLogger>() {
        let reply_to = context.sender();
        // The startup thread waits for this logger from before it got the
        // message. Its next sleep shows that it found the caller-driven list
        // empty before this logger queues work there.
        self.0.wait_for_the_next();
        let helper = context
          .actor_of(Props::new(|| CallerDrivenReplier).with_dispatcher(DEFAULT_DISPATCHER_ID), "reply-helper")
          .expect("caller-driven helper must be created");
        context.tell(&helper, reply_to);
      }
      Ok(())
    }
  }

  let idle = Arc::new(StartupIdle::default());
  let logger = Props::new({
    let idle = Arc::clone(&idle);
    move || PooledDelegatingLogger(Arc::clone(&idle))
  });
  let dispatchers = Dispatchers::with_defaults().with_executor(
    "logger-pool",
    Arc::from(Box::new(ThreadPerTaskFactory) as Box<dyn DispatcherExecutorFactory>),
    Throughput::new(1),
  );
  let setup = ActorSystemSetup::empty()
    .and(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .and(dispatchers)
    .and(LoggingSettings::defaults().with_logger_startup_timeout(dilated(Duration::from_millis(400))))
    .and(
      LoggersSetup::defaults()
        .with_loggers_dispatcher("logger-pool")
        .with_loggers(vec![LoggerSpec::new("PooledDelegating", logger)]),
    );

  let system = idle
    .watch(|| ActorSystem::try_with_setup("MixedDispatcherLoggerBoot", Arc::new(ChannelBoundary::new()), setup))
    .expect("mixed-dispatcher startup must drive caller-driven work while waiting for loggers");
  drop(system.terminate());
}

/// #2848: When `pekko.actor.default-dispatcher` runs on a thread pool provided
/// via `BootstrapSetup::with_default_execution_context` (leaving no dedicated
/// pinned factory) and the configured logger runs on a caller-driven `Pinned`
/// dispatcher, startup must still drive manual logger work until initialization
/// completes.
#[cfg(feature = "blocking-api")]
#[test]
fn mixed_default_pool_and_by_hand_logger_starts_cleanly() {
  use alloc::boxed::Box;
  use fraktor_actor_port::{ExecutionFailure, WakeSignal, WakeSignalFactory};
  use std::thread;

  use crate::kernel::actor::scheduler::TaskExecutor;
  use crate::kernel::actor::setup::BootstrapSetup;
  use crate::kernel::dispatch::{
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, DEFAULT_DISPATCHER_ID,
    INTERNAL_DISPATCHER_ID,
  };
  use crate::kernel::tests::{dilated, CondvarSignal};

  struct CondvarSignals;
  impl WakeSignalFactory for CondvarSignals {
    fn new_signal(&self) -> Box<dyn WakeSignal> {
      Box::new(CondvarSignal::new())
    }
  }

  struct ThreadPerTaskContext(Arc<StartupIdle>);
  impl TaskExecutor for ThreadPerTaskContext {
    fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
      let idle = Arc::clone(&self.0);
      thread::spawn(move || {
        // The startup thread finds its manual queue empty before `/system`
        // schedules the `ByHand` pinned logger.
        idle.wait_for_the_next();
        task();
      });
      Ok(())
    }
  }

  let started = Arc::new(spin::Mutex::new(Vec::new()));
  let received = Arc::new(spin::Mutex::new(Vec::new()));
  let stopped = Arc::new(AtomicBool::new(false));
  let logger = LoggerSpec::new(
    "PinnedByHandLogger",
    Props::new({
      let started = Arc::clone(&started);
      let received = Arc::clone(&received);
      let stopped = Arc::clone(&stopped);
      move || RecordingLogger {
        answer: Some("LoggerInitialized"),
        started: Arc::clone(&started),
        received: Arc::clone(&received),
        stopped: Arc::clone(&stopped),
      }
    }),
  );

  let idle = Arc::new(StartupIdle::default());
  let dispatchers = Dispatchers::with_defaults().with_config_if_absent(DispatcherConfig {
    id: String::from("pinned-logger-dispatcher"),
    kind: DispatcherKind::Pinned,
  });
  // The boundary has no threads for the internal dispatcher.
  let mut internal_is_default = DispatchSettings::new();
  internal_is_default.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let setup = ActorSystemSetup::empty()
    .and(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .and(BootstrapSetup::new().with_default_execution_context(Arc::new(ThreadPerTaskContext(Arc::clone(&idle)))))
    .and(dispatchers)
    .and(internal_is_default)
    .and(LoggingSettings::defaults().with_logger_startup_timeout(dilated(Duration::from_millis(500))))
    .and(LoggersSetup::defaults().with_loggers_dispatcher("pinned-logger-dispatcher").with_loggers(vec![logger]));

  let system = idle
    .watch(|| ActorSystem::try_with_setup("DefaultPoolByHandLoggerBoot", Arc::new(ChannelBoundary::new()), setup))
    .expect("startup must drive ByHand pinned logger when default dispatcher is pool-backed");
  assert_eq!(started.lock().as_slice(), ["log1-PinnedByHandLogger"]);
  drop(system.terminate());
}
