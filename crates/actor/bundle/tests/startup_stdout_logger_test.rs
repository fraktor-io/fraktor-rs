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

// #1187 (docs/pekko-differences.md row 185): Pekko v2.0.0 `ActorSystem.scala:985`
// calls `eventStream.startStdoutLogger(settings)` before `createScheduler()`
// (`ActorSystem.scala:996`), so a tick-duration adjustment warning emitted during
// `LightArrayRevolverScheduler` startup (`LightArrayRevolverScheduler.scala:62-87`)
// is printed to stdout by `StandardOutLogger` (`event/Logging.scala:85-205, 1005-1148`).
// `startDefaultLoggers` takes the logger off once the system has started, and
// `stopDefaultLoggers` sets it up again while the system shuts down.

use fraktor_actor_kernel::kernel::actor::address::AddressDisplay;
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::LoggingSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::configuration::SchedulerSettings;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::logging::{
  InitializeLogger, LogEvent, LoggerInitialized, LoggerSpec, LoggersSetup, Warning,
};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::Actor;
use fraktor_actor_kernel::kernel::actor::ActorContext;
use fraktor_actor_kernel::kernel::actor::Props;
use fraktor_actor_kernel::kernel::message::Message;

use fraktor_actor_kernel::kernel::actor;
use fraktor_actor_kernel::kernel::actor::logging;
use fraktor_actor_kernel::kernel::actor::logging::Debug;
use fraktor_actor_kernel::kernel::actor::logging::LogLevel;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::ActorIdentity;
use fraktor_actor_kernel::kernel::actor::Identify;
use fraktor_actor_kernel::kernel::actor::PoisonPill;
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message;
use std::env;
use std::panic;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;
use std::sync::Mutex;
const CHILD_ENV: &str = "FRAKTOR_TEST_RUN_STARTUP_STDOUT_CHILD";

fn expected_warning_fragment() -> &'static str {
  if cfg!(windows) {
    "requirement failed: minimum supported pekko.scheduler.tick-duration on Windows is 10ms, adjusted to 10ms now."
  } else {
    "requirement failed: minimum supported pekko.scheduler.tick-duration is 1ms, adjusted to 1ms now."
  }
}

#[test]
fn startup_tick_warning_reaches_stdout_via_standard_out_logger() {
  if env::var_os(CHILD_ENV).is_some() {
    let settings =
      SchedulerSettings::new(Duration::from_nanos(1)).with_error_on_tick_duration_verification_failed(false);
    let setup = ActorSystemSetup::empty().with_setup(settings);
    let system = ActorSystem::with_setup("TickWarnStdout", Arc::new(ChannelBoundary::new()), setup);
    let terminated = system.terminate();
    drop(terminated);
    return;
  }

  let target = exact_test_name("startup_tick_warning_reaches_stdout_via_standard_out_logger");
  let output = Command::new(env::current_exe().expect("test executable"))
    .arg("--exact")
    .arg(target)
    .arg("--nocapture")
    .env(CHILD_ENV, "1")
    .output()
    .expect("spawn child test process");

  assert!(
    output.status.success(),
    "child process failed: status={:?}, stderr={}",
    output.status,
    String::from_utf8_lossy(&output.stderr),
  );

  let stdout = String::from_utf8_lossy(&output.stdout);
  let expected = expected_warning_fragment();
  assert!(
    stdout.contains(expected),
    "expected startup tick warning on stdout via StandardOutLogger (ActorSystem.scala:985,996), got stdout: {stdout:?}",
  );
}

fn exact_test_name(fn_name: &str) -> String {
  let module = module_path!();
  match module.split_once("::") {
    | Some((_, rest)) => format!("{rest}::{fn_name}"),
    | None => fn_name.to_string(),
  }
}

/// Runs `case` in a child process of this test binary and returns what it
/// printed to its standard output.
fn stdout_of(test: &str, case: &str) -> String {
  let target = exact_test_name(test);
  let output = Command::new(env::current_exe().expect("test executable"))
    .arg("--exact")
    .arg(target)
    .arg("--nocapture")
    .env(CHILD_ENV, case)
    .output()
    .expect("spawn child test process");
  assert!(output.status.success(), "child process failed: {}", String::from_utf8_lossy(&output.stderr));
  String::from_utf8_lossy(&output.stdout).into_owned()
}

const AFTER_START: &str = "a warning published after the system has started";
const AFTER_TERMINATION: &str = "a warning published while the system shuts down";

// `startDefaultLoggers` unsubscribes `StandardOutLogger` once the system has
// started (`event/Logging.scala:173-175`). A warning published then is printed
// once, by the default logger (`:1155-1160`).
#[test]
fn the_standard_out_logger_leaves_once_the_system_has_started() {
  if env::var_os(CHILD_ENV).is_some() {
    let mut system = ActorSystem::new("StdoutAfterStart", Arc::new(ChannelBoundary::new()));
    system.event_stream().publish(Warning::new("test".to_string(), 0, AFTER_START));
    system.run_until_idle();
    drop(system.terminate());
    return;
  }
  let stdout = stdout_of("the_standard_out_logger_leaves_once_the_system_has_started", "1");
  assert_eq!(stdout.matches(AFTER_START).count(), 1, "got stdout: {stdout:?}");
}

// `stopDefaultLoggers` sets `StandardOutLogger` up again while the system shuts
// down (`event/Logging.scala:183-205`): a warning published then is printed.
#[test]
fn the_standard_out_logger_returns_while_the_system_shuts_down() {
  if env::var_os(CHILD_ENV).is_some() {
    let mut system = ActorSystem::new("StdoutAfterTermination", Arc::new(ChannelBoundary::new()));
    let stream = system.event_stream();
    drop(system.terminate_and_run());
    stream.publish(Warning::new("test".to_string(), 0, AFTER_TERMINATION));
    return;
  }
  let stdout = stdout_of("the_standard_out_logger_returns_while_the_system_shuts_down", "1");
  assert!(stdout.contains(AFTER_TERMINATION), "got stdout: {stdout:?}");
}

// #2026: start_default_loggers must publish Debug("logger <name> started")
// (Logging.scala:240) and Debug("Default Loggers started") (Logging.scala:177)
// with logSource "EventStream(<system>)".
#[test]
fn start_default_loggers_must_publish_logger_started_and_default_loggers_started_debug() {
  struct DebugRecorder {
    seen: Arc<Mutex<Vec<(String, String)>>>,
  }

  impl actor::Actor for DebugRecorder {
    fn receive(&mut self, _context: &mut actor::ActorContext<'_>, message: message::Message) -> Result<(), ActorError> {
      if let Some(debug) = message.downcast_ref::<Debug>() {
        self
          .seen
          .lock()
          .unwrap()
          .push((debug.log_source().to_string(), debug.message().expect("the event carries a message").to_string()));
      };
      Ok(())
    }
  }

  struct InitLogger;
  impl actor::Actor for InitLogger {
    fn receive(&mut self, context: &mut actor::ActorContext<'_>, message: message::Message) -> Result<(), ActorError> {
      if message.is::<logging::InitializeLogger>() {
        context.sender().tell(logging::LoggerInitialized, context.self_ref());
      };
      Ok(())
    }
  }

  let mut system = ActorSystem::new("LoggerStartDebug", Arc::new(ChannelBoundary::new()));
  let seen = Arc::new(Mutex::new(Vec::new()));
  let slot = Arc::clone(&seen);
  let recorder = system
    .actor_of_named(actor::Props::new(move || DebugRecorder { seen: Arc::clone(&slot) }), "debug-recorder")
    .unwrap();
  system.event_stream().subscribe(Some(recorder), EventClass::of::<Debug>());

  let logger = system.actor_of_named(actor::Props::new(|| InitLogger), "log1-DefaultLogger").unwrap();
  system.event_stream().start_default_loggers(&[logger], LogLevel::Debug).expect("the logger starts");
  system.run_until_idle();

  let expected_source = format!("EventStream({})", AddressDisplay::new(system.dead_letters().path().root().address()));
  let records = seen.lock().unwrap().clone();
  assert_eq!(
    records,
    vec![
      (expected_source.clone(), String::from("logger log1-DefaultLogger started")),
      (expected_source, String::from("Default Loggers started")),
    ],
    "expected start_default_loggers to publish logger started and Default Loggers started Debug events",
  );
}

// #2026: start_default_loggers writes "error while starting up loggers" and
// the failure details to stderr when a logger fails to start (Logging.scala:183-184).
#[test]
fn start_default_loggers_must_write_error_to_stderr_when_a_logger_fails_to_start() {
  struct WrongLogger;
  impl actor::Actor for WrongLogger {
    fn receive(&mut self, context: &mut actor::ActorContext<'_>, message: message::Message) -> Result<(), ActorError> {
      if message.is::<logging::InitializeLogger>() {
        context.sender().tell("not-initialized", context.self_ref());
      };
      Ok(())
    }
  }

  if env::var_os(CHILD_ENV).is_some() {
    let mut system = ActorSystem::new("LoggerStartStderr", Arc::new(ChannelBoundary::new()));
    let logger = system.actor_of_named(actor::Props::new(|| WrongLogger), "log1-WrongLogger").unwrap();
    let result = system.event_stream().start_default_loggers(&[logger], LogLevel::Info);
    assert!(result.is_err(), "expected start_default_loggers to fail");
    drop(system.terminate());
    return;
  }

  let target = exact_test_name("start_default_loggers_must_write_error_to_stderr_when_a_logger_fails_to_start");
  let output = Command::new(env::current_exe().expect("test executable"))
    .arg("--exact")
    .arg(target)
    .arg("--nocapture")
    .env(CHILD_ENV, "1")
    .output()
    .expect("spawn child test process");

  assert!(
    output.status.success(),
    "child process failed: status={:?}, stderr={}",
    output.status,
    String::from_utf8_lossy(&output.stderr),
  );
  let stderr = String::from_utf8_lossy(&output.stderr);
  assert!(
    stderr.contains("error while starting up loggers\n"),
    "expected stderr header from start_default_loggers, got stderr: {stderr:?}",
  );
  let expected_detail = "org.apache.pekko.event.Logging$LoggerInitializationException: Logger log1-WrongLogger did \
                         not respond with LoggerInitialized, sent instead not-initialized";
  assert!(
    stderr.contains(expected_detail),
    "expected stderr failure detail from start_default_loggers, got stderr: {stderr:?}",
  );
}

// #2024: ActorSystem startup must start the configured loggers (defaulting to
// DefaultLogger under /system/log1-* per reference.conf:19, ActorRefProvider.scala:626,
// Logging.scala:124-187) without requiring callers to invoke start_default_loggers manually.
#[test]
fn actor_system_startup_must_start_default_logger_automatically() {
  let mut system = ActorSystem::new("DefaultLoggerStartup", Arc::new(ChannelBoundary::new()));
  system.run_until_idle();

  let selection = system.actor_selection_from_string("/system/log1-*");
  let ask = selection.ask(Identify::new(1_u32));
  system.run_until_idle();

  let response = ask.try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)));
  let started_logger =
    response.ok().and_then(|msg| msg.downcast_ref::<ActorIdentity>().and_then(|id| id.actor_ref().cloned()));
  assert!(
    started_logger.is_some(),
    "ActorSystem startup did not start any default logger actor under /system/log1-* (#2024)"
  );
  assert_eq!(started_logger.unwrap().path().name(), "log1-DefaultLogger");
}

#[test]
fn actor_system_startup_failure_terminates_half_started_system() {
  struct StopTracker {
    reply: bool,
    stopped: Arc<AtomicBool>,
  }

  impl Actor for StopTracker {
    fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
      if message.is::<InitializeLogger>() && self.reply {
        context.tell(&context.sender(), LoggerInitialized);
      };
      Ok(())
    }

    fn post_stop(&mut self) -> Result<(), ActorError> {
      self.stopped.store(true, Ordering::SeqCst);
      Ok(())
    }
  }

  let first_stopped = Arc::new(AtomicBool::new(false));
  let second_stopped = Arc::new(AtomicBool::new(false));
  let make_setup = |first: &Arc<AtomicBool>, second: &Arc<AtomicBool>| {
    let first = Arc::clone(first);
    let second = Arc::clone(second);
    ActorSystemSetup::empty()
      .and(LoggingSettings::defaults().with_logger_startup_timeout(Duration::from_millis(20)))
      .and(LoggersSetup::defaults().with_loggers(vec![
        LoggerSpec::new("First", Props::new(move || StopTracker { reply: true, stopped: Arc::clone(&first) })),
        LoggerSpec::new("Silent", Props::new(move || StopTracker { reply: false, stopped: Arc::clone(&second) })),
      ]))
  };

  let err = ActorSystem::try_with_setup(
    "FailingTrySetup",
    Arc::new(ChannelBoundary::new()),
    make_setup(&first_stopped, &second_stopped),
  )
  .expect_err("try_with_setup must fail on silent logger");
  assert!(err.to_string().contains("Could not start logger"), "{err}");
  assert!(
    first_stopped.load(std::sync::atomic::Ordering::SeqCst),
    "try_with_setup must terminate the half-started system on failure",
  );

  let first_stopped_panic = Arc::new(AtomicBool::new(false));
  let second_stopped_panic = Arc::new(AtomicBool::new(false));
  let panicked = panic::catch_unwind(panic::AssertUnwindSafe(|| {
    let _system = ActorSystem::with_setup(
      "FailingWithSetup",
      Arc::new(ChannelBoundary::new()),
      make_setup(&first_stopped_panic, &second_stopped_panic),
    );
  }));
  assert!(panicked.is_err(), "with_setup must panic when a configured logger fails to start");
  assert!(
    first_stopped_panic.load(std::sync::atomic::Ordering::SeqCst),
    "with_setup must terminate the half-started system before panicking",
  );
}

// #2776: Pekko v2.0.0 `LoggerMailbox.cleanUp` (`LoggerMailbox.scala:52-74`,
// `reference.conf:775-776`) drains remaining log events from a stopping logger
// to `StandardOutLogger` when within the active log level, skipping events
// above the level or when logging is off.
#[test]
fn logger_cleanup_prints_remaining_log_lines_to_stdout_without_event_sink() {
  if let Ok(case) = env::var(CHILD_ENV) {
    let setup = ActorSystemSetup::empty().and(LoggingSettings::defaults().with_log_level(LogLevel::Warning));
    let mut system = ActorSystem::with_setup("LoggerCleanupStdout", Arc::new(ChannelBoundary::new()), setup);
    system.run_until_idle();

    let ask = system.actor_selection_from_string("/system/log1-*").ask(Identify::new(1_u32));
    system.run_until_idle();
    let logger = ask
      .try_await_result(TestTimeFactor::from_env().dilated(Duration::from_secs(1)))
      .ok()
      .and_then(|msg| msg.downcast_ref::<ActorIdentity>().and_then(|id| id.actor_ref().cloned()))
      .expect("default logger actor must be running");

    match case.as_str() {
      | "within-level" => {
        logger.tell(PoisonPill, system.dead_letters());
        logger.tell(Warning::new("cleanup-src".to_string(), 0, "left-warning-line"), system.dead_letters());
        logger.tell(Debug::new("cleanup-src".to_string(), 0, "left-debug-line"), system.dead_letters());
        system.run_until_idle();
      },
      | "logging-off" => {
        system.event_stream().set_log_level(LogLevel::Off);
        logger.tell(PoisonPill, system.dead_letters());
        logger.tell(Warning::new("cleanup-src".to_string(), 0, "left-when-off"), system.dead_letters());
        system.run_until_idle();
      },
      | other => panic!("unknown case: {other}"),
    }
    return;
  }

  let within_level =
    stdout_of("logger_cleanup_prints_remaining_log_lines_to_stdout_without_event_sink", "within-level");
  assert_eq!(
    within_level.matches("left-warning-line").count(),
    1,
    "expected remaining warning log line once on stdout, got: {within_level:?}",
  );
  assert!(
    !within_level.contains("left-debug-line"),
    "expected above-level debug log line to be skipped, got: {within_level:?}",
  );

  let logging_off = stdout_of("logger_cleanup_prints_remaining_log_lines_to_stdout_without_event_sink", "logging-off");
  assert!(!logging_off.contains("left-when-off"), "expected no log line when logging is off, got: {logging_off:?}",);
}
