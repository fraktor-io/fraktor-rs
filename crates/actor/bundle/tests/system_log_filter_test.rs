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

//! #3990: the scheduler of a system and its handler of uncaught failures write to the
//! log of the system, which asks the logging filter before it publishes
//! (`ActorSystem.scala:875-880, 987-996`, `Logging.scala:1238`). The timeout of the
//! scheduler's `close` is thrown and not logged, so the dispatcher reports it without the
//! filter (`AbstractDispatcher.scala:220-224`).
//!
//! #4006: each of these lines has the source and the class of the log of the system
//! (`ActorSystem.scala:992-994`), and the filter is asked with them. The timeout has those of the
//! dispatcher.

use std::any;
use std::thread;

use fraktor_actor_kernel::kernel::actor::logging::LogLevel;

use crate::support::{Allowed, LogLine, Question, SystemLog, DISPATCHER, DISPATCHER_CLASS, SYSTEM_CLASS};

const EVERYTHING: Allowed = Allowed { errors: true, warnings: true, infos: true };
const NOTHING: Allowed = Allowed { errors: false, warnings: false, infos: false };

const TASK_FAILED: &str = "exception while executing timer task";
const THREAD_FAILED: &str = "exception on LARS’ timer thread";
const THREAD_REPLACED: &str = "starting new LARS thread";
const THREAD_NOT_REPLACED: &str = "LARS cannot start new thread, ship’s going down!";

/// An error in the log of the system.
fn error(message: &str, cause: (&str, &str)) -> LogLine {
  let cause = Some((cause.0.to_owned(), Some(cause.1.to_owned())));
  LogLine {
    level: LogLevel::Error,
    source: SystemLog::source(),
    class: SYSTEM_CLASS,
    message: message.to_owned(),
    cause,
  }
}

/// What the filter is asked for the log of the system.
fn questions<const N: usize>(levels: [LogLevel; N]) -> [Question; N] {
  levels.map(|level| Question { level, source: SystemLog::source(), class: None })
}

/// The error of the scheduler for a `panic!` with a plain text.
fn scheduler_error(message: &str, panicked: &str) -> LogLine {
  error(message, (any::type_name::<&'static str>(), panicked))
}

fn uncaught(thread: &str, cause: (&str, &str)) -> LogLine {
  error(&format!("Uncaught error from thread [{thread}]"), cause)
}

/// The error of the handler for the thread of the scheduler, which fails with the text of
/// what it has logged itself.
fn thread_ended() -> LogLine {
  uncaught("SystemLog-scheduler-1", (any::type_name::<String>(), "the report failed"))
}

fn thread_replaced() -> LogLine {
  LogLine {
    level: LogLevel::Info,
    source: SystemLog::source(),
    class: SYSTEM_CLASS,
    message: THREAD_REPLACED.to_owned(),
    cause: None,
  }
}

/// `LightArrayRevolverScheduler.scala:190-197`. The default loggers have stopped by then,
/// and the filter is still the one of the user.
#[test]
fn a_task_that_fails_on_close_is_not_logged_when_the_filter_refuses_errors() {
  let mut log = SystemLog::start(NOTHING, false);

  log.end_with_a_failing_task();

  assert_eq!(log.take_lines(), []);
  assert_eq!(log.take_asked(), questions([LogLevel::Error]));
}

#[test]
fn a_task_that_fails_on_close_is_logged_when_the_filter_allows_errors() {
  let mut log = SystemLog::start(EVERYTHING, false);

  log.end_with_a_failing_task();

  assert_eq!(log.take_lines(), [scheduler_error(TASK_FAILED, "the task failed on close")]);
  assert_eq!(log.take_asked(), questions([LogLevel::Error]));
}

/// `LightArrayRevolverScheduler.scala:307-316`.
#[test]
fn a_failed_thread_is_not_logged_when_the_filter_refuses_errors() {
  let log = SystemLog::start(Allowed { errors: false, ..EVERYTHING }, false);

  log.fail_the_thread();

  assert_eq!(log.take_lines(), [thread_replaced()]);
  assert_eq!(log.take_asked(), questions([LogLevel::Error, LogLevel::Info, LogLevel::Error]));
}

#[test]
fn a_new_thread_is_not_logged_when_the_filter_refuses_infos() {
  let log = SystemLog::start(Allowed { infos: false, ..EVERYTHING }, false);

  log.fail_the_thread();

  let failed = scheduler_error(THREAD_FAILED, "the report failed");
  assert_eq!(log.take_lines(), [failed, thread_ended()]);
  assert_eq!(log.take_asked(), questions([LogLevel::Error, LogLevel::Info, LogLevel::Error]));
}

/// `LightArrayRevolverScheduler.scala:317-323`.
#[test]
fn a_thread_without_a_successor_is_not_logged_when_the_filter_refuses_errors() {
  let log = SystemLog::start(NOTHING, false);

  log.fail_the_last_thread();

  assert_eq!(log.take_lines(), []);
  assert_eq!(log.take_asked(), questions([LogLevel::Error, LogLevel::Info, LogLevel::Error, LogLevel::Error]));
}

#[test]
fn a_thread_without_a_successor_is_logged_when_the_filter_allows_everything() {
  let log = SystemLog::start(EVERYTHING, false);

  log.fail_the_last_thread();

  let refused = ("fraktor_actor_port::thread::no_thread::NoThread", "no thread is left");
  assert_eq!(
    log.take_lines(),
    [
      scheduler_error(THREAD_FAILED, "the report failed"),
      thread_replaced(),
      error(THREAD_NOT_REPLACED, refused),
      thread_ended(),
    ]
  );
  assert_eq!(log.take_asked(), questions([LogLevel::Error, LogLevel::Info, LogLevel::Error, LogLevel::Error]));
}

/// `AbstractDispatcher.scala:220-224`.
#[test]
fn the_timeout_of_the_close_is_published_whatever_the_filter_says() {
  for allowed in [NOTHING, EVERYTHING] {
    let mut log = SystemLog::start(allowed, false);

    log.end_with_a_task_that_runs_on();

    let lines = log.take_lines();
    let [timed_out] = lines.as_slice() else { panic!("the timeout is the only line: {lines:?}") };
    let text = timed_out.message.clone();
    assert!(text.starts_with("Future timed out after ["), "{text}");
    let of_the_system = error(&text, ("java.util.concurrent.TimeoutException", &text));
    assert_eq!(*timed_out, LogLine { source: DISPATCHER.to_owned(), class: DISPATCHER_CLASS, ..of_the_system });
    assert_eq!(log.take_asked(), [], "nobody asks the filter for a report of the dispatcher");
  }
}

#[test]
fn a_system_that_ends_without_a_failure_logs_nothing() {
  let mut log = SystemLog::start(EVERYTHING, false);

  log.end();

  assert_eq!(log.take_lines(), []);
  assert_eq!(log.take_asked(), []);
}

/// `LightArrayRevolverScheduler.scala:63-91`.
#[test]
fn a_raised_tick_is_logged_only_when_the_filter_allows_warnings() {
  let refused = SystemLog::start(Allowed { warnings: false, ..EVERYTHING }, true);
  let allowed = SystemLog::start(EVERYTHING, true);

  assert_eq!(refused.take_lines(), []);
  assert_eq!(refused.take_asked(), questions([LogLevel::Warning]));
  let lines = allowed.take_lines();
  let [warning] = lines.as_slice() else { panic!("the warning is the only line: {lines:?}") };
  let message = warning.message.clone();
  let expected =
    LogLine { level: LogLevel::Warning, source: SystemLog::source(), class: SYSTEM_CLASS, message, cause: None };
  assert_eq!(*warning, expected);
  assert_eq!(allowed.take_asked(), questions([LogLevel::Warning]));
  assert!(warning.message.starts_with("requirement failed: minimum supported pekko.scheduler.tick-duration"));
}

/// `ActorSystem.scala:875-880`. The failure leaves the run of the actor, as the receive
/// timeout is looked at outside the `try` of its cell (`ActorCell.scala:568-585`).
#[test]
fn a_run_that_fails_uncaught_is_logged_only_when_the_filter_allows_errors() {
  let thread = thread::current().name().unwrap_or_default().to_owned();
  let logged = uncaught(&thread, (any::type_name::<&'static str>(), "no receive timeout type"));
  for (allowed, expected) in [(NOTHING, vec![]), (EVERYTHING, vec![logged])] {
    let mut log = SystemLog::start(allowed, false);

    log.fail_a_run();

    assert_eq!(log.take_lines(), expected);
    assert_eq!(log.take_asked(), questions([LogLevel::Error]));
  }
}
