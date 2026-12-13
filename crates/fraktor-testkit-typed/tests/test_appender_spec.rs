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

//! Ported from Pekko's `TestAppenderSpec` (v2.0.0,
//! `actor-testkit-typed/src/test/scala/org/apache/pekko/actor/testkit/typed/scaladsl/TestAppenderSpec.scala`).
//!
//! The original logs through SLF4J loggers named after classes; the port logs
//! through `LogPublisher`s on the system's event stream whose source is the
//! name of a type, which the logging test kit takes as the logger's name. The
//! original's asynchronous logging from a `Future` becomes an actor that logs
//! when the system delivers its message.

use std::{
  any::{type_name, Any},
  panic::{self, AssertUnwindSafe},
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
  },
};

use fraktor_actor_kernel::kernel::actor::logging::{LogClass, LogLevel, LogPublisher};
use fraktor_actor_typed::behavior::{Behavior, Behaviors};
use fraktor_testkit_typed::{actor_test_kit::ActorTestKit, logging_test_kit::LoggingTestKit, TestException};

/// The class whose logger the original's `log` is.
struct TestAppenderSpec;

/// `AnotherLoggerClass`.
struct AnotherLoggerClass;

const NO_ARGS: &[&str] = &[];

fn logger<C: 'static>(kit: &ActorTestKit) -> LogPublisher {
  LogPublisher::new(&kit.system().classic().event_stream(), type_name::<C>(), LogClass::new(0))
}

fn panic_text(failure: &Box<dyn Any + Send>) -> String {
  failure
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| failure.downcast_ref::<&str>().map(|text| (*text).to_owned()))
    .unwrap_or_default()
}

fn assertion_error(code: impl FnOnce()) -> String {
  match panic::catch_unwind(AssertUnwindSafe(code)) {
    | Ok(()) => panic!("expected an AssertionError"),
    | Err(failure) => panic_text(&failure),
  }
}

#[test]
fn test_appender_and_logging_event_filter_must_filter_errors_without_cause() {
  let mut kit = ActorTestKit::new("TestAppenderSpec");
  let log = logger::<TestAppenderSpec>(&kit);
  LoggingTestKit::error("an error").with_occurrences(2).expect(kit.system(), || {
    log.log(LogLevel::Error, "an error", NO_ARGS);
    log.log(LogLevel::Error, "an error", NO_ARGS);
  });
  kit.shutdown_test_kit();
}

#[test]
fn test_appender_and_logging_event_filter_must_filter_errors_with_cause() {
  let mut kit = ActorTestKit::new("TestAppenderSpec");
  let log = logger::<TestAppenderSpec>(&kit);
  LoggingTestKit::error("err").with_cause::<TestException>().expect(kit.system(), || {
    log.error(Arc::new(TestException::new("an error")), "err", NO_ARGS);
  });
  kit.shutdown_test_kit();
}

#[test]
fn test_appender_and_logging_event_filter_must_filter_warnings() {
  let mut kit = ActorTestKit::new("TestAppenderSpec");
  let log = logger::<TestAppenderSpec>(&kit);
  LoggingTestKit::warn("a warning").with_occurrences(2).expect(kit.system(), || {
    log.log(LogLevel::Error, "an error", NO_ARGS);
    log.log(LogLevel::Warning, "a warning", NO_ARGS);
    log.log(LogLevel::Error, "an error", NO_ARGS);
    log.log(LogLevel::Warning, "a warning", NO_ARGS);
  });
  kit.shutdown_test_kit();
}

#[test]
fn test_appender_and_logging_event_filter_must_find_excess_messages() {
  let mut kit = ActorTestKit::new("TestAppenderSpec");
  let log = logger::<TestAppenderSpec>(&kit);
  let message = assertion_error(|| {
    LoggingTestKit::warn("a warning").with_occurrences(2).expect(kit.system(), || {
      log.log(LogLevel::Error, "an error", NO_ARGS);
      log.log(LogLevel::Warning, "a warning", NO_ARGS);
      log.log(LogLevel::Warning, "a warning", NO_ARGS);
      log.log(LogLevel::Error, "an error", NO_ARGS);
      // since this logging is synchronous it will notice 3 occurrences but
      // expecting 2, but note that it will not look for asynchronous excess
      // messages when occurrences > 0 and it has already found expected
      // number
      log.log(LogLevel::Warning, "a warning", NO_ARGS); // 3rd
    });
  });
  assert!(message.contains("Received 1 excess messages"), "{message}");
  kit.shutdown_test_kit();
}

#[test]
fn test_appender_and_logging_event_filter_must_only_filter_events_for_given_logger_name() {
  let mut kit = ActorTestKit::new("TestAppenderSpec");
  let log = logger::<TestAppenderSpec>(&kit);
  let another = logger::<AnotherLoggerClass>(&kit);
  let count = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&count);
  LoggingTestKit::custom(move |event| {
    counted.fetch_add(1, Ordering::SeqCst);
    event.message() == Some("Hello from right logger") && event.logger_name() == type_name::<AnotherLoggerClass>()
  })
  .with_occurrences(2)
  .with_logger_name(type_name::<AnotherLoggerClass>())
  .expect(kit.system(), || {
    another.log(LogLevel::Info, "Hello from right logger", NO_ARGS);
    log.log(LogLevel::Info, "Hello wrong logger", NO_ARGS);
    another.log(LogLevel::Info, "Hello from right logger", NO_ARGS);
  });
  assert_eq!(count.load(Ordering::SeqCst), 2);
  kit.shutdown_test_kit();
}

#[test]
fn test_appender_and_logging_event_filter_must_find_unexpected_events_with_occurrences_0() {
  let mut kit = ActorTestKit::new("TestAppenderSpec");
  let log = logger::<TestAppenderSpec>(&kit);
  LoggingTestKit::warn("a warning").with_occurrences(0).expect(kit.system(), || {
    log.log(LogLevel::Error, "an error", NO_ARGS);
    log.log(LogLevel::Warning, "another warning", NO_ARGS);
  });

  let message = assertion_error(|| {
    LoggingTestKit::warn("a warning").with_occurrences(0).expect(kit.system(), || {
      log.log(LogLevel::Error, "an error", NO_ARGS);
      log.log(LogLevel::Warning, "a warning", NO_ARGS);
      log.log(LogLevel::Warning, "another warning", NO_ARGS);
    });
  });
  assert!(message.contains("Received 1 excess messages"), "{message}");

  let message = assertion_error(|| {
    LoggingTestKit::warn("a warning").with_occurrences(0).expect(kit.system(), || {
      log.log(LogLevel::Warning, "a warning", NO_ARGS);
      log.log(LogLevel::Warning, "a warning", NO_ARGS);
    });
  });
  assert!(message.contains("Received 2 excess messages"), "{message}");
  kit.shutdown_test_kit();
}

#[test]
fn test_appender_and_logging_event_filter_must_find_unexpected_async_events_with_occurrences_0() {
  let mut kit = ActorTestKit::new("TestAppenderSpec");
  let log = logger::<TestAppenderSpec>(&kit);
  let logging = kit.spawn(Behaviors::receive_message(move |_: ()| -> Behavior<()> {
    log.log(LogLevel::Warning, "a warning", NO_ARGS);
    log.log(LogLevel::Warning, "a warning", NO_ARGS);
    Behaviors::same()
  }));
  let message = assertion_error(|| {
    LoggingTestKit::warn("a warning").with_occurrences(0).expect(kit.system(), || logging.tell(()));
  });
  assert!(message.contains("excess messages"), "{message}");
  kit.shutdown_test_kit();
}
