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

use fraktor_actor_domain::event::LoggedCause;
use fraktor_actor_kernel::kernel::actor::logging::{
  empty_mdc, Debug, Error, Info, LogEvent, LogLevel as KernelLogLevel, Mdc, Warning,
};
use fraktor_actor_typed_kernel::logging::LogLevel;
use fraktor_testkit_typed::logging_test_kit::{LoggingEvent, LoggingTestKit};

const SOURCE: &str = "pekko://LoggingEventMissingMessage/user/subject";

/// A kernel event whose level, message, cause and cause message a case sets
/// freely.
struct Event {
  level: KernelLogLevel,
  message: Option<&'static str>,
  cause_name: Option<&'static str>,
  cause_message: Option<&'static str>,
  is_no_cause: bool,
  mdc: Mdc,
}

impl Event {
  fn new(
    level: KernelLogLevel,
    message: Option<&'static str>,
    cause_name: Option<&'static str>,
    cause_message: Option<&'static str>,
  ) -> Self {
    Self { level, message, cause_name, cause_message, is_no_cause: false, mdc: empty_mdc() }
  }

  /// An event whose cause is `Error.NoCause`, with a message that only a
  /// hand-made event can give it.
  fn with_no_cause(level: KernelLogLevel, cause_message: &'static str) -> Self {
    Self { is_no_cause: true, ..Self::new(level, None, None, Some(cause_message)) }
  }
}

impl LogEvent for Event {
  fn level(&self) -> KernelLogLevel {
    self.level
  }

  fn log_source(&self) -> &str {
    SOURCE
  }

  fn log_class(&self) -> i32 {
    0
  }

  fn message(&self) -> Option<&str> {
    self.message
  }

  fn mdc(&self) -> &Mdc {
    &self.mdc
  }

  fn logged_cause(&self) -> LoggedCause {
    match (self.is_no_cause, self.cause_name) {
      | (true, _) => LoggedCause::NoCause,
      | (false, None) => LoggedCause::Absent,
      | (false, Some(_)) => LoggedCause::Real,
    }
  }

  fn cause_name(&self) -> Option<&str> {
    self.cause_name
  }

  fn cause_message(&self) -> Option<&str> {
    self.cause_message
  }
}

fn converted(
  level: KernelLogLevel,
  cause_name: Option<&'static str>,
  cause_message: Option<&'static str>,
) -> LoggingEvent {
  LoggingEvent::from_log_event(&Event::new(level, None, cause_name, cause_message))
}

// Slf4jLogger.scala:94-127 logs an error or a warning with its message, or its
// cause's message when it has a cause; Logback keeps a null message null
// (TestAppender.scala:104).

#[test]
fn an_error_or_a_warning_without_a_message_takes_its_cause_message_or_stays_missing() {
  for level in [KernelLogLevel::Error, KernelLogLevel::Warning] {
    assert_eq!(converted(level, Some("IllegalStateException"), Some("boom")).message(), Some("boom"), "{level:?}");
    assert_eq!(converted(level, Some("IllegalStateException"), None).message(), None, "{level:?}");
    assert_eq!(converted(level, None, None).message(), None, "{level:?}");
  }
  // Only an error leaves out Error.NoCause; a warning's cause is its own
  // (Slf4jLogger.scala:96-116).
  let no_cause = |level, message| LoggingEvent::from_log_event(&Event::with_no_cause(level, message));
  assert_eq!(no_cause(KernelLogLevel::Error, "ignored").message(), None);
  assert_eq!(no_cause(KernelLogLevel::Warning, "kept").message(), Some("kept"));
  let kept = LoggingEvent::from_log_event(&Event::new(KernelLogLevel::Error, Some(""), Some("X"), Some("boom")));
  assert_eq!(kept.message(), Some(""), "an empty message is the event's own");
}

#[test]
fn only_an_error_or_a_warning_is_converted_with_its_cause() {
  // Slf4jLogger hands no throwable on for an info or a debug event, whatever
  // the event itself names (Slf4jLogger.scala:120-128).
  let cause = (Some("IllegalStateException"), Some("boom"));
  for (level, expected, message) in [
    (KernelLogLevel::Error, cause, "boom"),
    (KernelLogLevel::Warning, cause, "boom"),
    (KernelLogLevel::Info, (None, None), "null"),
    (KernelLogLevel::Debug, (None, None), "null"),
  ] {
    let event = converted(level, cause.0, cause.1);
    assert_eq!((event.cause_name(), event.cause_message()), expected, "{level:?}");
    assert_eq!(event.message(), Some(message), "{level:?}");
  }
}

#[test]
fn an_info_or_a_debug_event_without_a_message_is_formatted_as_null() {
  // Slf4jLogger passes the message as the argument of "{}", and SLF4J
  // formats a null argument as `null`.
  assert_eq!(
    LoggingEvent::from_log_event(&Info::new(SOURCE.to_owned(), 0, "x").without_message()).message(),
    Some("null")
  );
  assert_eq!(
    LoggingEvent::from_log_event(&Debug::new(SOURCE.to_owned(), 0, "x").without_message()).message(),
    Some("null")
  );
  assert_eq!(LoggingEvent::from_log_event(&Info::new(SOURCE.to_owned(), 0, "")).message(), Some(""));
}

#[test]
fn a_kernel_error_or_warning_without_a_message_converts_to_a_missing_message() {
  let error = Error::with_cause_name("IllegalStateException", SOURCE.to_owned(), 0, "x").without_message();
  let warning = Warning::new(SOURCE.to_owned(), 0, "x").without_message();

  assert_eq!(LoggingEvent::from_log_event(&error).message(), None);
  assert_eq!(LoggingEvent::from_log_event(&warning).message(), None);
}

// LoggingTestKitImpl.scala:64-74 reads a null message as empty for the
// contained text and the pattern only.

#[test]
fn text_and_pattern_read_a_missing_message_as_empty() {
  let missing = LoggingEvent::new(LogLevel::Warn, "x", "unused").without_message();
  let empty = LoggingEvent::new(LogLevel::Warn, "x", "");
  let null = LoggingEvent::new(LogLevel::Warn, "x", "null");

  assert!(LoggingTestKit::warn("").matches(&missing));
  assert!(!LoggingTestKit::warn("null").matches(&missing));
  assert!(LoggingTestKit::empty().with_message_regex("^$").matches(&missing));
  assert!(!LoggingTestKit::empty().with_message_regex("^null$").matches(&missing));

  assert!(LoggingTestKit::empty().with_message_regex("^$").matches(&empty));
  assert!(!LoggingTestKit::empty().with_message_regex("^null$").matches(&empty));
  assert!(!LoggingTestKit::empty().with_message_regex("^$").matches(&null));
  assert!(LoggingTestKit::empty().with_message_regex("^null$").matches(&null));
}

#[test]
fn a_custom_predicate_tells_missing_empty_and_null_apart() {
  let is_missing = LoggingTestKit::custom(|event| event.message().is_none());
  let is_empty = LoggingTestKit::custom(|event| event.message() == Some(""));
  let is_null = LoggingTestKit::custom(|event| event.message() == Some("null"));
  let missing = LoggingEvent::new(LogLevel::Info, "x", "unused").without_message();
  let empty = LoggingEvent::new(LogLevel::Info, "x", "");
  let null = LoggingEvent::new(LogLevel::Info, "x", "null");

  assert_eq!(
    [&missing, &empty, &null].map(|event| [is_missing.matches(event), is_empty.matches(event), is_null.matches(event)]),
    [[true, false, false], [false, true, false], [false, false, true]]
  );
}

#[test]
fn a_cause_filter_matches_an_event_without_a_message() {
  let caused = LoggingEvent::new(LogLevel::Error, "x", "unused").with_cause_named("MyError").without_message();
  let uncaused = LoggingEvent::new(LogLevel::Error, "x", "unused").without_message();

  assert!(LoggingTestKit::error_cause_named("MyError").matches(&caused));
  assert!(!LoggingTestKit::error_cause_named("MyError").matches(&uncaused));
}
