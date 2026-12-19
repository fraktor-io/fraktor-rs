// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2019-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! The expectation of the log events a block of test code causes.

use std::{
  any::{type_name, Any, TypeId},
  collections::BTreeMap,
  fmt,
  sync::Arc,
};

use fraktor_actor_typed::{actor_system::ActorSystem, logging::LogLevel};
use fraktor_testkit::event_filter::CauseHierarchy;
use regex_lite::Regex;

use crate::{
  logging_test_kit::{
    armed_expectation::ArmedExpectation, armed_filter::ArmedFilter, cause_filter::CauseFilter, LoggingEvent,
  },
  system_driver::SystemDriver,
  test_kit_settings::TestKitSettings,
  TestException,
};

/// The predicate of [`LoggingTestKit::with_custom`].
type CustomPredicate = Arc<dyn Fn(&LoggingEvent) -> bool + Send + Sync>;

/// The message regex of [`LoggingTestKit::dead_letters`].
const DEAD_LETTERS_REGEX: &str = ".*was not delivered.*dead letters encountered.*";

/// Expects log events while a block of test code runs.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.LoggingTestKit` and
/// its `LoggingTestKitImpl`. A test kit is a value: each `with_*` method
/// returns a new one with one more condition, and [`expect`](Self::expect)
/// runs a block and asserts that the events the conditions accept were
/// logged as often as [`with_occurrences`](Self::with_occurrences) asks, once
/// by default.
///
/// Pekko listens to Logback, where the system's event stream ends; the port
/// listens to the system's event stream itself, which carries the classic
/// kernel events and typed `TraceLogEvent` entries published by actors'
/// loggers.
#[derive(Clone)]
pub struct LoggingTestKit {
  occurrences: usize,
  log_level: Option<LogLevel>,
  logger_name: Option<String>,
  source: Option<String>,
  message_contains: Option<String>,
  message_regex: Option<Regex>,
  cause: Option<CauseFilter>,
  hierarchy: CauseHierarchy,
  typed_causes: Vec<(TypeId, &'static str)>,
  mdc: BTreeMap<String, String>,
  check_excess: bool,
  custom: Option<CustomPredicate>,
}

impl LoggingTestKit {
  /// The occurrences that leave the count unchecked.
  ///
  /// Mirrors the `Int.MaxValue` of `withOccurrences`, which Pekko does not
  /// count down.
  pub const UNLIMITED_OCCURRENCES: usize = usize::MAX;

  /// Returns a test kit without conditions, which accepts every event once.
  ///
  /// Mirrors `LoggingTestKit.empty`: one occurrence, and excess events fail.
  pub fn empty() -> Self {
    let mut hierarchy = CauseHierarchy::with_builtin();
    // `TestException extends RuntimeException with NoStackTrace`.
    hierarchy.declare_subclass(type_name::<TestException>(), "RuntimeException");
    hierarchy.declare_subclass(type_name::<TestException>(), "NoStackTrace");
    Self {
      occurrences: 1,
      log_level: None,
      logger_name: None,
      source: None,
      message_contains: None,
      message_regex: None,
      cause: None,
      hierarchy,
      typed_causes: vec![(TypeId::of::<TestException>(), type_name::<TestException>())],
      mdc: BTreeMap::new(),
      check_excess: true,
      custom: None,
    }
  }

  /// Returns a test kit for the events whose message contains `text`.
  ///
  /// Mirrors `LoggingTestKit.messageContains`.
  pub fn message_contains(text: impl Into<String>) -> Self {
    Self::empty().with_message_contains(text)
  }

  /// Returns a test kit for the trace events whose message contains
  /// `message_includes`.
  ///
  /// Mirrors `LoggingTestKit.trace(messageIncludes)`.
  pub fn trace(message_includes: impl Into<String>) -> Self {
    Self::message_contains(message_includes).with_log_level(LogLevel::Trace)
  }

  /// Returns a test kit for the debug events whose message contains
  /// `message_includes`.
  ///
  /// Mirrors `LoggingTestKit.debug(messageIncludes)`.
  pub fn debug(message_includes: impl Into<String>) -> Self {
    Self::message_contains(message_includes).with_log_level(LogLevel::Debug)
  }

  /// Returns a test kit for the info events whose message contains
  /// `message_includes`.
  ///
  /// Mirrors `LoggingTestKit.info(messageIncludes)`.
  pub fn info(message_includes: impl Into<String>) -> Self {
    Self::message_contains(message_includes).with_log_level(LogLevel::Info)
  }

  /// Returns a test kit for the warnings whose message contains
  /// `message_includes`.
  ///
  /// Mirrors `LoggingTestKit.warn(messageIncludes)`.
  pub fn warn(message_includes: impl Into<String>) -> Self {
    Self::message_contains(message_includes).with_log_level(LogLevel::Warn)
  }

  /// Returns a test kit for the warnings whose cause has the type `A`.
  ///
  /// Mirrors `LoggingTestKit.warn[A]`.
  pub fn warn_cause<A: Any>() -> Self {
    Self::empty().with_log_level(LogLevel::Warn).with_cause::<A>()
  }

  /// Returns a test kit for the errors whose message contains
  /// `message_includes`.
  ///
  /// Mirrors `LoggingTestKit.error(messageIncludes)`.
  pub fn error(message_includes: impl Into<String>) -> Self {
    Self::message_contains(message_includes).with_log_level(LogLevel::Error)
  }

  /// Returns a test kit for the errors whose cause has the type `A`.
  ///
  /// Mirrors `LoggingTestKit.error[A]`.
  pub fn error_cause<A: Any>() -> Self {
    Self::empty().with_log_level(LogLevel::Error).with_cause::<A>()
  }

  /// Returns a test kit for the errors whose cause is named `cause_name`.
  ///
  /// Mirrors `LoggingTestKit.error[A]` for an exception the kernel raises in
  /// Pekko's place and names, such as `ActorInitializationException`.
  pub fn error_cause_named(cause_name: impl Into<String>) -> Self {
    Self::empty().with_log_level(LogLevel::Error).with_cause_named(cause_name)
  }

  /// Returns a test kit for the events `test` accepts.
  ///
  /// Mirrors `LoggingTestKit.custom`.
  pub fn custom(test: impl Fn(&LoggingEvent) -> bool + Send + Sync + 'static) -> Self {
    Self::empty().with_custom(test)
  }

  /// Returns a test kit for the logging of dead letters.
  ///
  /// Mirrors `LoggingTestKit.deadLetters`.
  pub fn dead_letters() -> Self {
    Self::empty().with_log_level(LogLevel::Info).with_message_regex(DEAD_LETTERS_REGEX)
  }

  /// Returns this test kit expecting `occurrences` events.
  ///
  /// Mirrors `withOccurrences`: with more than zero, the excess events logged
  /// after the block once the count is reached are not looked for; with
  /// zero, the test kit waits `expect-no-message-default` after the block
  /// for asynchronous events; with
  /// [`UNLIMITED_OCCURRENCES`](Self::UNLIMITED_OCCURRENCES), no count is
  /// checked.
  #[must_use]
  pub fn with_occurrences(mut self, occurrences: usize) -> Self {
    self.occurrences = occurrences;
    self
  }

  /// Returns this test kit accepting only the events of `level`.
  ///
  /// Mirrors `withLogLevel`.
  #[must_use]
  pub fn with_log_level(mut self, level: LogLevel) -> Self {
    self.log_level = Some(level);
    self
  }

  /// Returns this test kit accepting only the events of the logger `name` and
  /// of the loggers below it.
  ///
  /// Mirrors `withLoggerName`, which installs the filter on the Logback
  /// logger of that name. A logger is below another when its name continues
  /// the other's with `.` or with Rust's `::`.
  #[must_use]
  pub fn with_logger_name(mut self, name: impl Into<String>) -> Self {
    self.logger_name = Some(name.into());
    self
  }

  /// Returns this test kit accepting only the events whose `pekkoSource` is
  /// `source`.
  ///
  /// Mirrors `withSource`.
  #[must_use]
  pub fn with_source(mut self, source: impl Into<String>) -> Self {
    self.source = Some(source.into());
    self
  }

  /// Returns this test kit accepting only the events whose message contains
  /// `text`.
  ///
  /// Mirrors `withMessageContains`.
  #[must_use]
  pub fn with_message_contains(mut self, text: impl Into<String>) -> Self {
    self.message_contains = Some(text.into());
    self
  }

  /// Returns this test kit accepting only the events whose message has a
  /// match of `pattern`.
  ///
  /// Mirrors `withMessageRegex`.
  ///
  /// # Panics
  ///
  /// Panics when `pattern` is not a regular expression, as `new Regex`
  /// throws `PatternSyntaxException`.
  #[must_use]
  pub fn with_message_regex(mut self, pattern: &str) -> Self {
    let regex = Regex::new(pattern).unwrap_or_else(|error| panic!("invalid message regex [{pattern}]: {error}"));
    self.message_regex = Some(regex);
    self
  }

  /// Returns this test kit accepting only the events whose cause has the
  /// type `A`.
  ///
  /// Mirrors `withCause[A]`.
  #[must_use]
  pub fn with_cause<A: Any>(mut self) -> Self {
    self.cause = Some(CauseFilter::Type { id: TypeId::of::<A>(), name: type_name::<A>() });
    self
  }

  /// Returns this test kit accepting only the events whose cause is named
  /// `cause_name`, or names a subclass of it.
  ///
  /// Mirrors `withCause[A]` for an exception the kernel names: as
  /// `isInstance` does, a cause matches the class it names and the classes
  /// above it in the hierarchy of the JVM's and Pekko's exceptions, and in
  /// the links [`with_cause_subclass`](Self::with_cause_subclass) adds.
  #[must_use]
  pub fn with_cause_named(mut self, cause_name: impl Into<String>) -> Self {
    self.cause = Some(CauseFilter::Named(cause_name.into()));
    self
  }

  /// Returns this test kit knowing that the cause named `child` is a subclass
  /// of the one named `parent`.
  ///
  /// Rust has no class hierarchy to read at run time, so a test declares the
  /// links of its own exceptions, as with the classic test kit's
  /// `declare_cause_subclass`.
  #[must_use]
  pub fn with_cause_subclass(mut self, child: impl Into<String>, parent: impl Into<String>) -> Self {
    self.hierarchy.declare_subclass(child, parent);
    self
  }

  /// Returns this test kit knowing that a cause value of the type `C` is a
  /// subclass of the cause named `parent`.
  ///
  /// The kernel names a cause value by its `Debug` text, so the link is kept
  /// on the type: a named filter then accepts a cause of the type `C` as the
  /// classic test kit's `declare_cause_subclass` would accept its name.
  #[must_use]
  pub fn with_cause_type_subclass<C: Any>(mut self, parent: impl Into<String>) -> Self {
    self.hierarchy.declare_subclass(type_name::<C>(), parent);
    if !self.typed_causes.iter().any(|(id, _)| *id == TypeId::of::<C>()) {
      self.typed_causes.push((TypeId::of::<C>(), type_name::<C>()));
    }
    self
  }

  /// Returns this test kit accepting only the events whose diagnostic context
  /// holds every entry of `mdc`.
  ///
  /// Mirrors `withMdc`.
  #[must_use]
  pub fn with_mdc(mut self, mdc: BTreeMap<String, String>) -> Self {
    self.mdc = mdc;
    self
  }

  /// Returns this test kit checking, or not, for excess events.
  ///
  /// Mirrors `withCheckExcess`.
  #[must_use]
  pub fn with_check_excess(mut self, check_excess: bool) -> Self {
    self.check_excess = check_excess;
    self
  }

  /// Returns this test kit accepting only the events `test` accepts.
  ///
  /// Mirrors `withCustom`.
  #[must_use]
  pub fn with_custom(mut self, test: impl Fn(&LoggingEvent) -> bool + Send + Sync + 'static) -> Self {
    self.custom = Some(Arc::new(test));
    self
  }

  /// Returns the number of events this test kit expects.
  pub const fn occurrences(&self) -> usize {
    self.occurrences
  }

  /// Returns whether this test kit fails on excess events.
  pub const fn check_excess(&self) -> bool {
    self.check_excess
  }

  /// Returns whether `event` meets every condition of this test kit.
  ///
  /// Mirrors `LoggingTestKitImpl.matches`. The logger name is not compared
  /// here: as in Pekko, it chooses which events the test kit is offered. The
  /// text and pattern read a missing message as empty, as `messageOrEmpty`
  /// does (LoggingTestKitImpl.scala:64-74); a custom predicate sees the
  /// message as the event has it.
  pub fn matches(&self, event: &LoggingEvent) -> bool {
    event.level().matches_filter(self.log_level)
      && self.source.as_deref().is_none_or(|source| source == event.source())
      && self.message_contains.as_deref().is_none_or(|text| event.message().unwrap_or_default().contains(text))
      && self.message_regex.as_ref().is_none_or(|regex| regex.is_match(event.message().unwrap_or_default()))
      && self.cause.as_ref().is_none_or(|cause| cause.accepts(event, &self.hierarchy, &self.typed_causes))
      && self.mdc.iter().all(|(key, value)| event.mdc().get(key) == Some(value))
      && self.custom.as_ref().is_none_or(|test| test(event))
  }

  /// Returns the name of the logger this test kit listens to, the root
  /// logger's empty name by default.
  pub(crate) fn effective_logger_name(&self) -> &str {
    self.logger_name.as_deref().unwrap_or("")
  }

  /// Returns whether this test kit is offered the events of `logger_name`:
  /// those of its own logger and of the loggers below it.
  pub(crate) fn listens_to(&self, logger_name: &str) -> bool {
    let own = self.effective_logger_name();
    own.is_empty()
      || logger_name
        .strip_prefix(own)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('.') || rest.starts_with("::"))
  }

  /// Runs `code` and asserts that the events of `system` this test kit
  /// accepts were logged as often as it expects, then returns what `code`
  /// returned.
  ///
  /// Mirrors `LoggingTestKit.expect`: the test kit waits for the expected
  /// events for the `filter-leeway` of the default settings, and stops
  /// listening when the block ends, normally or by a panic.
  ///
  /// # Panics
  ///
  /// Panics when fewer events arrive in time, or when more arrive and excess
  /// events are checked, as Pekko throws `AssertionError`; and resumes a
  /// panic of `code`.
  pub fn expect<T, M: Send + 'static>(&self, system: &ActorSystem<M>, code: impl FnOnce() -> T) -> T {
    self.expect_with_settings(system, TestKitSettings::new(), code)
  }

  /// Runs `code` as [`expect`](Self::expect) does, waiting with `settings`.
  ///
  /// Mirrors `expect` on a system whose `TestKitSettings` are `settings`.
  ///
  /// # Panics
  ///
  /// Panics as [`expect`](Self::expect) does.
  pub fn expect_with_settings<T, M: Send + 'static>(
    &self,
    system: &ActorSystem<M>,
    settings: TestKitSettings,
    code: impl FnOnce() -> T,
  ) -> T {
    let classic = system.classic();
    let driver = SystemDriver::new(classic.downgrade());
    let filter = Arc::new(ArmedFilter::new(self.clone()));
    let armed = ArmedExpectation::arm(classic, Arc::clone(&filter));
    // The stream hands an event to the listener as it is published, as
    // Logback hands it to the appender, so the count is up to date here.
    let result = code();
    // Wait some more when occurrences is zero to find asynchronous excess
    // events.
    if self.occurrences == 0 {
      filter.await_no_excess(&driver, settings.expect_no_message_default_timeout());
    }
    if !filter.await_done(&driver, settings.filter_leeway()) {
      let todo = filter.todo();
      if todo > 0 {
        panic!("Timeout ({:?}) waiting for {todo} messages on {self:?}.", settings.filter_leeway());
      } else if self.check_excess {
        panic!("Received {} excess messages on {self:?}.", -todo);
      }
    }
    drop(armed);
    result
  }
}

impl fmt::Debug for LoggingTestKit {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("LoggingTestKit")
      .field("occurrences", &self.occurrences)
      .field("log_level", &self.log_level)
      .field("logger_name", &self.logger_name)
      .field("source", &self.source)
      .field("message_contains", &self.message_contains)
      .field("message_regex", &self.message_regex.as_ref().map(Regex::as_str))
      .field("cause", &self.cause)
      .field("mdc", &self.mdc)
      .field("check_excess", &self.check_excess)
      .field("custom", &self.custom.as_ref().map(|_| "<function>"))
      .finish()
  }
}
