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

//! The predicate that decides whether a log event is expected.

use core::any::{type_name, Any, TypeId};
use core::fmt;
use std::string::String;
use std::string::ToString;

use fraktor_actor_domain::event::{EventFilterDecision, LoggedCause};
use fraktor_actor_kernel::kernel::actor::logging::{LogEvent, LogLevel};
use regex_lite::Regex;

use super::EventFilter;
use crate::event_filter::CauseHierarchy;

/// The cause class whose instances Pekko throws without a stack trace.
///
/// Mirrors `scala.util.control.NoStackTrace`, which `Error.NoCause` extends
/// (Logging.scala:869).
const NO_STACK_TRACE: &str = "NoStackTrace";

/// The class of every cause.
const THROWABLE: &str = "Throwable";

/// How a filter's text narrows the events it matches.
///
/// Mirrors the one text a Pekko `EventFilter` carries: a `message` is
/// compared whole, a `start` as a prefix, and a `pattern` is a regular
/// expression searched for anywhere in the message.
#[derive(Clone, Debug)]
pub(super) enum EventFilterText {
  /// No text restriction.
  Any,
  /// The whole text must equal this.
  Exact(String),
  /// The text must start with this.
  Start(String),
  /// The text must contain a match of this.
  Pattern(Regex),
}

impl EventFilterText {
  /// Returns whether `text` satisfies this restriction.
  ///
  /// Mirrors `EventFilter.doMatch`, which converts the message to a string
  /// and writes a `null` one as `"null"` (TestEventListener.scala:150-157),
  /// so a `None` text is compared as `"null"`.
  fn matches(&self, text: Option<&str>) -> bool {
    let text = text.unwrap_or("null");
    match self {
      | EventFilterText::Any => true,
      | EventFilterText::Exact(expected) => text == expected.as_str(),
      | EventFilterText::Start(prefix) => text.starts_with(prefix.as_str()),
      | EventFilterText::Pattern(pattern) => pattern.is_match(text),
    }
  }
}

/// The class of the cause an error filter expects.
///
/// Mirrors the `throwable: Class[_]` of Pekko's `ErrorFilter`, which compares
/// it with the class of `Error.NoCause` itself (TestEventListener.scala:334).
/// A class of the application that is called `NoCause` is
/// [`Named`](Self::Named).
#[derive(Clone, Debug)]
pub(super) enum FilterCause {
  /// The class of `Error.NoCause`, which accepts any cause.
  NoCause,
  /// The class with this name.
  Named(String),
}

/// The concrete type of the cause value an error filter expects, with its
/// name for the filter's `Debug` output.
#[derive(Clone, Copy)]
pub(super) struct CauseType {
  id: TypeId,
  name: &'static str,
}

impl fmt::Debug for CauseType {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.name)
  }
}

impl EventFilter {
  /// Creates the filter for error events, whatever cause they carry.
  ///
  /// Mirrors `EventFilter.error()`, which builds an `ErrorFilter` for
  /// `Logging.Error.NoCause`'s class.
  pub fn error() -> Self {
    Self {
      level: LogLevel::Error,
      cause: Some(FilterCause::NoCause),
      cause_type: None,
      source: None,
      text: EventFilterText::Any,
      occurrences: usize::MAX,
    }
  }

  /// Creates the filter for warning events.
  ///
  /// Mirrors `EventFilter.warning()`.
  pub fn warning() -> Self {
    Self {
      level: LogLevel::Warning,
      cause: None,
      cause_type: None,
      source: None,
      text: EventFilterText::Any,
      occurrences: usize::MAX,
    }
  }

  /// Creates the filter for info events.
  ///
  /// Mirrors `EventFilter.info()`.
  pub fn info() -> Self {
    Self {
      level: LogLevel::Info,
      cause: None,
      cause_type: None,
      source: None,
      text: EventFilterText::Any,
      occurrences: usize::MAX,
    }
  }

  /// Creates the filter for debug events.
  ///
  /// Mirrors `EventFilter.debug()`.
  pub fn debug() -> Self {
    Self {
      level: LogLevel::Debug,
      cause: None,
      cause_type: None,
      source: None,
      text: EventFilterText::Any,
      occurrences: usize::MAX,
    }
  }

  /// Creates the error filter narrowed to the cause whose class name is
  /// `cause_name`.
  ///
  /// Mirrors `EventFilter[A]()`, which takes the runtime class of the cause
  /// type. The port takes the name that the cause reports. The name `NoCause`
  /// is a name like any other: [`error`](Self::error) is the filter that
  /// accepts any cause.
  pub fn typed(cause_name: &str) -> Self {
    Self {
      level: LogLevel::Error,
      cause: Some(FilterCause::Named(cause_name.to_string())),
      cause_type: None,
      source: None,
      text: EventFilterText::Any,
      occurrences: usize::MAX,
    }
  }

  /// Creates the error filter narrowed to the events whose cause value has
  /// the concrete type `T`.
  ///
  /// Mirrors `EventFilter[A]()`, which compares the runtime class of the
  /// cause (`ClassTag.runtimeClass`) rather than its name. An actor of the
  /// port fails with `panic_any(value)`, and the event keeps that value, so
  /// the filter reads its type even when the catcher cannot name it.
  /// Rust values have no subclasses, so only the exact type `T` matches;
  /// the names of Pekko's exception hierarchy go through
  /// [`typed`](Self::typed).
  pub fn of<T: Any>() -> Self {
    Self {
      level: LogLevel::Error,
      cause: None,
      cause_type: Some(CauseType { id: TypeId::of::<T>(), name: type_name::<T>() }),
      source: None,
      text: EventFilterText::Any,
      occurrences: usize::MAX,
    }
  }

  /// Returns how many matching events this filter expects.
  ///
  /// `usize::MAX` means the count is not checked, which is the default;
  /// [`with_occurrences`](Self::with_occurrences) narrows it to an exact count.
  pub fn occurrences(&self) -> usize {
    self.occurrences
  }

  /// Returns whether `matched` has reached this filter's expected count.
  ///
  /// Filters with `usize::MAX` occurrences are satisfied immediately; finite
  /// filters are satisfied once `matched >= self.occurrences`.
  pub(crate) fn is_satisfied(&self, matched: usize) -> bool {
    self.occurrences == usize::MAX || matched >= self.occurrences
  }

  /// Fails when `matched` differs from this filter's expected count.
  ///
  /// A count of `usize::MAX` stands for Pekko's `Int.MaxValue`, which
  /// leaves the number of matching events unasserted; any other count
  /// must equal `matched` exactly.
  pub(crate) fn assert_matched(&self, matched: usize) {
    if self.occurrences != usize::MAX {
      assert_eq!(
        matched, self.occurrences,
        "expected {} event(s) matching {self:?} but found {matched}",
        self.occurrences
      );
    }
  }
}

impl EventFilter {
  /// Returns whether `event` is the kind of event this filter expects,
  /// matching error causes against the built-in JVM/Pekko exception
  /// hierarchy.
  ///
  /// Mirrors `EventFilter.apply` with its `matches`. Delegates to
  /// [`apply_with_hierarchy`](Self::apply_with_hierarchy) using the
  /// static built-in [`CauseHierarchy`].
  pub fn apply(&self, event: &dyn LogEvent) -> bool {
    self.apply_with_hierarchy(event, CauseHierarchy::builtin())
  }

  /// Returns whether `event` is the kind of event this filter expects,
  /// matching error causes against `hierarchy`.
  ///
  /// Mirrors `EventFilter.apply` with `ErrorFilter.matches`
  /// (TestEventListener.scala:332-337). The level must agree. An error's cause
  /// satisfies the filter when the filter was made for the class of
  /// `Error.NoCause` (which matches any cause) or when `hierarchy` reports the
  /// event's cause as an instance of the filter's cause type. An error without a
  /// cause has `Error.NoCause`, a `NoStackTrace`. An error whose message and
  /// cause message are both `None` and whose cause is a `NoStackTrace` then
  /// matches whatever the source and text, as Pekko's does for a `null` message,
  /// a `null` cause message and an empty stack trace; a Rust cause carries no
  /// stack trace, so the port reads the empty stack trace from the cause's place
  /// under `NoStackTrace` in `hierarchy`, or from the event, which tells whether
  /// the cause is one. Otherwise a named source must equal the
  /// event's source whole, and the text is compared against the event's message
  /// and, for an error, also against its cause's message, each written as
  /// `"null"` when `None`.
  pub fn apply_with_hierarchy(&self, event: &dyn LogEvent, hierarchy: &CauseHierarchy) -> bool {
    let level_matches = event.level() == self.level;
    if !level_matches {
      return EventFilterDecision::matches_event(false, false, false, false, false);
    }
    let is_error_filter = self.level == LogLevel::Error;
    let cause_matches = if is_error_filter { self.error_cause_matches(event, hierarchy) } else { true };
    let fast_throw = if is_error_filter && cause_matches { Self::is_fast_throw(event, hierarchy) } else { false };
    if is_error_filter && (!cause_matches || fast_throw) {
      return EventFilterDecision::matches_event(level_matches, is_error_filter, cause_matches, fast_throw, false);
    }
    let source_matches = self.source.as_ref().is_none_or(|source| event.log_source() == source.as_str());
    let source_and_text_match = source_matches && self.matches_text(event);
    EventFilterDecision::matches_event(level_matches, is_error_filter, cause_matches, fast_throw, source_and_text_match)
  }

  fn error_cause_matches(&self, event: &dyn LogEvent, hierarchy: &CauseHierarchy) -> bool {
    let cause_name_matches = match &self.cause {
      | None => EventFilterDecision::cause_name_matches(false, false, false),
      | Some(FilterCause::NoCause) => EventFilterDecision::cause_name_matches(true, true, false),
      | Some(FilterCause::Named(name)) => {
        let is_instance = is_cause_instance(event, hierarchy, name);
        EventFilterDecision::cause_name_matches(true, false, is_instance)
      },
    };
    let cause_type_matches =
      self.cause_type.as_ref().is_none_or(|cause_type| event.cause_type_id() == Some(cause_type.id));
    cause_name_matches && cause_type_matches
  }

  fn is_fast_throw(event: &dyn LogEvent, hierarchy: &CauseHierarchy) -> bool {
    let message_missing = event.message().is_none();
    let cause_message_missing = event.cause_message().is_none();
    let is_no_stack_trace =
      message_missing && cause_message_missing && is_cause_instance(event, hierarchy, NO_STACK_TRACE);
    EventFilterDecision::is_fast_throw(message_missing, cause_message_missing, is_no_stack_trace)
  }

  fn matches_text(&self, event: &dyn LogEvent) -> bool {
    let is_error_filter = self.level == LogLevel::Error;
    let message_matches = self.text.matches(event.message());
    let cause_message_matches = !message_matches && is_error_filter && self.text.matches(event.cause_message());
    EventFilterDecision::text_matches(is_error_filter, message_matches, cause_message_matches)
  }
}

impl EventFilter {
  /// Returns this filter narrowed to the events whose message is exactly
  /// `message`.
  ///
  /// Mirrors `EventFilter.withMessage(message)`, which a test uses to mute only
  /// the expected failure. Pekko compares the message as a string, and so does
  /// the port, at every level. A filter that names only the beginning
  /// of a line uses [`start`](Self::start) instead, as the design of
  /// the FSM timing port records for its existing warning call sites.
  pub fn with_message(mut self, message: &str) -> Self {
    self.text = EventFilterText::Exact(message.to_string());
    self
  }

  /// Returns this filter narrowed to the events whose message starts with
  /// `prefix`.
  ///
  /// Mirrors the `start` argument of Pekko's event filters: the expected
  /// text of a log line is long, and the ported tests name its
  /// beginning, which carries the type, the parties, and the count.
  pub fn start(mut self, prefix: &str) -> Self {
    self.text = EventFilterText::Start(prefix.to_string());
    self
  }

  /// Returns this filter narrowed to the events whose source is
  /// `source`.
  ///
  /// Mirrors the `source` argument of Pekko's event filters, which
  /// `doMatch` compares with the event's source as a whole string.
  pub fn with_source(mut self, source: &str) -> Self {
    self.source = Some(source.to_string());
    self
  }

  /// Returns this filter narrowed to the events whose message contains a
  /// match of the regular expression `pattern`.
  ///
  /// Mirrors the `pattern` argument of Pekko's event filters, which
  /// builds a `Regex` and accepts a message when `findFirstIn` finds a
  /// match anywhere in it. For an error the cause's message is searched
  /// as well, as Pekko's `ErrorFilter` matches either.
  ///
  /// # Panics
  ///
  /// Panics when `pattern` is not a valid regular expression, as Pekko's
  /// `new Regex(pattern)` throws.
  pub fn pattern(mut self, pattern: &str) -> Self {
    let regex = Regex::new(pattern).unwrap_or_else(|error| panic!("invalid event filter pattern {pattern:?}: {error}"));
    self.text = EventFilterText::Pattern(regex);
    self
  }

  /// Returns this filter expecting `occurrences` matching events.
  ///
  /// Mirrors the `occurrences` argument of Pekko's event filters. The
  /// port's default is `usize::MAX`, which makes `intercept` check no
  /// count; passing a finite value here makes `intercept` require that
  /// exact number.
  pub fn with_occurrences(mut self, occurrences: usize) -> Self {
    self.occurrences = occurrences;
    self
  }
}

/// Returns the class of the cause of the error `event`, as `hierarchy` names
/// classes.
///
/// `Error.NoCause` is an object whose own class no filter by name can ask for,
/// so the class it extends stands for it (Logging.scala:869).
fn cause_class(event: &dyn LogEvent) -> &str {
  match event.logged_cause() {
    | LoggedCause::Absent | LoggedCause::NoCause => NO_STACK_TRACE,
    | LoggedCause::Real => event.cause_name().unwrap_or(THROWABLE),
  }
}

/// Returns whether the cause of `event` is an instance of `class`: by its place
/// in `hierarchy`, or because the event itself calls it a `NoStackTrace`, as it
/// does for the loggers.
fn is_cause_instance(event: &dyn LogEvent, hierarchy: &CauseHierarchy, class: &str) -> bool {
  hierarchy.is_instance(cause_class(event), class)
    || (event.cause_is_no_stack_trace() && hierarchy.is_instance(NO_STACK_TRACE, class))
}
