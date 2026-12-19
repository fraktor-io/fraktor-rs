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

//! The predicate that a test uses to mute an expected log event.

//! The predicate that decides whether a log event is expected.

mod cause_hierarchy;
mod event_filter_listener;
mod event_sink_registry;

pub use cause_hierarchy::CauseHierarchy;
pub(crate) use event_filter_listener::{install_listener, EventFilterListenerScope};
pub use event_sink_registry::EventSinkRegistry;

use std::{slice, sync::Arc};

use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;

#[cfg(test)]
#[path = "event_filter_test.rs"]
mod tests;

use core::any::{type_name, Any, TypeId};
use core::fmt;
use std::string::String;
use std::string::ToString;

use fraktor_actor_kernel::kernel::actor::logging::{Error, LogEvent, LogLevel};
use regex_lite::Regex;

/// The cause class whose instances Pekko throws without a stack trace.
///
/// Mirrors `scala.util.control.NoStackTrace`, which `Error.NoCause` extends
/// (Logging.scala:869).
const NO_STACK_TRACE: &str = "NoStackTrace";

/// How a filter's text narrows the events it matches.
///
/// Mirrors the one text a Pekko `EventFilter` carries: a `message` is
/// compared whole, a `start` as a prefix, and a `pattern` is a regular
/// expression searched for anywhere in the message.
#[derive(Clone, Debug)]
enum EventFilterText {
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

/// The concrete type of the cause value an error filter expects, with its
/// name for the filter's `Debug` output.
#[derive(Clone, Copy)]
struct CauseType {
  id: TypeId,
  name: &'static str,
}

impl fmt::Debug for CauseType {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(self.name)
  }
}

/// Decides whether a log event is one that a test expects.
///
/// Mirrors `org.apache.pekko.testkit.EventFilter`. Pekko builds a filter from
/// the kind of the event, an optional source, an optional text, and the
/// number of occurrences the test expects, and its `intercept` mutes the
/// matching events while the test body runs. The port keeps those parts:
/// the level, for an error the cause (by its name, or by the concrete
/// type of its value), the source compared whole, one
/// text restriction, and the expected count, which defaults to
/// `usize::MAX` and so is not checked; [`with_occurrences`](Self::with_occurrences)
/// narrows it to an exact count.
#[derive(Clone, Debug)]
pub struct EventFilter {
  level: LogLevel,
  cause_name: Option<String>,
  cause_type: Option<CauseType>,
  source: Option<String>,
  text: EventFilterText,
  occurrences: usize,
}

impl EventFilter {
  /// Creates the filter for error events, whatever cause they carry.
  ///
  /// Mirrors `EventFilter.error()`, which builds an `ErrorFilter` for
  /// `Logging.Error.NoCause`'s class.
  pub fn error() -> Self {
    Self {
      level: LogLevel::Error,
      cause_name: Some(Error::NO_CAUSE_NAME.to_string()),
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
      cause_name: None,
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
      cause_name: None,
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
      cause_name: None,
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
  /// type. The port takes the name that the cause reports.
  pub fn typed(cause_name: &str) -> Self {
    Self {
      level: LogLevel::Error,
      cause_name: Some(cause_name.to_string()),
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
      cause_name: None,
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
  /// (TestEventListener.scala:332-337). The level must agree. An error's
  /// cause satisfies the filter when the filter names `Error.NoCause`
  /// (which matches any cause) or when `hierarchy` reports the event's
  /// cause (treating `None` as `Error.NoCause`) as an instance of the
  /// filter's cause type. An error whose message and cause message are both
  /// `None` and whose cause is a `NoStackTrace` then matches whatever the
  /// source and text, as Pekko's does for a `null` message, a `null` cause
  /// message and an empty stack trace; a Rust cause carries no stack trace,
  /// so the port reads the empty stack trace from the cause's place under
  /// `NoStackTrace` in `hierarchy`. Otherwise a named source must equal the
  /// event's source whole, and the text is compared against the event's
  /// message and, for an error, also against its cause's message, each
  /// written as `"null"` when `None`.
  pub fn apply_with_hierarchy(&self, event: &dyn LogEvent, hierarchy: &CauseHierarchy) -> bool {
    if event.level() != self.level {
      return false;
    }
    if self.level == LogLevel::Error {
      if !self.error_cause_matches(event, hierarchy) {
        return false;
      }
      if Self::is_fast_throw(event, hierarchy) {
        return true;
      }
    }
    if self.source.as_ref().is_some_and(|source| event.log_source() != source.as_str()) {
      return false;
    }
    self.matches_text(event)
  }

  fn error_cause_matches(&self, event: &dyn LogEvent, hierarchy: &CauseHierarchy) -> bool {
    let actual = event.cause_name().unwrap_or(Error::NO_CAUSE_NAME);
    let cause_name_matches = self.cause_name.as_ref().is_none_or(|cause_name| {
      cause_name == Error::NO_CAUSE_NAME || hierarchy.is_instance(actual, cause_name.as_str())
    });
    let cause_type_matches =
      self.cause_type.as_ref().is_none_or(|cause_type| event.cause_type_id() == Some(cause_type.id));
    cause_name_matches && cause_type_matches
  }

  fn is_fast_throw(event: &dyn LogEvent, hierarchy: &CauseHierarchy) -> bool {
    let actual = event.cause_name().unwrap_or(Error::NO_CAUSE_NAME);
    event.message().is_none() && event.cause_message().is_none() && hierarchy.is_instance(actual, NO_STACK_TRACE)
  }

  fn matches_text(&self, event: &dyn LogEvent) -> bool {
    self.text.matches(event.message()) || (self.level == LogLevel::Error && self.text.matches(event.cause_message()))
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
impl EventFilter {
  /// Runs `body` while muting the events this filter matches, and
  /// leaves the number of matched events unasserted.
  ///
  /// Mirrors `EventFilter.intercept` called for its side of muting
  /// alone: the port cannot keep `intercept`'s own name for a second
  /// meaning, so it carries the `any` suffix of `expectMsgType`'s
  /// sibling `expectMsgAnyOf`. The matched events are discarded, as
  /// `intercept` discards them after counting.
  ///
  /// # Panics
  ///
  /// Panics when the system has no event sink.
  pub fn intercept_any<R>(&self, system: &mut ActorSystem, body: impl FnOnce() -> R) -> R {
    self.clone().with_occurrences(usize::MAX).intercept(system, body)
  }

  /// Runs `body` while muting the events this filter matches, then checks
  /// the number the listener received from the event stream.
  ///
  /// Mirrors `EventFilter.intercept`, which installs the filter on the event
  /// stream, runs the body, and fails when the number of matching events differs
  /// from the expected count. The expected count is the filter's
  /// `occurrences`, which defaults to `usize::MAX` and so checks no count;
  /// [`with_occurrences`](Self::with_occurrences) narrows it to an exact
  /// number. The port ensures the system's listener is subscribed, arms its
  /// registry, drives the system to idle, checks the count, and disarms the
  /// filter.
  ///
  /// # Panics
  ///
  /// Panics when the system has no event sink, or when the number of matching
  /// events after the body differs from a finite filter's occurrences.
  pub fn intercept<R>(&self, system: &mut ActorSystem, body: impl FnOnce() -> R) -> R {
    let registry = registry_of(system).expect("the actor system has no event sink to intercept");
    let _listener = EventFilterListenerScope::enter(system, &registry);
    registry.with_filters(slice::from_ref(self), system.uid(), || {
      let outcome = body();
      system.run_until_idle();
      outcome
    })
  }
}

/// Returns the registry the system publishes to, if any.
fn registry_of(system: &ActorSystem) -> Option<Arc<EventSinkRegistry>> {
  let sink = system.event_sink()?;
  sink.into_any().downcast::<EventSinkRegistry>().ok()
}
