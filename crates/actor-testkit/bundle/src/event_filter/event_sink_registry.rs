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

//! The sink that a spec attaches to its system, and the filters a test arms.

#[cfg(test)]
#[path = "event_sink_registry_test.rs"]
mod tests;

use core::any::Any;
use std::fmt::{self, Write as _};
use std::io::{self, Write};
use std::string::String;
use std::string::ToString;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::vec::Vec;

use fraktor_actor_domain::event::EventFilterSource;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::logging::{Debug, Error, EventSink, Info, LogEvent, LogLevel, Warning};
use fraktor_actor_kernel::kernel::actor::test_support::DeadLetterKind;
use fraktor_actor_kernel::kernel::actor::{dead_letter::DeadLetter, UnhandledMessage};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_actor_kernel::kernel::message::Message;

use crate::event_filter::CauseHierarchy;
use crate::event_filter::EventFilter;

/// Stores armed filters and handles the test system's sink output.
///
/// Mirrors the part of `org.apache.pekko.testkit.TestEventListener` that mutes
/// the events an intercept registered: Pekko prepends each filter (`::=`) and
/// short-circuits on the first matching filter (`exists`), so the most
/// recently armed matching filter counts each event received by the listener.
/// A matching event sent to the sink is muted while the filter is armed.
///
/// It also raises the warning for each `DeadLetter` received by the spec's
/// listener (`TestEventListener.scala:570-580`). A standalone registry can
/// receive routed dead letters directly from the kernel.
///
/// A spec hands an `Arc` of this to its system; a test arms filters on it for
/// the duration of `intercept` or `filter_events` and reads the counts
/// afterwards.
#[derive(Clone)]
pub struct EventSinkRegistry {
  state: Arc<Mutex<RegistryState>>,
  spec_stream: Option<i64>,
}

/// Synchronised registry state holding armed filters, cause hierarchy, and id
/// allocation under a single lock to avoid lock-ordering hazards.
struct RegistryState {
  armed: Vec<ArmedFilter>,
  hierarchy: CauseHierarchy,
  next_id: usize,
}

/// One filter that an `intercept` armed, with the events it matched.
struct ArmedFilter {
  id: usize,
  filter: EventFilter,
  matched: usize,
  source: EventFilterSource,
}

impl EventSinkRegistry {
  /// Creates an empty registry preloaded with the built-in exception
  /// hierarchy.
  pub fn new() -> Self {
    Self {
      state: Arc::new(Mutex::new(RegistryState {
        armed: Vec::new(),
        hierarchy: CauseHierarchy::with_builtin(),
        next_id: 0,
      })),
      spec_stream: None,
    }
  }

  pub(crate) fn with_event_stream_subscription(system_uid: i64) -> Self {
    Self { spec_stream: Some(system_uid), ..Self::new() }
  }

  pub(super) fn receive_event(&self, system_uid: i64, message: &Message, local_dead_letters: &ActorRef) {
    let source = EventFilterSource::EventStream(system_uid);
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      self.receive_dead_letter(letter, local_dead_letters, system_uid);
      return;
    }
    if let Some(unhandled) = message.downcast_ref::<UnhandledMessage>() {
      let warning = unhandled_warning(unhandled);
      self.lock().filter(&warning, source);
      return;
    }
    let event: Option<&dyn LogEvent> = if let Some(event) = message.downcast_ref::<Error>() {
      Some(event)
    } else if let Some(event) = message.downcast_ref::<Warning>() {
      Some(event)
    } else if let Some(event) = message.downcast_ref::<Info>() {
      Some(event)
    } else {
      message.downcast_ref::<Debug>().map(|event| event as &dyn LogEvent)
    };
    if let Some(event) = event {
      self.lock().filter(event, source);
    }
  }

  fn receive_dead_letter(&self, letter: &DeadLetter, local_dead_letters: &ActorRef, system_uid: i64) {
    let Some(kind) = DeadLetterKind::classify(letter, local_dead_letters) else { return };
    let warning = self.unfiltered_dead_letter_warning(letter, kind, EventFilterSource::EventStream(system_uid));
    // A standalone system also sends routed dead letters to its sink, which
    // prints the unfiltered warning. The spec's subscription owns that output.
    if let Some(warning) =
      warning.filter(|_| EventFilterSource::owns_stream_dead_letter_output(self.spec_stream, system_uid))
    {
      Self::write_event(&warning);
    }
  }

  /// Declares that exception type `child` is a subtype of `parent` for cause
  /// matching on this registry.
  pub fn declare_cause_subclass(&self, child: impl Into<String>, parent: impl Into<String>) {
    self.lock().hierarchy.declare_subclass(child, parent);
  }

  /// Arms `filter` and returns its id.
  ///
  /// The id is drawn from a counter that only grows, so arming and
  /// disarming other filters never shifts the id of one that is still
  /// armed, as a position in the list would. The caller keeps the id,
  /// runs the test body, and reads the count with
  /// [`EventSinkRegistry::matched`].
  /// A spec's registry counts events received from its stream. A standalone
  /// registry's manual filters observe the sink.
  pub fn arm(&self, filter: EventFilter) -> usize {
    self.arm_from(filter, EventFilterSource::for_registry(self.spec_stream))
  }

  fn arm_from(&self, filter: EventFilter, source: EventFilterSource) -> usize {
    let mut state = self.lock();
    let id = state.next_id;
    state.next_id += 1;
    state.armed.push(ArmedFilter { id, filter, matched: 0, source });
    id
  }

  /// Removes the filter armed with `id`.
  pub fn disarm(&self, id: usize) {
    self.lock().armed.retain(|armed| armed.id != id);
  }

  /// Returns how many events the filter armed with `id` has matched.
  pub fn matched(&self, id: usize) -> usize {
    self.lock().armed.iter().find(|armed| armed.id == id).map_or(0, |armed| armed.matched)
  }

  pub(crate) fn with_filters<R>(&self, filters: &[EventFilter], system_uid: i64, body: impl FnOnce() -> R) -> R {
    self.with_armed_filters(filters, system_uid, |_| body())
  }

  pub(crate) fn with_armed_filters<R>(
    &self,
    filters: &[EventFilter],
    system_uid: i64,
    body: impl FnOnce(&[usize]) -> R,
  ) -> R {
    let source = EventFilterSource::EventStream(system_uid);
    let armed = ArmedFilters {
      registry: self,
      ids: filters.iter().map(|filter| self.arm_from(filter.clone(), source)).collect(),
    };
    // The value belongs to the registry until the call returns.
    let mut result = DropOneByOne(Some(body(&armed.ids)));
    for (filter, count) in filters.iter().zip(self.matched_all(&armed.ids)) {
      filter.assert_matched(count);
    }
    result.take().expect("nobody else takes the value")
  }

  pub(crate) fn all_satisfied(&self, filters: &[EventFilter], ids: &[usize]) -> bool {
    filters.iter().zip(self.matched_all(ids)).all(|(filter, count)| filter.is_satisfied(count))
  }

  /// Reads all counts under one lock so they come from the same point in time.
  fn matched_all(&self, ids: &[usize]) -> Vec<usize> {
    let state = self.lock();
    ids.iter().map(|id| state.armed.iter().find(|entry| entry.id == *id).map_or(0, |entry| entry.matched)).collect()
  }

  fn unfiltered_dead_letter_warning(
    &self,
    dead_letter: &DeadLetter,
    kind: DeadLetterKind,
    count_source: EventFilterSource,
  ) -> Option<Warning> {
    let source = dead_letter.recipient().path().to_string();
    let log_class = dead_letter.recipient_log_class();
    let text = dead_letter.message().display_text();
    let mut state = self.lock();
    if state.filter(&Warning::new(source.clone(), log_class, &text), count_source) {
      return None;
    }
    let prefix = match kind {
      | DeadLetterKind::SystemMessage => String::from("received dead system message"),
      | DeadLetterKind::WithoutSender => String::from("received dead letter"),
      | DeadLetterKind::WithSender => format!("received dead letter from {}", dead_letter.sender()),
    };
    let warning = Warning::new(source, log_class, &format!("{prefix}: {text}"));
    (!state.filter(&warning, count_source)).then_some(warning)
  }

  fn write_event(event: &dyn LogEvent) {
    let mut text = String::new();
    if Self::format_event(event, &mut text).is_ok() {
      writeln!(io::stdout().lock(), "{text}").unwrap_or(());
    }
  }

  fn format_event(event: &dyn LogEvent, text: &mut String) -> fmt::Result {
    let severity = event.level();
    write!(text, "[{}] ", Self::level_name(severity))?;
    if let Some(marker) = event.marker_name() {
      write!(text, "[{marker}] ")?;
    }
    write!(text, "[{}]", event.log_source())?;
    Self::format_mdc(event, text)?;
    // StdOutLogger formats the message with `%s`, which writes `null` for a
    // missing one (Logging.scala:1020-1095).
    write!(text, " {}", event.message().unwrap_or("null"))?;
    Self::format_cause(severity, event, text)
  }

  fn level_name(level: LogLevel) -> &'static str {
    match level {
      | LogLevel::Error => "ERROR",
      | LogLevel::Warning => "WARN",
      | LogLevel::Info => "INFO",
      | LogLevel::Debug => "DEBUG",
      | LogLevel::Off => "OFF",
    }
  }

  fn format_mdc(event: &dyn LogEvent, text: &mut String) -> fmt::Result {
    for (key, value) in event.mdc() {
      let rendered = format!("{value:?}");
      // Strings use their text. Opaque values keep their type name.
      let unquoted = if rendered.starts_with('"') {
        value.downcast_ref::<String>().map(String::as_str).or_else(|| value.downcast_ref::<&str>().copied())
      } else {
        None
      };
      write!(text, "[{key}:{}]", unquoted.unwrap_or(&rendered))?;
    }
    Ok(())
  }

  /// Writes the cause of an error, which `StdOutLogger` leaves out when it is
  /// `Error.NoCause` (Logging.scala:1033-1041, 1165-1166).
  fn format_cause(severity: LogLevel, event: &dyn LogEvent, text: &mut String) -> fmt::Result {
    if severity != LogLevel::Error {
      return Ok(());
    }
    let Some(cause) = event.cause_name().filter(|_| event.has_throwable()) else {
      return Ok(());
    };
    match event.cause_message() {
      | Some(message) => write!(text, "\n{cause}: {message}"),
      | None => write!(text, "\n{cause}"),
    }
  }

  fn lock(&self) -> MutexGuard<'_, RegistryState> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }
}

impl RegistryState {
  /// Finds the newest matching filter. Only its configured source counts
  /// the event. The sink also checks stream filters to decide whether to print.
  ///
  /// Mirrors `TestEventListener.filter`, which asks the filters in the
  /// order `addFilter` prepended them and stops at the first match.
  fn filter(&mut self, event: &dyn LogEvent, source: EventFilterSource) -> bool {
    let RegistryState { armed, hierarchy, .. } = self;
    let entry = armed
      .iter_mut()
      .rev()
      .find(|entry| source.accepts_filter(entry.source) && entry.filter.apply_with_hierarchy(event, hierarchy));
    let Some(entry) = entry else { return false };
    if source.counts_for(entry.source) {
      entry.matched += 1;
    }
    true
  }
}

/// Builds the warning the test listener raises for an unhandled message
/// (TestEventListener.scala:582-584), with the system's warning text.
fn unhandled_warning(unhandled: &UnhandledMessage) -> Warning {
  let message = unhandled.message();
  let text = if let Some(text) = message.downcast_ref::<&str>() {
    (*text).to_string()
  } else if let Some(text) = message.downcast_ref::<String>() {
    text.clone()
  } else {
    format!("{message:?}")
  };
  let warning = format!("unhandled message from {}: {text}", unhandled.sender());
  Warning::new(unhandled.recipient().path().to_string(), 0, &warning)
}

impl EventSink for EventSinkRegistry {
  fn handles_routed_dead_letters(&self) -> bool {
    EventFilterSource::handles_routed_dead_letters(self.spec_stream)
  }

  fn publish(&self, event: &dyn LogEvent) {
    let matched = self.lock().filter(event, EventFilterSource::Sink);
    if !matched {
      Self::write_event(event);
    }
  }

  /// Raises the warning Pekko's `TestEventListener` raises for a dead
  /// letter, and counts it against the armed filters.
  ///
  /// As the original does, the registry first offers a warning whose text
  /// is the message itself; only when no filter matches it does it offer
  /// the warning that names the dead letter by its `kind`, which the
  /// kernel has classified: `received dead system message: <msg>` for a
  /// system message, `received dead letter: <msg>` when the sender is a
  /// dead letters handle of this system, and `received dead letter from <sender>: <msg>`
  /// otherwise. `<msg>` is the message's
  /// [`display_text`](fraktor_actor_kernel::kernel::message::Message::display_text),
  /// the port's `toString`, so a string is written without quotes. The
  /// registry prints the second warning when no filter matches it.
  fn publish_dead_letter(&self, dead_letter: &DeadLetter, kind: DeadLetterKind) {
    if let Some(warning) = self.unfiltered_dead_letter_warning(dead_letter, kind, EventFilterSource::Sink) {
      Self::write_event(&warning);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

impl Default for EventSinkRegistry {
  fn default() -> Self {
    Self::new()
  }
}

struct ArmedFilters<'a> {
  registry: &'a EventSinkRegistry,
  ids: Vec<usize>,
}

impl Drop for ArmedFilters<'_> {
  fn drop(&mut self) {
    for id in &self.ids {
      self.registry.disarm(*id);
    }
  }
}
