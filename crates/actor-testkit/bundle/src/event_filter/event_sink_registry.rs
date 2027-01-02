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
use std::cell::RefCell;
use std::io::{self, Write};
use std::string::String;
use std::string::ToString;
use std::sync::Arc;
use std::sync::Condvar;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::thread::{self, ThreadId};
use std::time::Duration;
use std::vec::Vec;

use fraktor_actor_domain::event::EventFilterSource;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::logging::{
  downcast_log_event, std_out::StdOutLogger, EventSink, LogEvent, Warning,
};
use fraktor_actor_kernel::kernel::actor::test_support::DeadLetterKind;
use fraktor_actor_kernel::kernel::actor::{dead_letter::DeadLetter, Dropped, UnhandledMessage};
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
/// listener (`TestEventListener.scala:570-580`), and for each `Dropped`
/// (`TestEventListener.scala:585-588`). A standalone registry can
/// receive routed dead letters directly from the kernel.
///
/// Pekko's listener is an actor, so no event keeps a reader of the filters
/// waiting. The registry asks an event, and converts the names of a cause,
/// without its lock: both run code of the test, which may take a lock that a
/// reader of the registry holds (#4224).
///
/// A spec hands an `Arc` of this to its system; a test arms filters on it for
/// the duration of `intercept` or `filter_events` and reads the counts
/// afterwards.
#[derive(Clone)]
pub struct EventSinkRegistry {
  state: Arc<Mutex<RegistryState>>,
  offer_ended: Arc<Condvar>,
  spec_stream: Option<i64>,
}

/// Synchronised registry state holding armed filters, cause hierarchy, and id
/// allocation under a single lock to avoid lock-ordering hazards. No code of a
/// test runs while the lock is held.
struct RegistryState {
  armed: Vec<ArmedFilter>,
  hierarchy: Arc<CauseHierarchy>,
  next_id: usize,
  offers: Vec<Offer>,
  next_offer: usize,
}

/// One event that a thread offers to filters at the moment.
struct Offer {
  id: usize,
  thread: ThreadId,
}

/// One filter that an `intercept` armed, with the events it matched.
struct ArmedFilter {
  id: usize,
  filter: Arc<EventFilter>,
  matched: usize,
  source: EventFilterSource,
}

/// The filters that were armed for the events of one source, in the order in
/// which they were armed, and the hierarchy of that moment. The registry lists
/// the offer until this is dropped, also when the event panics.
struct Candidates<'a> {
  registry: &'a EventSinkRegistry,
  offer: usize,
  filters: Vec<Candidate>,
  hierarchy: Arc<CauseHierarchy>,
}

/// One filter that may take an event, and whether it counts the event.
struct Candidate {
  id: usize,
  filter: Arc<EventFilter>,
  counts: bool,
}

impl EventSinkRegistry {
  /// Creates an empty registry preloaded with the built-in exception
  /// hierarchy.
  pub fn new() -> Self {
    Self {
      state: Arc::new(Mutex::new(RegistryState {
        armed: Vec::new(),
        hierarchy: Arc::new(CauseHierarchy::with_builtin()),
        next_id: 0,
        offers: Vec::new(),
        next_offer: 0,
      })),
      offer_ended: Arc::new(Condvar::new()),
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
      self.filter(&warning, source);
      return;
    }
    if let Some(dropped) = message.downcast_ref::<Dropped>() {
      let warning = dropped_warning(dropped);
      if !self.filter(&warning, source) {
        self.write_stream_warning(&warning, system_uid);
      }
      return;
    }
    if let Some(event) = downcast_log_event(message) {
      self.filter(event, source);
    }
  }

  fn receive_dead_letter(&self, letter: &DeadLetter, local_dead_letters: &ActorRef, system_uid: i64) {
    let Some(kind) = DeadLetterKind::classify(letter, local_dead_letters) else { return };
    let warning = self.unfiltered_dead_letter_warning(letter, kind, EventFilterSource::EventStream(system_uid));
    if let Some(warning) = warning {
      self.write_stream_warning(&warning, system_uid);
    }
  }

  /// Prints a warning that no filter takes. A standalone system also sends
  /// routed dead letters to its sink, which prints the unfiltered warning. The
  /// spec's subscription owns the output for its stream.
  fn write_stream_warning(&self, warning: &Warning, system_uid: i64) {
    if EventFilterSource::owns_stream_dead_letter_output(self.spec_stream, system_uid) {
      Self::write_event(warning);
    }
  }

  /// Declares that exception type `child` is a subtype of `parent` for cause
  /// matching on this registry.
  pub fn declare_cause_subclass(&self, child: impl Into<String>, parent: impl Into<String>) {
    let (child, parent) = CauseHierarchy::names(child, parent);
    Arc::make_mut(&mut self.lock().hierarchy).declare_subclass(child, parent);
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
    let filter = Arc::new(filter);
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
  ///
  /// An event that another thread still offers is not counted yet. This never
  /// waits for it, since that event may wait for the caller.
  pub fn matched(&self, id: usize) -> usize {
    self.lock().armed.iter().find(|armed| armed.id == id).map_or(0, |armed| armed.matched)
  }

  pub(crate) fn with_filters<R>(
    &self,
    filters: &[EventFilter],
    system_uid: i64,
    leeway: Duration,
    body: impl FnOnce() -> R,
  ) -> R {
    self.with_armed_filters(filters, system_uid, leeway, |_| body())
  }

  /// Runs `body` with `filters` armed and asserts their counts.
  ///
  /// An event that another thread began to offer before the end of `body`
  /// still counts when its offer ends within `leeway`, as Pekko gives its
  /// filters the leeway before it removes them (TestEventListener.scala:107-138).
  pub(crate) fn with_armed_filters<R>(
    &self,
    filters: &[EventFilter],
    system_uid: i64,
    leeway: Duration,
    body: impl FnOnce(&[usize]) -> R,
  ) -> R {
    let source = EventFilterSource::EventStream(system_uid);
    let armed = ArmedFilters {
      registry: self,
      ids: filters.iter().map(|filter| self.arm_from(filter.clone(), source)).collect(),
    };
    // The value belongs to the registry until the call returns.
    let mut result = DropOneByOne(Some(body(&armed.ids)));
    self.await_offers(leeway);
    for (filter, count) in filters.iter().zip(self.matched_all(&armed.ids)) {
      filter.assert_matched(count);
    }
    result.take().expect("nobody else takes the value")
  }

  pub(crate) fn all_satisfied(&self, filters: &[EventFilter], ids: &[usize]) -> bool {
    filters.iter().zip(self.matched_all(ids)).all(|(filter, count)| filter.is_satisfied(count))
  }

  /// Waits at most `leeway` for the offers that other threads have begun.
  ///
  /// An offer of this thread cannot end before the call returns, and one of
  /// another thread may wait for a lock that the caller holds.
  fn await_offers(&self, leeway: Duration) {
    let (state, current) = (self.lock(), thread::current().id());
    let others = state.offers.iter().filter(|offer| offer.thread != current);
    let begun: Vec<usize> = others.map(|offer| offer.id).collect();
    let pending = |state: &mut RegistryState| state.offers.iter().any(|offer| begun.contains(&offer.id));
    let waited = self.offer_ended.wait_timeout_while(state, leeway, pending);
    drop(waited.unwrap_or_else(|poisoned| poisoned.into_inner()));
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
    let candidates = self.candidates(count_source);
    if self.offer(&candidates, &Warning::new(source.clone(), log_class, &text)) {
      return None;
    }
    let prefix = match kind {
      | DeadLetterKind::SystemMessage => String::from("received dead system message"),
      | DeadLetterKind::WithoutSender => String::from("received dead letter"),
      | DeadLetterKind::WithSender => format!("received dead letter from {}", dead_letter.sender()),
    };
    let warning = Warning::new(source, log_class, &format!("{prefix}: {text}"));
    (!self.offer(&candidates, &warning)).then_some(warning)
  }

  fn write_event(event: &dyn LogEvent) {
    let text = Self::text_of(event);
    // A process whose standard output is closed loses the text.
    io::stdout().lock().write_all(text.as_bytes()).unwrap_or(());
  }

  /// Returns what `TestEventListener` prints for `event`.
  ///
  /// `TestEventListener` extends `DefaultLogger` and calls the `print` of its
  /// `StdOutLogger` (TestEventListener.scala:557,569), so the kernel's
  /// [`StdOutLogger`] formats the event, its cause included.
  fn text_of(event: &dyn LogEvent) -> String {
    let printed = PrintedLines::default();
    printed.print(event);
    printed.0.into_inner()
  }

  /// Finds the newest matching filter. Only its configured source counts
  /// the event. The sink also checks stream filters to decide whether to print.
  fn filter(&self, event: &dyn LogEvent, source: EventFilterSource) -> bool {
    self.offer(&self.candidates(source), event)
  }

  /// Takes the filters for the events of `source` out of the lock, and lists
  /// the offer that begins.
  fn candidates(&self, source: EventFilterSource) -> Candidates<'_> {
    let mut state = self.lock();
    let offer = state.next_offer;
    state.next_offer += 1;
    state.offers.push(Offer { id: offer, thread: thread::current().id() });
    let armed = state.armed.iter().filter(|entry| source.accepts_filter(entry.source));
    let filters = armed.map(|entry| Candidate {
      id: entry.id,
      filter: Arc::clone(&entry.filter),
      counts: source.counts_for(entry.source),
    });
    Candidates { registry: self, offer, filters: filters.collect(), hierarchy: Arc::clone(&state.hierarchy) }
  }

  /// Offers `event` to `candidates` without the lock, and counts the match.
  ///
  /// Mirrors `TestEventListener.filter`, which asks the filters in the
  /// order `addFilter` prepended them and stops at the first match.
  fn offer(&self, candidates: &Candidates<'_>, event: &dyn LogEvent) -> bool {
    let Candidates { filters, hierarchy, .. } = candidates;
    let Some(found) = filters.iter().rev().find(|entry| entry.filter.apply_with_hierarchy(event, hierarchy)) else {
      return false;
    };
    if found.counts {
      self.count(found.id);
    }
    true
  }

  /// Counts a match of the filter armed with `id`, unless it is disarmed by now.
  fn count(&self, id: usize) {
    if let Some(entry) = self.lock().armed.iter_mut().find(|entry| entry.id == id) {
      entry.matched += 1;
    }
  }

  fn lock(&self) -> MutexGuard<'_, RegistryState> {
    self.state.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
  }
}

/// Collects the lines that `StdOutLogger` prints for one event, each with its
/// line break, so that the registry writes them at once.
#[derive(Default)]
struct PrintedLines(RefCell<String>);

impl StdOutLogger for PrintedLines {
  fn println(&self, line: &str) {
    let mut text = self.0.borrow_mut();
    text.push_str(line);
    text.push('\n');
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

/// Builds the warning the test listener raises for a dropped message
/// (TestEventListener.scala:585-587). A missing sender reads `null`.
fn dropped_warning(dropped: &Dropped) -> Warning {
  let recipient = dropped.recipient();
  let sender = dropped.sender().map_or_else(|| String::from("null"), ToString::to_string);
  let warning = format!("dropped message from {sender}. {}: {}", dropped.reason(), dropped.message().display_text());
  // The kernel tells the log class of a recipient only for a dead letter.
  let log_class = DeadLetter::new((), recipient.clone(), recipient.clone()).recipient_log_class();
  Warning::new(recipient.path().to_string(), log_class, &warning)
}

impl EventSink for EventSinkRegistry {
  fn handles_routed_dead_letters(&self) -> bool {
    EventFilterSource::handles_routed_dead_letters(self.spec_stream)
  }

  fn publish(&self, event: &dyn LogEvent) {
    let matched = self.filter(event, EventFilterSource::Sink);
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

impl Drop for Candidates<'_> {
  fn drop(&mut self) {
    self.registry.lock().offers.retain(|offer| offer.id != self.offer);
    self.registry.offer_ended.notify_all();
  }
}
