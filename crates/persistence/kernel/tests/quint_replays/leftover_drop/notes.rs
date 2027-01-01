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

//! What the drops, the hooks and the watchers have told about values whose `Drop` panics.

use std::{
  any::Any,
  collections::{BTreeMap, BTreeSet},
  sync::{Arc, Mutex},
  thread,
};

use fraktor_actor_kernel::kernel::{
  actor::logging::{EventSink, LogEvent, LogLevel},
  message::Message,
};

use super::place::Place;

/// The end of every panic of this module.
const EXPECTED: &str = "panics (expected)";

/// What the drop of a value does while another panic unwinds.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum Meeting {
  /// It panics, which ends the process.
  Aborts,
  /// It only counts, so that a replay can tell.
  Counted,
}

#[derive(Default)]
struct Journal {
  /// Whether the drop of a value panics.
  is_armed: bool,
  counts_meetings: bool,
  /// How many panics would have ended the process.
  met: usize,
  dropped: BTreeMap<Place, usize>,
  errors: usize,
  recoveries: usize,
  failure_hooks: usize,
  post_stops: usize,
  wants_late_messages: bool,
  handled: usize,
  parent_told: usize,
  watcher_told: usize,
  served: BTreeSet<Place>,
  pongs: usize,
}

#[derive(Clone)]
pub(super) struct Notes(Arc<Mutex<Journal>>);

impl Notes {
  pub(super) fn new(meeting: Meeting) -> Self {
    Self(Arc::new(Mutex::new(Journal { counts_meetings: meeting == Meeting::Counted, ..Journal::default() })))
  }

  pub(super) fn met(&self) -> usize {
    self.with(|journal| journal.met)
  }

  fn with<R>(&self, body: impl FnOnce(&mut Journal) -> R) -> R {
    body(&mut self.0.lock().expect("no panic holds the journal"))
  }

  pub(super) fn arm(&self, is_armed: bool) {
    self.with(|journal| journal.is_armed = is_armed);
  }

  pub(super) fn value(&self, place: Place) -> Held {
    Held { place, notes: self.clone() }
  }

  pub(super) fn dropped(&self, place: Place) -> usize {
    self.with(|journal| journal.dropped.get(&place).copied().unwrap_or(0))
  }

  /// How many `Error`s tell of the drop of a value.
  pub(super) fn errors(&self) -> usize {
    self.with(|journal| journal.errors)
  }

  pub(super) fn recovered(&self) {
    self.with(|journal| journal.recoveries += 1);
  }

  /// How many incarnations of the persistent actor have recovered.
  pub(super) fn recoveries(&self) -> usize {
    self.with(|journal| journal.recoveries)
  }

  pub(super) fn failure_hook_ran(&self) {
    self.with(|journal| journal.failure_hooks += 1);
  }

  pub(super) fn failure_hooks(&self) -> usize {
    self.with(|journal| journal.failure_hooks)
  }

  pub(super) fn post_stop_ran(&self) {
    self.with(|journal| journal.post_stops += 1);
  }

  /// How often the last hook of the persistent actor has run, on a restart too.
  pub(super) fn post_stops(&self) -> usize {
    self.with(|journal| journal.post_stops)
  }

  pub(super) fn want_late_messages(&self) {
    self.with(|journal| journal.wants_late_messages = true);
  }

  pub(super) fn wants_late_messages(&self) -> bool {
    self.with(|journal| journal.wants_late_messages)
  }

  pub(super) fn has_handled(&self) {
    self.with(|journal| journal.handled += 1);
  }

  /// How many events have reached a handler of the persistent actor that the test ends.
  pub(super) fn handled(&self) -> usize {
    self.with(|journal| journal.handled)
  }

  pub(super) fn tell_parent(&self) {
    self.with(|journal| journal.parent_told += 1);
  }

  pub(super) fn parent_told(&self) -> usize {
    self.with(|journal| journal.parent_told)
  }

  pub(super) fn tell_watcher(&self) {
    self.with(|journal| journal.watcher_told += 1);
  }

  pub(super) fn watcher_told(&self) -> usize {
    self.with(|journal| journal.watcher_told)
  }

  pub(super) fn serve(&self, place: Place) {
    self.with(|journal| journal.served.insert(place));
  }

  /// The places whose journal has answered since their values went, and the calls that have answered.
  pub(super) fn served(&self) -> BTreeSet<Place> {
    self.with(|journal| journal.served.clone())
  }

  pub(super) fn pong(&self) {
    self.with(|journal| journal.pongs += 1);
  }

  pub(super) fn pongs(&self) -> usize {
    self.with(|journal| journal.pongs)
  }
}

impl EventSink for Notes {
  fn publish(&self, event: &dyn LogEvent) {
    if event.level() == LogLevel::Error && event.message().is_some_and(|text| text.contains(EXPECTED)) {
      self.with(|journal| journal.errors += 1);
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// A value of the user. Its drop panics while the notes are armed, whoever drops it.
pub(super) struct Held {
  place: Place,
  notes: Notes,
}

impl Held {
  pub(super) const fn place(&self) -> Place {
    self.place
  }

  /// The value as an event or a command.
  pub(super) fn into_message(self) -> Message {
    Message::new(self)
  }
}

/// The actor kernel makes dead letters of the commands of an actor that ends. The first panic ends that loop, and
/// the kernel then drops each command behind it in a catcher of its own. Such a second panic aborts nothing.
impl Drop for Held {
  fn drop(&mut self) {
    let panics = self.notes.with(|journal| {
      *journal.dropped.entry(self.place).or_default() += 1;
      let meets = journal.is_armed && journal.counts_meetings && self.place != Place::Commands && thread::panicking();
      journal.met += usize::from(meets);
      journal.is_armed && !meets
    });
    assert!(!panics, "the drop of a value of {:?} {EXPECTED}", self.place);
  }
}
