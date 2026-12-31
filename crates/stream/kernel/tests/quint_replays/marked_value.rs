// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! User values that write down their release.

use std::{
  cmp,
  collections::BTreeSet,
  error::Error,
  fmt, mem,
  sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
  },
  thread,
};

use fraktor_stream_kernel::kernel::{dsl::Flow, traversal::NotUsed};
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(tag = "tag")]
pub(crate) enum Value {
  First,
  Second,
  Third,
}

pub(crate) const VALUES: [Value; 3] = [Value::First, Value::Second, Value::Third];

/// What happens while an owner lets go of its values.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Event {
  /// The destructor of the value has run, and has panicked or not. `met`: another panic was unwinding.
  Released { value: Value, panicked: bool, met: bool },
  /// The last signal of the owner has arrived.
  Signalled,
}

/// The events in the order in which they happened. The destructors and the receivers of the signal write them down.
#[derive(Clone, Debug, Default)]
pub(crate) struct Journal(Arc<Mutex<Vec<Event>>>);

impl Journal {
  fn write(&self, event: Event) {
    self.0.lock().expect("journal").push(event);
  }

  pub(crate) fn signalled(&self) {
    self.write(Event::Signalled);
  }

  pub(crate) fn events(&self) -> Vec<Event> {
    self.0.lock().expect("journal").clone()
  }
}

/// What a brittle value does while another panic unwinds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Meeting {
  /// Panics as well, which ends the process.
  Aborts,
  /// Is only counted, for a test that goes on.
  Counted,
}

struct Mark {
  value: Value,
  brittle: bool,
  meeting: Meeting,
  journal: Journal,
}

/// An element of the user. A clone takes the mark with it, so that one handle at a time has it.
#[derive(Default)]
pub(crate) struct Marked(Mutex<Option<Mark>>);

impl Marked {
  /// The three values, of which those in `brittle` panic when they go.
  pub(crate) fn three(brittle: &BTreeSet<Value>, meeting: Meeting, journal: &Journal) -> [Self; 3] {
    VALUES.map(|value| {
      let mark = Mark { value, brittle: brittle.contains(&value), meeting, journal: journal.clone() };
      Self(Mutex::new(Some(mark)))
    })
  }
}

impl Clone for Marked {
  fn clone(&self) -> Self {
    Self(Mutex::new(self.0.lock().expect("a mark").take()))
  }
}

impl Drop for Marked {
  fn drop(&mut self) {
    let Some(mark) = self.0.get_mut().expect("a mark").take() else {
      return;
    };
    let met = mark.brittle && thread::panicking();
    mark.journal.write(Event::Released { value: mark.value, panicked: mark.brittle, met });
    assert!(!mark.brittle || (met && mark.meeting == Meeting::Counted), "the destructor of {:?}", mark.value);
  }
}

/// A failure of the user that holds a value.
pub(crate) struct MarkedFailure {
  _value: Marked,
}

impl fmt::Debug for MarkedFailure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("MarkedFailure")
  }
}

impl fmt::Display for MarkedFailure {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str("a marked failure")
  }
}

impl Error for MarkedFailure {}

/// A key of `groupBy`. One of its clones takes the mark, so that one place of the stage has it.
pub(crate) struct Key {
  id: u32,
  /// How many clones there are, and which of them, from 0, takes the mark.
  clones: Arc<AtomicUsize>,
  marked: usize,
  waiting: Arc<Mutex<Option<Marked>>>,
  _mark: Option<Marked>,
}

impl Clone for Key {
  fn clone(&self) -> Self {
    let marked = self.clones.fetch_add(1, Ordering::SeqCst) == self.marked;
    Self {
      id: self.id,
      clones: self.clones.clone(),
      marked: self.marked,
      waiting: self.waiting.clone(),
      _mark: marked.then(|| self.waiting.lock().expect("a mark").take()).flatten(),
    }
  }
}

impl PartialEq for Key {
  fn eq(&self, other: &Self) -> bool {
    self.id == other.id
  }
}

impl Eq for Key {}

impl PartialOrd for Key {
  fn partial_cmp(&self, other: &Self) -> Option<cmp::Ordering> {
    Some(self.cmp(other))
  }
}

impl Ord for Key {
  fn cmp(&self, other: &Self) -> cmp::Ordering {
    self.id.cmp(&other.id)
  }
}

/// The values that wait for their numbers 0 to 2. Any other number stands for an element without a mark.
#[derive(Clone)]
pub(crate) struct Seats(Arc<Mutex<[Marked; 3]>>);

impl Seats {
  pub(crate) fn new(values: [Marked; 3]) -> Self {
    Self(Arc::new(Mutex::new(values)))
  }

  /// Seats without a value.
  pub(crate) fn none() -> Self {
    Self::new([Marked::default(), Marked::default(), Marked::default()])
  }

  pub(crate) fn take(&self, number: u32) -> Marked {
    let mut seats = self.0.lock().expect("seats");
    seats.get_mut(number as usize).map(mem::take).unwrap_or_default()
  }

  pub(crate) fn failure(&self, number: u32) -> MarkedFailure {
    MarkedFailure { _value: self.take(number) }
  }

  /// The key `number` with its value, which goes to the clone `marked`, from 0.
  pub(crate) fn key(&self, number: u32, marked: usize) -> Key {
    let waiting = Arc::new(Mutex::new(Some(self.take(number))));
    Key { id: number, clones: Arc::default(), marked, waiting, _mark: None }
  }

  /// The key `id` with the value of `number` from the start. Its clones have none.
  pub(crate) fn first_key(&self, id: u32, number: u32) -> Key {
    Key { id, clones: Arc::default(), marked: 0, waiting: Arc::default(), _mark: Some(self.take(number)) }
  }

  /// Whether the owner has got every value.
  pub(crate) fn are_empty(&self) -> bool {
    let seats = self.0.lock().expect("seats");
    seats.iter().all(|seat| seat.0.lock().expect("a mark").is_none())
  }

  /// A flow that puts each value in the place of its number.
  pub(crate) fn flow(&self) -> Flow<u32, Marked, NotUsed> {
    let seats = self.clone();
    Flow::from_function(move |number| seats.take(number))
  }
}
