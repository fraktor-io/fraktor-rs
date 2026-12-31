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

//! What the drops of the user's values and the system have told.

use std::{
  any::Any,
  collections::{BTreeMap, BTreeSet},
  sync::{Arc, Mutex},
};

use fraktor_actor_kernel::kernel::actor::logging::{EventSink, LogEvent, LogLevel};

use super::part::Part;

/// The end of every panic of this module.
const EXPECTED: &str = "panics (expected)";

#[derive(Default)]
struct Journal {
  armed: BTreeSet<Part>,
  dropped: BTreeMap<Part, usize>,
  errors: usize,
  pongs: usize,
}

#[derive(Clone, Default)]
pub(super) struct Notes(Arc<Mutex<Journal>>);

impl Notes {
  fn with<R>(&self, body: impl FnOnce(&mut Journal) -> R) -> R {
    body(&mut self.0.lock().expect("no panic holds the journal"))
  }

  /// From now on only the drops of `parts` panic.
  pub(super) fn arm(&self, parts: &[Part]) {
    self.with(|journal| journal.armed = parts.iter().copied().collect());
  }

  pub(super) fn value(&self, part: Part) -> Held {
    Held { part, notes: self.clone() }
  }

  pub(super) fn dropped(&self, part: Part) -> usize {
    self.with(|journal| journal.dropped.get(&part).copied().unwrap_or(0))
  }

  /// How many `Error`s tell of the drop of a value.
  pub(super) fn errors(&self) -> usize {
    self.with(|journal| journal.errors)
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

/// A value of the user. Its drop panics while the notes are armed for its part, whoever drops it.
pub(super) struct Held {
  part: Part,
  notes: Notes,
}

impl Held {
  /// What makes a value of another part needs its notes.
  pub(super) fn make(&self, part: Part) -> Self {
    self.notes.value(part)
  }
}

impl Drop for Held {
  fn drop(&mut self) {
    let panics = self.notes.with(|journal| {
      *journal.dropped.entry(self.part).or_default() += 1;
      journal.armed.contains(&self.part)
    });
    assert!(!panics, "the drop of a value of {:?} {EXPECTED}", self.part);
  }
}
