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

//! The events of the in-memory journal (`InmemJournal.scala:166-204`).

use alloc::{collections::BTreeMap, string::String, vec::Vec};
use core::mem;

use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;
use fraktor_persistence_domain::journal::StoredNumbers;

use crate::adapter::PersistentRepr;

struct Entry {
  numbers: StoredNumbers,
  events: DropOneByOne<Vec<PersistentRepr>>,
}

impl Entry {
  const EMPTY: Self = Self { numbers: StoredNumbers::NONE, events: DropOneByOne(Vec::new()) };
}

/// The events of each persistence id, in the order of their writes.
#[derive(Default)]
pub(super) struct InmemMessages(BTreeMap<String, Entry>);

impl InmemMessages {
  pub(super) fn add(&mut self, event: PersistentRepr) {
    let entry = self.0.entry(String::from(&*event.persistence_id)).or_insert(Entry::EMPTY);
    entry.numbers = entry.numbers.store(event.sequence_nr);
    entry.events.push(event);
  }

  /// Deletes the events from number 1 up to `to_sequence_nr`, but not above the highest number. Returns
  /// the number up to which it has deleted, and the events, which the caller drops without the lock.
  pub(super) fn delete_to(
    &mut self,
    persistence_id: &str,
    to_sequence_nr: u64,
  ) -> (u64, DropOneByOne<Vec<PersistentRepr>>) {
    let Some(Entry { numbers, events }) = self.0.get_mut(persistence_id) else {
      return (0, DropOneByOne::default());
    };
    let (deleted, kept): (Vec<_>, Vec<_>) =
      mem::take(events).into_iter().partition(|event| numbers.deletes(to_sequence_nr, event.sequence_nr));
    *events = DropOneByOne(kept);
    (numbers.deletion_end(to_sequence_nr), DropOneByOne(deleted))
  }

  /// Returns the first `max` events between the two numbers.
  pub(super) fn read(&self, persistence_id: &str, from: u64, to: u64, max: u64) -> Vec<PersistentRepr> {
    let Some(Entry { numbers, events }) = self.0.get(persistence_id) else {
      return Vec::new();
    };
    let events = events.iter().filter(|event| numbers.shows(from, to, event.sequence_nr));
    events.take(usize::try_from(StoredNumbers::replay_limit(max)).unwrap_or(usize::MAX)).cloned().collect()
  }

  pub(super) fn highest_sequence_nr(&self, persistence_id: &str) -> u64 {
    self.0.get(persistence_id).map_or(0, |entry| entry.numbers.highest())
  }
}
