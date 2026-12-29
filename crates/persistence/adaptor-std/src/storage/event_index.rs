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

//! Global offsets of the events of a journal.

use std::{
  collections::{BTreeMap, BTreeSet},
  io,
  sync::Arc,
};

use fraktor_persistence_domain::OffsetSequence;

use crate::storage::{
  atomic_io::invalid,
  tag_index::{TagIndex, Window},
};

/// The order of all events of a journal, and where to find those with a tag.
///
/// Writes of different persistence IDs overlap, so an event can become durable before one with a lower
/// offset. Queries see no offset from the lowest unfinished write on. A live query would otherwise move
/// past the event of that write and never return it.
#[derive(Default)]
pub(crate) struct EventIndex {
  offsets: OffsetSequence,
  /// First offset of each write that has not ended.
  in_flight: BTreeSet<u64>,
  tags: TagIndex,
  /// Offset at which each persistence ID was first stored.
  created: BTreeMap<Arc<str>, u64>,
}

impl EventIndex {
  /// Highest offset given out so far.
  pub(crate) const fn last(&self) -> u64 {
    self.offsets.last()
  }

  /// Gives out `count` offsets and returns the first one. [`Self::release`] ends the write.
  pub(crate) fn reserve(&mut self, count: usize) -> io::Result<u64> {
    let reserved = u64::try_from(count).ok().and_then(|count| self.offsets.reserve(count));
    let Some((first, offsets)) = reserved else {
      return Err(invalid("journal offsets exhausted"));
    };
    self.offsets = offsets;
    self.in_flight.insert(first);
    Ok(first)
  }

  pub(crate) fn release(&mut self, first: u64) {
    self.in_flight.remove(&first);
  }

  fn visible(&self) -> u64 {
    self.offsets.visible(self.in_flight.first().copied())
  }

  /// Records that the journal has stored `pid` at `offset`.
  pub(crate) fn record_name(&mut self, pid: &Arc<str>, offset: u64) {
    self.offsets = self.offsets.recover(offset);
    if let Some(created) = self.created.get_mut(pid) {
      *created = offset.min(*created);
    } else {
      self.created.insert(Arc::clone(pid), offset);
    }
  }

  pub(crate) fn record_event(&mut self, pid: &Arc<str>, offset: u64, tags: &[String]) {
    self.record_name(pid, offset);
    for tag in tags {
      self.tags.insert(tag, offset, pid);
    }
  }

  pub(crate) fn forget_event(&mut self, offset: u64, tags: &[String]) {
    for tag in tags {
      self.tags.remove(tag, offset);
    }
  }

  /// Highest visible offset of `tag`, or zero.
  pub(crate) fn highest(&self, tag: &str) -> u64 {
    self.tags.highest(tag, self.visible())
  }

  pub(crate) fn select(&self, tag: &str, window: Window) -> Vec<(u64, Arc<str>)> {
    self.tags.select(tag, window)
  }

  /// Names after `cursor` in their own order that were created up to `to`, and the last creation offset.
  pub(crate) fn names(&self, cursor: Option<&str>, to: u64, limit: usize) -> (Vec<String>, u64) {
    let visible = self.visible();
    let created = || self.created.iter().filter(|(_, offset)| **offset <= visible);
    let highest = created().map(|(_, offset)| *offset).max().unwrap_or(0);
    let names = created().filter(|(pid, offset)| **offset <= to && cursor.is_none_or(|cursor| pid.as_ref() > cursor));
    (names.take(limit).map(|(pid, _)| pid.to_string()).collect(), highest)
  }
}
