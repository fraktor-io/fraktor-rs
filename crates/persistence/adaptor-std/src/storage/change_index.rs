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

//! Global offsets of the most recent change of each durable state.

use std::{collections::BTreeMap, sync::Arc};

use fraktor_persistence_domain::OffsetSequence;

use crate::storage::tag_index::{TagIndex, Window};

struct Place {
  offset: u64,
  tag: String,
}

/// The order of the changes, one for each state. The store writes one state at a time, so changes enter
/// the index in the order of their offsets.
#[derive(Default)]
pub(crate) struct ChangeIndex {
  offsets: OffsetSequence,
  places: BTreeMap<Arc<str>, Place>,
  tags: TagIndex,
}

impl ChangeIndex {
  /// Gives out the next offset, or nothing when there is none left.
  pub(crate) fn reserve(&mut self) -> Option<u64> {
    let (offset, offsets) = self.offsets.reserve(1)?;
    self.offsets = offsets;
    Some(offset)
  }

  /// Keeps an offset that a file holds from being given out again.
  pub(crate) fn recover(&mut self, offset: u64) {
    self.offsets = self.offsets.recover(offset);
  }

  /// Replaces the change of `pid`.
  pub(crate) fn publish(&mut self, pid: &str, offset: u64, tag: &str) {
    let (pid, replaced) =
      self.places.remove_entry(pid).map_or_else(|| (Arc::from(pid), None), |(pid, place)| (pid, Some(place)));
    if let Some(place) = replaced {
      self.tags.remove(&place.tag, place.offset);
    }
    self.tags.insert(tag, offset, &pid);
    self.places.insert(pid, Place { offset, tag: tag.to_owned() });
  }

  pub(crate) fn highest(&self, tag: &str) -> u64 {
    self.tags.highest(tag, u64::MAX)
  }

  pub(crate) fn select(&self, tag: &str, window: Window) -> Vec<(u64, Arc<str>)> {
    self.tags.select(tag, window)
  }
}
