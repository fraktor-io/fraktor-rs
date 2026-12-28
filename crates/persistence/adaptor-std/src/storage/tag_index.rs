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

//! Global offsets of the rows that carry a tag.

use std::{
  collections::BTreeMap,
  ops::Bound::{Excluded, Included},
  sync::Arc,
};

use fraktor_persistence_port::read_journal::{ReadJournalError, ReadJournalOffset};

/// Part of a page that a query asks for: `limit` rows with an offset in `after + 1..=to`.
#[derive(Clone, Copy)]
pub(crate) struct Window {
  pub(crate) after: u64,
  pub(crate) to: u64,
  pub(crate) limit: usize,
}

impl Window {
  /// Accepts the offsets that the file plugins give out, as the store of the Pekko testkit does
  /// (`PersistenceTestKitDurableStateStore.scala:102-107`).
  pub(crate) fn new(
    after: &ReadJournalOffset,
    to: Option<&ReadJournalOffset>,
    limit: usize,
  ) -> Result<Self, ReadJournalError> {
    Ok(Self { after: position(after)?, to: to.map_or(Ok(u64::MAX), position)?, limit })
  }
}

fn position(offset: &ReadJournalOffset) -> Result<u64, ReadJournalError> {
  match offset {
    | ReadJournalOffset::NoOffset => Ok(0),
    | ReadJournalOffset::Sequence(position) => Ok(*position),
    | other => Err(ReadJournalError::InvalidOffset(format!("{other:?} is not a sequence offset").into_boxed_str())),
  }
}

/// The offset of a position, where zero stands for an empty result.
pub(crate) const fn offset_at(position: u64) -> ReadJournalOffset {
  match position {
    | 0 => ReadJournalOffset::NoOffset,
    | position => ReadJournalOffset::Sequence(position),
  }
}

/// Maps each tag to its offsets, and each offset to the persistence ID whose file holds the row.
#[derive(Default)]
pub(crate) struct TagIndex(BTreeMap<String, BTreeMap<u64, Arc<str>>>);

impl TagIndex {
  pub(crate) fn insert(&mut self, tag: &str, offset: u64, pid: &Arc<str>) {
    if let Some(rows) = self.0.get_mut(tag) {
      rows.insert(offset, Arc::clone(pid));
    } else {
      self.0.insert(tag.to_owned(), BTreeMap::from([(offset, Arc::clone(pid))]));
    }
  }

  pub(crate) fn remove(&mut self, tag: &str, offset: u64) {
    if let Some(rows) = self.0.get_mut(tag) {
      rows.remove(&offset);
      if rows.is_empty() {
        self.0.remove(tag);
      }
    }
  }

  /// Highest offset of `tag` that is not above `limit`, or zero.
  pub(crate) fn highest(&self, tag: &str, limit: u64) -> u64 {
    self.0.get(tag).and_then(|rows| rows.range(..=limit).next_back()).map_or(0, |(offset, _)| *offset)
  }

  pub(crate) fn select(&self, tag: &str, window: Window) -> Vec<(u64, Arc<str>)> {
    let Some(rows) = self.0.get(tag).filter(|_| window.after < window.to) else {
      return Vec::new();
    };
    let range = rows.range((Excluded(window.after), Included(window.to)));
    range.take(window.limit).map(|(offset, pid)| (*offset, Arc::clone(pid))).collect()
  }
}
