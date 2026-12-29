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

//! Global offsets of the rows of a store, and how far a query may read them.

#[cfg(test)]
#[path = "offset_sequence_test.rs"]
mod tests;

/// The highest offset that a store has given out. Offsets start at one, so zero stands for none.
///
/// Every row takes the next offset, and a query returns the rows after an offset in that order
/// (`PersistenceTestKitDurableStateStore.scala:72-124`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OffsetSequence {
  last: u64,
}

impl OffsetSequence {
  /// No offset is given out.
  pub const START: Self = Self { last: 0 };

  /// Continues after `last`.
  #[must_use]
  pub const fn new(last: u64) -> Self {
    Self { last }
  }

  /// The highest offset given out, or zero.
  #[must_use]
  pub const fn last(self) -> u64 {
    self.last
  }

  /// Gives out `count` offsets for one write. Returns the first one and the sequence after them, or
  /// `None` when there are not enough offsets left. A write without rows gets no offset either.
  #[must_use]
  pub const fn reserve(self, count: u64) -> Option<(u64, Self)> {
    if count == 0 {
      return None;
    }
    match self.last.checked_add(count) {
      | Some(last) => Some((last - (count - 1), Self { last })),
      | None => None,
    }
  }

  /// Keeps an offset that a file holds from being given out again.
  #[must_use]
  pub const fn recover(self, stored: u64) -> Self {
    if stored > self.last {
      Self { last: stored }
    } else {
      self
    }
  }

  /// The highest offset that a query may read. `lowest_open` is the lowest first offset of the writes
  /// that have not ended.
  ///
  /// Writes overlap, so a row can become durable before one with a lower offset. A live query that has
  /// moved past the lower one would never return it.
  #[must_use]
  pub const fn visible(self, lowest_open: Option<u64>) -> u64 {
    match lowest_open {
      | None => self.last,
      | Some(first) => {
        if first == 0 {
          0
        } else if first <= self.last {
          first - 1
        } else {
          self.last
        }
      },
    }
  }
}
