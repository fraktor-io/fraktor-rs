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

//! The sequence numbers of one persistence id in a journal (`InmemJournal.scala:118-137,166-200`).

/// `Int.MaxValue`.
const MOST_EVENTS: u64 = 2_147_483_647;

/// Remembers the highest sequence number that was ever stored. A deletion does not lower it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct StoredNumbers {
  highest: u64,
}

impl StoredNumbers {
  /// The numbers of a persistence id without events.
  pub const NONE: Self = Self { highest: 0 };

  /// Returns the highest number, or 0 when no event was ever stored.
  #[must_use]
  pub const fn highest(self) -> u64 {
    self.highest
  }

  /// Stores an event with `number` (`InmemJournal.scala:183-184`).
  #[must_use]
  pub const fn store(self, number: u64) -> Self {
    if number > self.highest {
      Self { highest: number }
    } else {
      self
    }
  }

  /// Returns where a deletion up to `requested` ends (`InmemJournal.scala:129`).
  #[must_use]
  pub const fn deletion_end(self, requested: u64) -> u64 {
    if requested < self.highest {
      requested
    } else {
      self.highest
    }
  }

  /// Whether a deletion up to `requested` takes the event `number`. Deletions begin at 1
  /// (`InmemJournal.scala:130-134`).
  #[must_use]
  pub const fn deletes(self, requested: u64, number: u64) -> bool {
    number > 0 && number <= self.deletion_end(requested)
  }

  /// Returns how many events a replay hands over that asks for `max`: a Pekko collection takes no more
  /// than `Int.MaxValue` (`InmemJournal.scala:194,202-203`).
  #[must_use]
  pub const fn replay_limit(max: u64) -> u64 {
    if max > MOST_EVENTS {
      MOST_EVENTS
    } else {
      max
    }
  }

  /// Whether a replay between `from` and `to` shows the event `number`
  /// (`InmemJournal.scala:120-122,192-194`).
  #[must_use]
  pub const fn shows(self, from: u64, to: u64, number: u64) -> bool {
    self.highest > 0 && from <= number && number <= to && number <= self.highest
  }
}
