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

//! Pure transitions of the word that holds the waiting run of a mailbox.

use super::RunNumber;

#[cfg(test)]
#[path = "waiting_run_word_test.rs"]
mod tests;

/// The run of a mailbox that waits in the mailbox itself, as one word.
///
/// A waiting run is a number, and whoever takes the number owns the run and
/// its reservation. Bit 0 tells whether the run of the last number waits
/// here. Bit 1 tells whether the actor is in the table of its system, which
/// alone lets a run wait here: the end of the system looks for waiting runs
/// in the mailboxes of the table. The last number drawn lives from bit 2 up.
/// The atomic shell in `fraktor-actor-kernel` owns the compare-and-swaps.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct WaitingRunWord(u64);

impl WaitingRunWord {
  /// Bit 0: the run of the last number waits in the mailbox.
  pub const WAITING: u64 = 1;
  /// Bit 1: the actor is in the table (once set it never clears).
  pub const IN_TABLE: u64 = 2;
  /// Bit 2+: the unit of the number.
  pub const NUMBER_UNIT: u64 = 4;

  /// The word of a new mailbox: no number drawn, nothing waits, and the
  /// actor is not in the table.
  #[must_use]
  pub const fn new() -> Self {
    Self(0)
  }

  /// Wraps a raw word read from an atomic cell.
  #[must_use]
  pub const fn from_raw(word: u64) -> Self {
    Self(word)
  }

  /// Returns the underlying raw word.
  #[must_use]
  pub const fn raw(self) -> u64 {
    self.0
  }

  /// Returns the word in which the run `number` waits. There is only one, so
  /// a compare-and-swap that expects it takes this run and no other.
  #[must_use]
  pub const fn waiting(number: RunNumber) -> Self {
    Self(number.get() * Self::NUMBER_UNIT + Self::IN_TABLE + Self::WAITING)
  }

  /// Returns whether a run waits in the mailbox.
  #[must_use]
  pub const fn is_waiting(self) -> bool {
    (self.0 & Self::WAITING) != 0
  }

  /// Returns whether the actor is in the table.
  #[must_use]
  pub const fn is_in_table(self) -> bool {
    (self.0 & Self::IN_TABLE) != 0
  }

  /// Returns the last number drawn.
  #[must_use]
  pub const fn number(self) -> RunNumber {
    RunNumber::new(self.0 / Self::NUMBER_UNIT)
  }

  /// Draws the next number, for a run that waits somewhere else. Only the
  /// run that holds the scheduled bit draws, so no run waits here.
  #[must_use]
  pub const fn draw(self) -> Self {
    Self(self.0 + Self::NUMBER_UNIT)
  }

  /// Draws the next number and leaves its run in the mailbox. Returns `None`
  /// while the actor is not in the table.
  #[must_use]
  pub const fn leave(self) -> Option<Self> {
    if self.is_in_table() {
      Some(Self(self.draw().0 | Self::WAITING))
    } else {
      None
    }
  }

  /// Returns the word after the waiting run has been taken.
  #[must_use]
  pub const fn taken(self) -> Self {
    Self(self.0 & !Self::WAITING)
  }

  /// Returns the word after the actor has come into the table.
  #[must_use]
  pub const fn enter_table(self) -> Self {
    Self(self.0 | Self::IN_TABLE)
  }
}

impl Default for WaitingRunWord {
  fn default() -> Self {
    Self::new()
  }
}
