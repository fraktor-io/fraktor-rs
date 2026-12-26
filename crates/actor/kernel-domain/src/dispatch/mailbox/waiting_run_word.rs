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

//! Pure transitions of the word that tells whether a mailbox keeps a run.

#[cfg(test)]
#[path = "waiting_run_word_test.rs"]
mod tests;

/// Whether the run of a mailbox waits in the mailbox itself, as one word.
///
/// Bit 0 tells whether a run waits here. Whoever clears it owns the run and
/// its reservation. Bit 1 tells whether the actor is in the table of its
/// system, which alone lets a run wait here: the end of the system closes the
/// mailboxes of the table, and a close takes the run that waits.
///
/// The run has no name. A mailbox stays scheduled from the hand-over of a run
/// until that run is over, as in Pekko (`Mailbox.scala:216-237`,
/// `Dispatcher.scala:146-171`), so there is no second one to tell it from.
/// The atomic shell in `fraktor-actor-kernel` applies the transitions.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct WaitingRunWord(u32);

impl WaitingRunWord {
  /// Bit 0: a run waits in the mailbox.
  pub const WAITING: u32 = 1;
  /// Bit 1: the actor is in the table (once set it never clears).
  pub const IN_TABLE: u32 = 2;

  /// The word of a new mailbox: nothing waits, and the actor is not in the
  /// table.
  #[must_use]
  pub const fn new() -> Self {
    Self(0)
  }

  /// Wraps a raw word read from an atomic cell.
  #[must_use]
  pub const fn from_raw(word: u32) -> Self {
    Self(word)
  }

  /// Returns the underlying raw word.
  #[must_use]
  pub const fn raw(self) -> u32 {
    self.0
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

  /// Returns the word after a run has been left in the mailbox.
  #[must_use]
  pub const fn left(self) -> Self {
    Self(self.0 | Self::WAITING)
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
