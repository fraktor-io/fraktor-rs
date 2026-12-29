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

//! Pure transitions of the word that tells whether a mailbox still has its queue.

#[cfg(test)]
#[path = "queue_use_word_test.rs"]
mod tests;

/// How many callers are inside the queue of a mailbox, and whether the mailbox
/// has let go of that queue, as one word.
///
/// Bit 0 tells whether the mailbox has let go. Pekko's `unregister` puts the dead
/// letter mailbox in the place of the one of a stopped actor
/// (`AbstractDispatcher.scala:279-284`), and the garbage collector takes the queue
/// once no thread reads it. Here the count above bit 0 tells who still reads it.
///
/// While somebody is inside, another call may still enter, because it may come from
/// the queue itself, further in on the same stack. The word is over once the mailbox
/// has let go and nobody is inside. It then never changes again, so whoever makes it
/// so is the only one that drops the queue. The atomic shell in
/// `fraktor-actor-kernel` applies the transitions.
#[derive(Clone, Copy, PartialEq, Eq)]
#[cfg_attr(test, derive(Debug))]
pub struct QueueUseWord(u32);

impl QueueUseWord {
  /// Bit 0: the mailbox has let go of the queue (once set it never clears).
  pub const RELEASED: u32 = 1;
  /// Bit 1 and up: one caller inside the queue.
  pub const USE: u32 = 2;

  /// The word of a new mailbox: it has its queue, and nobody is inside.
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

  /// Returns how many callers are inside the queue.
  #[must_use]
  pub const fn uses(self) -> u32 {
    self.0 / Self::USE
  }

  /// Returns whether the mailbox has let go of the queue and nobody is inside.
  #[must_use]
  pub const fn is_over(self) -> bool {
    self.0 == Self::RELEASED
  }

  /// Returns the word with one more caller inside, or `None` when the queue is
  /// gone or the count is full.
  #[must_use]
  pub const fn entered(self) -> Option<Self> {
    if self.is_over() || self.0 > u32::MAX - Self::USE {
      None
    } else {
      Some(Self(self.0 + Self::USE))
    }
  }

  /// Returns the word with one caller less inside. Without a caller it stays.
  #[must_use]
  pub const fn left(self) -> Self {
    if self.0 < Self::USE {
      self
    } else {
      Self(self.0 - Self::USE)
    }
  }

  /// Returns the word after the mailbox has let go of the queue.
  #[must_use]
  pub const fn released(self) -> Self {
    if self.0 % Self::USE == Self::RELEASED {
      self
    } else {
      Self(self.0 + Self::RELEASED)
    }
  }
}

impl Default for QueueUseWord {
  fn default() -> Self {
    Self::new()
  }
}
