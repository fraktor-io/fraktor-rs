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

//! What the kernel reads of one routee's mailbox for a smallest-mailbox scan.

#[cfg(test)]
#[path = "mailbox_reading_test.rs"]
mod tests;

use crate::routing::{MailboxDepth, RouteeMailboxLoad};

/// The flags the kernel reads of one routee's mailbox, before the scan turns
/// them into a [`RouteeMailboxLoad`] (`SmallestMailbox.scala:76-87`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct MailboxReading {
  closed: bool,
  suspended: bool,
  processing: bool,
  has_messages: bool,
}

impl MailboxReading {
  /// Creates a reading of a mailbox: whether it is closed, suspended,
  /// processing a message, and holding messages.
  #[must_use]
  pub const fn new(closed: bool, suspended: bool, processing: bool, has_messages: bool) -> Self {
    Self { closed, suspended, processing, has_messages }
  }

  /// Returns whether the scan counts the messages: only in its second pass,
  /// and only of an open mailbox that is not suspended and holds messages.
  #[must_use]
  pub const fn counts_messages(self, deep: bool) -> bool {
    deep && !self.closed && !self.suspended && self.has_messages
  }

  /// Returns what the scan reads of the mailbox in one pass, given the count
  /// the kernel took when [`Self::counts_messages`] asked for it.
  ///
  /// A closed mailbox reads as closed before its suspend count is looked at:
  /// a stopped Pekko actor holds the dead-letter mailbox, which is closed but
  /// not suspended (`AbstractDispatcher.scala:282`, `Mailbox.scala:48,54`),
  /// while a stopped mailbox here keeps the suspend count it closed with.
  #[must_use]
  pub const fn load(self, deep: bool, count: i64) -> RouteeMailboxLoad {
    if self.closed {
      RouteeMailboxLoad::Closed
    } else if self.suspended {
      RouteeMailboxLoad::Suspended
    } else {
      let depth = if !self.has_messages {
        MailboxDepth::Empty
      } else if deep {
        MailboxDepth::Counted(count)
      } else {
        MailboxDepth::Uncounted
      };
      RouteeMailboxLoad::Open { processing: self.processing, depth }
    }
  }
}
