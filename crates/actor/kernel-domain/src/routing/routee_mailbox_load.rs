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

//! What a smallest-mailbox scan reads of one routee's mailbox.

#[cfg(test)]
#[path = "routee_mailbox_load_test.rs"]
mod tests;

use crate::routing::MailboxDepth;

/// The score of a suspended mailbox: just better than no routee (Pekko's
/// `Long.MaxValue - 1`).
const SUSPENDED_SCORE: i64 = i64::MAX - 1;

/// What a smallest-mailbox scan reads of one routee's mailbox
/// (`SmallestMailbox.scala:76-87`).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum RouteeMailboxLoad {
  /// The mailbox is closed because the actor stopped. Pekko's stopped cell
  /// holds the dead-letter mailbox, which is neither suspended nor processing
  /// and holds no message, whatever the closed mailbox held.
  Closed,
  /// The mailbox is suspended.
  Suspended,
  /// The mailbox is open and not suspended.
  Open {
    /// Whether the actor is processing a message.
    processing: bool,
    /// What the scan knows about the messages the mailbox holds.
    depth: MailboxDepth,
  },
}

impl RouteeMailboxLoad {
  /// Returns the routee's score; the lowest wins, and 0 wins at once.
  #[must_use]
  pub const fn score(self) -> i64 {
    match self {
      | RouteeMailboxLoad::Closed => 0,
      | RouteeMailboxLoad::Suspended => SUSPENDED_SCORE,
      | RouteeMailboxLoad::Open { processing, depth } => {
        let busy = if processing { 1 } else { 0 };
        busy + depth.score()
      },
    }
  }
}
