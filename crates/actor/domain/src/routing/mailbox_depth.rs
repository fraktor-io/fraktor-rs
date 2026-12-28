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

//! What a smallest-mailbox scan knows about the messages of one mailbox.

#[cfg(test)]
#[path = "mailbox_depth_test.rs"]
mod tests;

/// The score of a mailbox whose messages are not counted: just better than a
/// suspended mailbox (Pekko's `Long.MaxValue - 3`).
const UNCOUNTED_SCORE: i64 = i64::MAX - 3;

/// What a smallest-mailbox scan knows about the messages a routee's mailbox
/// holds, as Pekko's `SmallestMailboxRoutingLogic` reads them: `hasMessages`
/// first, and `numberOfMessages` only in the second pass.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum MailboxDepth {
  /// The mailbox holds no message.
  Empty,
  /// The mailbox holds messages, and the first pass does not count them.
  Uncounted,
  /// The second pass counted this many messages. A count of 0 races with the
  /// read that saw messages, and scores as uncounted, as does a count that
  /// reaches the uncounted score.
  Counted(i64),
}

impl MailboxDepth {
  /// Returns the part of a routee's score that its messages make: 0 for an
  /// empty mailbox, the count when the second pass counted one or more, and
  /// `i64::MAX - 3` otherwise.
  #[must_use]
  pub const fn score(self) -> i64 {
    match self {
      | MailboxDepth::Empty => 0,
      | MailboxDepth::Uncounted => UNCOUNTED_SCORE,
      | MailboxDepth::Counted(count) => {
        if count > 0 && count < UNCOUNTED_SCORE {
          count
        } else {
          UNCOUNTED_SCORE
        }
      },
    }
  }
}
