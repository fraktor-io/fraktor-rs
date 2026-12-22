// SPDX-License-Identifier: Apache-2.0

//! Outcome of telling a message to an edge session.

use super::EdgeMessage;

/// What became of a message that an edge session took responsibility for.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub enum EdgeTellOutcome {
  /// The message was handed to the link.
  Sent,
  /// The message cannot be sent yet and waits in the bounded queue.
  Queued,
  /// The message waits in the bounded queue, which was full and lost this oldest message to make
  /// room.
  QueuedAfterEviction(EdgeMessage),
  /// The bounded queue was full, and the new message was dropped.
  Dropped,
}
