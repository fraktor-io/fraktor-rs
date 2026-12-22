// SPDX-License-Identifier: Apache-2.0

//! Outcome of telling a message to an edge session.

use super::EdgeMessage;

/// What became of a message that an edge session took responsibility for.
#[derive(Debug, Clone, PartialEq, Eq)]
#[must_use]
pub enum EdgeTellOutcome {
  /// The message was handed to the link.
  Sent,
  /// The session is not active, and the message waits in the offline queue.
  Queued,
  /// The message waits in the offline queue, which lost its oldest message to make room.
  QueuedAfterEviction(EdgeMessage),
  /// The offline queue was full, and the message was dropped.
  Dropped,
}
