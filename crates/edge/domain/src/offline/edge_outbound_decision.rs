// SPDX-License-Identifier: Apache-2.0

//! Outcome of deciding what to do with an outbound message.

/// What a session does with a message it is asked to send.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgeOutboundDecision {
  /// Send the message now, consuming one credit.
  Send,
  /// Refuse the message, because the active session has no credit for it.
  Backpressure,
  /// Append the message to the offline queue.
  Queue,
  /// Remove the oldest queued message, then append the new one.
  EvictOldest,
  /// Drop the new message, because the offline queue is full.
  DropNewest,
}
