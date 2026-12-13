// SPDX-License-Identifier: Apache-2.0

//! Commands accepted by a chat room session.

use super::NotifyPayload;

/// Commands accepted by a per-client session child actor.
#[derive(Clone, Debug, PartialEq)]
pub enum SessionCommand {
  /// Posts a chat message through this session.
  PostMessage {
    /// Message to publish to every session in the room.
    message: String,
  },
  /// Internal notification sent only by the chat room actor.
  NotifyClient(NotifyPayload),
}
