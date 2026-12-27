// SPDX-License-Identifier: Apache-2.0

//! Public commands accepted by a classic chat room session handle.

/// Commands sent by a client to its granted session handle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionCommand {
  /// Posts a message to all active sessions in the chat room.
  PostMessage {
    /// Text to post.
    message: String,
  },
}
