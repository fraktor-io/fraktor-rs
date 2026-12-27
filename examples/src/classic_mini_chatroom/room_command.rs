// SPDX-License-Identifier: Apache-2.0

//! Public commands accepted by the classic chat room actor.

/// Commands sent by clients to [`ChatRoom`](super::ChatRoom).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RoomCommand {
  /// Requests a per-client session actor for `screen_name`, replying to `ctx.sender()`.
  GetSession {
    /// Name the client chats under.
    screen_name: String,
  },
}
