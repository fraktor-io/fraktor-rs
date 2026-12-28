// SPDX-License-Identifier: Apache-2.0

//! Commands accepted by [`super::ChatRoom`].

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::{PublishPayload, SessionEvent};

/// Commands accepted by the chat room actor.
#[derive(Debug)]
pub enum RoomCommand {
  /// Requests a new session handle for `screen_name`.
  GetSession {
    /// Name the session publishes messages under.
    screen_name: String,
    /// Client that receives the session events.
    reply_to: ActorRef<SessionEvent>,
  },
  /// Internal broadcast command sent only by session child actors.
  PublishSessionMessage(PublishPayload),
}
