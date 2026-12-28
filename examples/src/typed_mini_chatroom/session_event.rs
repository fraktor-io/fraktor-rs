// SPDX-License-Identifier: Apache-2.0

//! Events sent from the chat room and its sessions to a client.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::SessionCommand;

/// Events sent from the chat room and session actors to a client.
#[derive(Clone, Debug, PartialEq)]
pub enum SessionEvent {
  /// Grants a session handle the client can use to post messages.
  SessionGranted {
    /// Session child actor accepting [`SessionCommand::PostMessage`].
    handle: ActorRef<SessionCommand>,
  },
  /// Reports that the chat room denied the session request.
  SessionDenied {
    /// Why the session was denied.
    reason: String,
  },
  /// Delivers a message published by `screen_name`.
  MessagePosted {
    /// Screen name of the publishing session.
    screen_name: String,
    /// Published message.
    message: String,
  },
}
