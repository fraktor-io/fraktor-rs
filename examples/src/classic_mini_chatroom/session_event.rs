// SPDX-License-Identifier: Apache-2.0

//! Events delivered from the classic chat room to connected clients.

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

/// Events sent to a chat room client.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionEvent {
  /// Grants a session handle the client can use to post messages.
  SessionGranted {
    /// Session actor that accepts the client's commands.
    handle: ActorRef,
  },
  /// Denies a session request with a human-readable reason.
  SessionDenied {
    /// Reason for the denial.
    reason: String,
  },
  /// Delivers a message posted by `screen_name` to every active session.
  MessagePosted {
    /// Name of the client that posted the message.
    screen_name: String,
    /// Posted text.
    message: String,
  },
}
