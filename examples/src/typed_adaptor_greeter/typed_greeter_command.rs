// SPDX-License-Identifier: Apache-2.0

//! Commands handled by [`super::typed_adaptor_greeter`].

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::TypedGreeterReply;

/// Commands handled by [`super::typed_adaptor_greeter`].
pub enum TypedGreeterCommand {
  /// Records a greeting delivered via fire-and-forget `tell`.
  RecordHello(String),
  /// Requests a greeting reply via `AskPattern::ask` and stops the guardian.
  AskGreeting {
    /// Target name included in the greeting reply.
    name: String,
    /// Temporary reply actor reference supplied by `AskPattern::ask`.
    reply_to: ActorRef<TypedGreeterReply>,
  },
}
