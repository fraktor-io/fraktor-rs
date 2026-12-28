// SPDX-License-Identifier: Apache-2.0

//! Lookup request accepted by either target.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

/// Asks a target to return its value to `reply_to`.
#[derive(Clone, Debug)]
pub struct Lookup {
  /// Destination for the target's reply.
  pub reply_to: ActorRef<&'static str>,
}
