// SPDX-License-Identifier: Apache-2.0

//! Payload of [`super::Command::WrappedUpdateResult`].

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::UpdateResult;

/// Private payload preventing external callers from constructing
/// [`super::Command::WrappedUpdateResult`].
pub struct WrappedUpdateResultPayload {
  pub(super) result: UpdateResult,
  pub(super) reply_to: ActorRef<UpdateResult>,
}
