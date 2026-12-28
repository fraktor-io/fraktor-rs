// SPDX-License-Identifier: Apache-2.0

//! A request to acquire one permit.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::Permit;

/// Asks the limiter for a permit and names the actor that receives the result.
#[derive(Clone)]
pub struct Request {
  /// Correlates the decision with this request.
  pub id: u32,
  /// Receives the grant or the rejection.
  pub reply_to: ActorRef<Permit>,
}
