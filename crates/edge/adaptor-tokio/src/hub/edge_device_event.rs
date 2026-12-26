// SPDX-License-Identifier: Apache-2.0

//! Lifecycle notifications emitted by [`super::TokioEdgeHub`].

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

use super::EdgeDeviceId;

/// Device lifecycle event sent to the optional observer registered on [`super::TokioEdgeHub`].
#[derive(Debug, Clone)]
pub enum EdgeDeviceEvent {
  /// An authenticated device attached to its proxy actor.
  Connected {
    /// Authenticated device identifier.
    device_id: EdgeDeviceId,
    /// Standard [`ActorRef`] standing for the device inside the actor system.
    proxy: ActorRef,
  },
  /// A device's proxy actor stopped and was removed from the hub registry.
  Disconnected {
    /// Authenticated device identifier.
    device_id: EdgeDeviceId,
    /// Proxy [`ActorRef`] that terminated.
    proxy: ActorRef,
  },
}
