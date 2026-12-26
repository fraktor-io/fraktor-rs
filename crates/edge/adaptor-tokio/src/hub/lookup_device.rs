// SPDX-License-Identifier: Apache-2.0

//! Query message for looking up a device's proxy actor in [`super::TokioEdgeHub`].

use super::EdgeDeviceId;

/// Message sent to a [`super::TokioEdgeHub`] actor (typically via `ActorRef::ask`) to look up the
/// current proxy [`fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef`] for a device.
///
/// The hub replies with `Option<ActorRef>`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LookupDevice {
  device_id: EdgeDeviceId,
}

impl LookupDevice {
  /// Creates a lookup request for `device_id`.
  #[must_use]
  pub const fn new(device_id: EdgeDeviceId) -> Self {
    Self { device_id }
  }

  /// Returns the requested device identifier.
  #[must_use]
  pub const fn device_id(&self) -> &EdgeDeviceId {
    &self.device_id
  }
}
