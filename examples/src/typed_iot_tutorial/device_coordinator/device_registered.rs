// SPDX-License-Identifier: Apache-2.0

//! Reply to a track-device request.

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use crate::typed_iot_tutorial::device::DeviceCommand;

/// Device actor registered for the requested device id.
#[derive(Clone, Debug, PartialEq)]
pub struct DeviceRegistered {
  /// The registered device.
  pub device: ActorRef<DeviceCommand>,
}
