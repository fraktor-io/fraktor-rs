// SPDX-License-Identifier: Apache-2.0

//! Commands accepted by [`super::DeviceGroup`].

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use crate::typed_iot_tutorial::device_coordinator::{DeviceRegistered, ReplyDeviceList, RespondAllTemperatures};

/// Commands accepted by the device group actor.
#[derive(Clone, Debug, PartialEq)]
pub enum DeviceGroupCommand {
  /// Registers `device_id`, spawning its device on first registration.
  RequestTrackDevice {
    /// Group the device belongs to.
    group_id: String,
    /// Device to register.
    device_id: String,
    /// Receiver of the registered device.
    reply_to: ActorRef<DeviceRegistered>,
  },
  /// Asks for the ids of the tracked devices.
  RequestDeviceList {
    /// Correlation id echoed in the reply.
    request_id: u64,
    /// Group to list.
    group_id: String,
    /// Receiver of the list.
    reply_to: ActorRef<ReplyDeviceList>,
  },
  /// Asks for the temperatures of every tracked device.
  RequestAllTemperatures {
    /// Correlation id echoed in the reply.
    request_id: u64,
    /// Group to query.
    group_id: String,
    /// Receiver of the readings.
    reply_to: ActorRef<RespondAllTemperatures>,
  },
  /// Internal notification that a watched device stopped.
  DeviceTerminated {
    /// Device that stopped.
    device_id: String,
  },
}
