// SPDX-License-Identifier: Apache-2.0

//! Commands accepted by [`super::DeviceCoordinator`] (Pekko `DeviceManager.Command`).

use fraktor_actor_typed_kernel::actor_ref::ActorRef;

use super::{DeviceRegistered, ReplyDeviceList, RespondAllTemperatures};

/// Commands accepted by the device manager actor.
#[derive(Clone, Debug, PartialEq)]
pub enum DeviceManagerCommand {
  /// Registers `device_id` in `group_id`, spawning the group on first use.
  RequestTrackDevice {
    /// Group the device belongs to.
    group_id: String,
    /// Device to register.
    device_id: String,
    /// Receiver of the registered device.
    reply_to: ActorRef<DeviceRegistered>,
  },
  /// Asks for the ids of the devices in `group_id`.
  RequestDeviceList {
    /// Correlation id echoed in the reply.
    request_id: u64,
    /// Group to list.
    group_id: String,
    /// Receiver of the list.
    reply_to: ActorRef<ReplyDeviceList>,
  },
  /// Asks for the temperatures of every device in `group_id`.
  RequestAllTemperatures {
    /// Correlation id echoed in the reply.
    request_id: u64,
    /// Group to query.
    group_id: String,
    /// Receiver of the readings.
    reply_to: ActorRef<RespondAllTemperatures>,
  },
  /// Internal notification that a watched group stopped.
  DeviceGroupTerminated {
    /// Group that stopped.
    group_id: String,
  },
}
