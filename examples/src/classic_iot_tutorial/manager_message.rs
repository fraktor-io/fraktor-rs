// SPDX-License-Identifier: Apache-2.0

//! Messages exchanged with classic IoT `DeviceManager`, `DeviceGroup`, and `DeviceGroupQuery`.

use std::collections::{BTreeMap, BTreeSet};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

use super::TemperatureReading;

/// Commands and replies for device registration, listing, and group temperature queries.
#[derive(Clone, Debug, PartialEq)]
pub enum ManagerMessage {
  /// Registers or looks up a device within a group.
  RequestTrackDevice { group_id: String, device_id: String },
  /// Confirms device registration and carries the device actor reference.
  DeviceRegistered { device: ActorRef },
  /// Requests the active device identifiers in `group_id`.
  RequestDeviceList { request_id: u64, group_id: String },
  /// Reports the sorted set of active device identifiers in a group.
  ReplyDeviceList { request_id: u64, ids: BTreeSet<String> },
  /// Queries the latest temperature from every device in `group_id`.
  RequestAllTemperatures { request_id: u64, group_id: String },
  /// Aggregated temperature readings for all queried devices.
  RespondAllTemperatures { request_id: u64, temperatures: BTreeMap<String, TemperatureReading> },
}
