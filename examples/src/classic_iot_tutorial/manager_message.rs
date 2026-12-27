// SPDX-License-Identifier: Apache-2.0

//! Messages exchanged with classic IoT `DeviceManager`, `DeviceGroup`, and `DeviceGroupQuery`.

use std::collections::{BTreeMap, BTreeSet};

use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;

use super::TemperatureReading;

/// Commands and replies for device registration, listing, and group temperature queries.
#[derive(Clone, Debug, PartialEq)]
pub enum ManagerMessage {
  /// Registers or looks up a device within a group.
  RequestTrackDevice {
    /// Identifier of the device group.
    group_id: String,
    /// Identifier of the device within its group.
    device_id: String,
  },
  /// Confirms device registration and carries the device actor reference.
  DeviceRegistered {
    /// Reference to the registered device actor.
    device: ActorRef,
  },
  /// Requests the active device identifiers in `group_id`.
  RequestDeviceList {
    /// Identifier that matches a reply to its request.
    request_id: u64,
    /// Identifier of the device group.
    group_id: String,
  },
  /// Reports the sorted set of active device identifiers in a group.
  ReplyDeviceList {
    /// Identifier that matches a reply to its request.
    request_id: u64,
    /// Identifiers of the active devices.
    ids: BTreeSet<String>,
  },
  /// Queries the latest temperature from every device in `group_id`.
  RequestAllTemperatures {
    /// Identifier that matches a reply to its request.
    request_id: u64,
    /// Identifier of the device group.
    group_id: String,
  },
  /// Aggregated temperature readings for all queried devices.
  RespondAllTemperatures {
    /// Identifier that matches a reply to its request.
    request_id: u64,
    /// Reading of each queried device, by device identifier.
    temperatures: BTreeMap<String, TemperatureReading>,
  },
}
