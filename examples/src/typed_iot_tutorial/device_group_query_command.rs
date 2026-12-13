// SPDX-License-Identifier: Apache-2.0

//! Commands accepted by [`super::DeviceGroupQuery`].

use super::RespondTemperature;

/// Commands accepted by the group query actor.
#[derive(Clone, Debug, PartialEq)]
pub enum DeviceGroupQueryCommand {
  /// A device's reading, adapted from [`RespondTemperature`].
  WrappedRespondTemperature(RespondTemperature),
  /// Internal notification that a queried device stopped.
  DeviceTerminated {
    /// Device that stopped.
    device_id: String,
  },
  /// Internal notification that the collection timer fired.
  CollectionTimeout,
}
