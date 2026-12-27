// SPDX-License-Identifier: Apache-2.0

//! Messages exchanged with classic IoT `Device` actors.

/// Commands and replies handled by a classic IoT `Device` actor.
#[derive(Clone, Debug, PartialEq)]
pub enum DeviceMessage {
  /// Stores a new temperature reading and replies with [`Self::TemperatureRecorded`].
  RecordTemperature {
    /// Identifier that matches a reply to its request.
    request_id: u64,
    /// Temperature of the reading.
    value: f64,
  },
  /// Confirms that a temperature reading was recorded.
  TemperatureRecorded {
    /// Identifier that matches a reply to its request.
    request_id: u64,
  },
  /// Requests the latest stored temperature reading.
  ReadTemperature {
    /// Identifier that matches a reply to its request.
    request_id: u64,
  },
  /// Reports the latest stored temperature reading (or `None` when unset).
  RespondTemperature {
    /// Identifier that matches a reply to its request.
    request_id: u64,
    /// Latest reading, or `None` when no reading was recorded.
    value: Option<f64>,
  },
  /// Stops the device actor cleanly.
  Passivate,
}
