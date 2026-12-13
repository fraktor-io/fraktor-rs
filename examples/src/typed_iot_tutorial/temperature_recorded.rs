// SPDX-License-Identifier: Apache-2.0

//! Acknowledgement of [`super::DeviceCommand::RecordTemperature`].

/// Acknowledges that a device recorded a temperature.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TemperatureRecorded {
  /// Correlation id of the request.
  pub request_id: u64,
}
