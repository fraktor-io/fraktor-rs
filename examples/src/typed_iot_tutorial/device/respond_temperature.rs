// SPDX-License-Identifier: Apache-2.0

//! Reply to [`super::DeviceCommand::ReadTemperature`].

/// Last temperature a device recorded, if any.
#[derive(Clone, Debug, PartialEq)]
pub struct RespondTemperature {
  /// Correlation id of the request.
  pub request_id: u64,
  /// Device that answered.
  pub device_id: String,
  /// Last recorded temperature, or `None` before the first recording.
  pub value: Option<f64>,
}
