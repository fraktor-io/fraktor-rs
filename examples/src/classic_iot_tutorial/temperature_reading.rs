// SPDX-License-Identifier: Apache-2.0

//! Temperature reading variants returned by `DeviceGroupQuery`.

use std::fmt;

/// Reading recorded for a single device during a group temperature query.
#[derive(Clone, Debug, PartialEq)]
pub enum TemperatureReading {
  /// The device reported a recorded temperature.
  Temperature(f64),
  /// The device responded, but no temperature has been recorded yet.
  TemperatureNotAvailable,
  /// The device terminated before answering the query.
  DeviceNotAvailable,
  /// The device did not answer before the collection timeout expired.
  DeviceTimedOut,
}

impl fmt::Display for TemperatureReading {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Temperature(value) => write!(f, "Temperature({value:.1})"),
      | Self::TemperatureNotAvailable => f.write_str("TemperatureNotAvailable"),
      | Self::DeviceNotAvailable => f.write_str("DeviceNotAvailable"),
      | Self::DeviceTimedOut => f.write_str("DeviceTimedOut"),
    }
  }
}
