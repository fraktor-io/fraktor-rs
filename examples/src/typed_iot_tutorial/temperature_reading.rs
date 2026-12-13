// SPDX-License-Identifier: Apache-2.0

//! Outcome of one device in a group temperature query.

use std::fmt;

/// What a group query collected from one device.
#[derive(Clone, Debug, PartialEq)]
pub enum TemperatureReading {
  /// The device answered with a temperature.
  Temperature(f64),
  /// The device answered but has no temperature yet.
  TemperatureNotAvailable,
  /// The device stopped before it answered.
  DeviceNotAvailable,
  /// The device did not answer before the query timed out.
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
