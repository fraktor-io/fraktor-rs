// SPDX-License-Identifier: Apache-2.0

//! Documented HOCON 1.0 duration units (`HOCON.md#duration-format`).

use crate::units::{UnitError, UnitSuffix};

/// Duration unit family recognized by HOCON (`HOCON.md#duration-format`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum DurationUnit {
  /// Nanoseconds (`ns`, `nano`, `nanos`, `nanosecond`, `nanoseconds`).
  Nanoseconds,
  /// Microseconds (`us`, `micro`, `micros`, `microsecond`, `microseconds`).
  Microseconds,
  /// Milliseconds (`ms`, `milli`, `millis`, `millisecond`, `milliseconds`, or bare number).
  Milliseconds,
  /// Seconds (`s`, `second`, `seconds`).
  Seconds,
  /// Minutes (`m`, `minute`, `minutes`).
  Minutes,
  /// Hours (`h`, `hour`, `hours`).
  Hours,
  /// Days (`d`, `day`, `days`).
  Days,
}

impl DurationUnit {
  /// Returns the exact number of nanoseconds in one unit of `self`.
  pub const fn nanos_per_unit(self) -> u128 {
    match self {
      | Self::Nanoseconds => 1,
      | Self::Microseconds => 1_000,
      | Self::Milliseconds => 1_000_000,
      | Self::Seconds => 1_000_000_000,
      | Self::Minutes => 60_000_000_000,
      | Self::Hours => 3_600_000_000_000,
      | Self::Days => 86_400_000_000_000,
    }
  }

  /// Parses a case-sensitive HOCON duration unit suffix.
  ///
  /// An empty slice defaults to [`DurationUnit::Milliseconds`]. Any uppercase ASCII byte or
  /// undocumented spelling returns [`UnitError::UnknownUnit`].
  ///
  /// # Errors
  ///
  /// Returns [`UnitError::UnknownUnit`] when `unit` is not a documented spelling.
  pub fn parse(unit: &[u8]) -> Result<Self, UnitError> {
    let has_upper = UnitSuffix::has_ascii_uppercase(unit);
    let code = UnitSuffix::classify_duration_spelling(unit);
    UnitSuffix::lookup_duration(has_upper, code)
  }
}
