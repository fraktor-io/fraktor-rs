// SPDX-License-Identifier: Apache-2.0

//! Documented HOCON 1.0 memory-size units (`HOCON.md#size-in-bytes-format`).

use crate::units::{UnitError, UnitSuffix};

/// Memory-size unit represented by base (`binary`: 1024 vs decimal: 1000) and power `0..=8`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct MemoryUnit {
  binary: bool,
  exponent: u8,
}

impl MemoryUnit {
  /// Constructs a [`MemoryUnit`] when `exponent <= 8`, returning [`UnitError::UnknownUnit`] otherwise.
  ///
  /// # Errors
  ///
  /// Returns [`UnitError::UnknownUnit`] when `exponent` is above 8.
  pub const fn new(binary: bool, exponent: u8) -> Result<Self, UnitError> {
    if exponent <= 8 {
      Ok(Self { binary, exponent })
    } else {
      Err(UnitError::UnknownUnit)
    }
  }

  /// Returns `true` when this unit uses powers of `1024`.
  pub const fn is_binary(self) -> bool {
    self.binary
  }

  /// Returns the power exponent `0..=8`.
  pub const fn exponent(self) -> u8 {
    self.exponent
  }

  /// Returns the exact number of bytes in one unit (`1024^exponent` or `1000^exponent`).
  pub fn bytes_per_unit(self) -> u128 {
    let base: u128 = if self.binary { 1024 } else { 1000 };
    let mut acc: u128 = 1;
    let mut i: u8 = 0;
    while i < self.exponent && i < 8 {
      acc *= base;
      i += 1;
    }
    acc
  }

  /// Parses a case-sensitive HOCON memory-size unit suffix (`""` defaults to bytes).
  ///
  /// # Errors
  ///
  /// Returns [`UnitError::UnknownUnit`] when `unit` is not a documented spelling.
  pub fn parse(unit: &[u8]) -> Result<Self, UnitError> {
    let (binary, exp) = UnitSuffix::classify_memory_spelling(unit);
    UnitSuffix::lookup_memory(binary, exp)
  }
}
