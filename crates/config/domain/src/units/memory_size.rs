// SPDX-License-Identifier: Apache-2.0

//! Exact `u128` memory size value object with checked narrowing to `u64`.

use crate::units::{MemoryUnit, UnitError};

/// Exact byte count (HOCON analogue: `ConfigMemorySize`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MemorySize {
  bytes: u128,
}

impl MemorySize {
  /// Creates a [`MemorySize`] from an exact `u128` byte count.
  pub const fn from_bytes(bytes: u128) -> Self {
    Self { bytes }
  }

  /// Returns the exact byte count as `u128`.
  pub const fn to_bytes(self) -> u128 {
    self.bytes
  }

  /// Narrows the byte count to `u64`, returning [`UnitError::Overflow`] above `u64::MAX`.
  ///
  /// # Errors
  ///
  /// Returns [`UnitError::Overflow`] when the byte count does not fit in `u64`.
  pub const fn to_bytes_u64(self) -> Result<u64, UnitError> {
    if self.bytes <= u64::MAX as u128 {
      Ok(self.bytes as u64)
    } else {
      Err(UnitError::Overflow)
    }
  }

  /// Returns the whole number of `unit`s contained in this size (truncated toward zero).
  pub fn to_unit(self, unit: MemoryUnit) -> u128 {
    self.bytes / unit.bytes_per_unit()
  }
}
