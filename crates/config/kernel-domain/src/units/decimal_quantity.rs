// SPDX-License-Identifier: Apache-2.0

//! Exact decimal quantity arithmetic with truncation toward zero and zero floating point.

use crate::units::{DurationUnit, UnitError};

/// Exact base-10 quantity `(-1)^negative * mantissa / 10^scale`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DecimalQuantity {
  negative: bool,
  mantissa: u128,
  scale: u8,
}

impl DecimalQuantity {
  /// Constructs a [`DecimalQuantity`] from its sign, unsigned mantissa, and decimal scale.
  pub const fn new(negative: bool, mantissa: u128, scale: u8) -> Self {
    Self { negative, mantissa, scale }
  }

  /// Returns `true` when the sign flag is negative.
  pub const fn is_negative(self) -> bool {
    self.negative
  }

  /// Scales the unsigned magnitude by `multiplier`, truncating toward zero to `u128`.
  ///
  /// Returns [`UnitError::Overflow`] if and only if `floor(mantissa * multiplier / 10^scale) > u128::MAX`.
  ///
  /// # Errors
  ///
  /// Returns [`UnitError::Overflow`] when the scaled value does not fit in `u128`.
  pub fn to_scaled_u128(self, multiplier: u128) -> Result<u128, UnitError> {
    if self.mantissa == 0 || multiplier == 0 {
      return Ok(0);
    }
    let pow2_64: u128 = 18_446_744_073_709_551_616;
    let a_lo = self.mantissa % pow2_64;
    let a_hi = self.mantissa / pow2_64;
    let b_lo = multiplier % pow2_64;
    let b_hi = multiplier / pow2_64;
    let p0 = a_lo * b_lo;
    let p1 = a_lo * b_hi;
    let p2 = a_hi * b_lo;
    let p3 = a_hi * b_hi;
    let mid = (p0 / pow2_64) + (p1 % pow2_64) + (p2 % pow2_64);
    let mut lo = (p0 % pow2_64) + (mid % pow2_64) * pow2_64;
    let mut hi = p3 + (p1 / pow2_64) + (p2 / pow2_64) + (mid / pow2_64);
    let mut rem_scale = self.scale;
    while rem_scale > 0 {
      let q_hi = hi / 10;
      let r_hi = hi % 10;
      let q_lo = lo / 10;
      let r_lo = lo % 10;
      let carry = (r_hi * 6 + r_lo) / 10;
      lo = r_hi * 34_028_236_692_093_846_346_337_460_743_176_821_145 + q_lo + carry;
      hi = q_hi;
      rem_scale -= 1;
    }
    if hi == 0 {
      Ok(lo)
    } else {
      Err(UnitError::Overflow)
    }
  }

  /// Converts a non-negative duration quantity to exact nanoseconds (truncated toward zero).
  ///
  /// Rejects negative quantities with [`UnitError::NegativeValue`] (design OD-10).
  ///
  /// # Errors
  ///
  /// Returns [`UnitError::NegativeValue`] for a negative quantity and [`UnitError::Overflow`] when
  /// the nanoseconds do not fit in `u128`.
  pub fn to_unsigned_duration_nanos(self, unit: DurationUnit) -> Result<u128, UnitError> {
    if self.negative {
      return Err(UnitError::NegativeValue);
    }
    self.to_scaled_u128(unit.nanos_per_unit())
  }
}
