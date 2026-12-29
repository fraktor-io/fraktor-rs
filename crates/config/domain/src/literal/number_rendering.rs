// SPDX-License-Identifier: Apache-2.0

//! Numeric spellings that preserve the value when a configuration is parsed again.

/// How to render a double when its original spelling is not needed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NumberRendering {
  /// Use a positive exponent overflow instead of the word `Infinity`.
  PositiveInfinity,
  /// Use a negative number whose magnitude overflows instead of the word `-Infinity`.
  NegativeInfinity,
  /// Write 2^63 exactly. Converting it to a signed integer would saturate at `i64::MAX`.
  TwoTo63,
  /// Use the number's ordinary display format.
  Display,
}

impl NumberRendering {
  /// Selects a spelling from IEEE 754 binary64 bits. NaNs fall through to `Display`,
  /// although configuration values exclude them.
  pub fn from_bits(bits: u64) -> Self {
    match bits {
      | 0x7ff0_0000_0000_0000 => Self::PositiveInfinity,
      | 0xfff0_0000_0000_0000 => Self::NegativeInfinity,
      | 0x43e0_0000_0000_0000 => Self::TwoTo63,
      | _ => Self::Display,
    }
  }
}
