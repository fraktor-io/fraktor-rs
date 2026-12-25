// SPDX-License-Identifier: Apache-2.0

//! Error variants for HOCON duration and memory-size parsing and unit arithmetic.

/// Error returned by unit lookup or exact decimal unit conversion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnitError {
  /// The unit suffix is not a documented spelling for the requested unit family.
  UnknownUnit,
  /// The numeric part is empty or does not match a valid decimal number.
  InvalidNumber,
  /// A negative value was supplied where only non-negative values are permitted.
  NegativeValue,
  /// The converted value exceeds the target integer range.
  Overflow,
}
