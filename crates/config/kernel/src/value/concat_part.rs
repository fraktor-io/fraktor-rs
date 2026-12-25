// SPDX-License-Identifier: Apache-2.0

//! One operand of an unresolved HOCON value concatenation.

use alloc::string::String;

use crate::value::ConfigValue;

/// Value of an unresolved concatenation together with the unquoted whitespace written before it.
///
/// The gap is kept apart from quoted strings because `HOCON.md` ignores unquoted whitespace between
/// lists or objects, while quoted whitespace there is an error.
#[derive(Debug, Clone, PartialEq)]
pub struct ConcatPart {
  gap: String,
  value: ConfigValue,
}

impl ConcatPart {
  pub(crate) fn new(gap: String, value: ConfigValue) -> Self {
    Self { gap, value }
  }

  /// Returns the unquoted whitespace between the previous part and this one.
  pub fn gap(&self) -> &str {
    &self.gap
  }

  /// Returns the value of this part.
  pub fn value(&self) -> &ConfigValue {
    &self.value
  }
}
