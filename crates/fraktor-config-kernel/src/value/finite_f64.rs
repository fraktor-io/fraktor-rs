// SPDX-License-Identifier: Apache-2.0

//! Finite IEEE 754 double-precision floating-point wrapper preventing NaN and infinities.

use alloc::string::{String, ToString};
use core::fmt::{Display, Formatter, Result as FmtResult};

/// Finite IEEE 754 double-precision floating-point number (never NaN or infinite).
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct FiniteF64(f64);

impl FiniteF64 {
  /// Creates a `FiniteF64` from `value`, returning `None` for NaN or infinities.
  pub fn new(value: f64) -> Option<Self> {
    value.is_finite().then_some(Self(value))
  }

  /// Returns the underlying finite `f64` value.
  pub fn get(self) -> f64 {
    self.0
  }

  /// Formats this finite number as an RFC 8259 JSON decimal literal.
  pub(crate) fn format_json(self) -> String {
    if self.0 == 0.0 {
      return if self.0.is_sign_negative() { "-0.0" } else { "0.0" }.to_string();
    }
    let mut s = self.0.to_string();
    if !s.contains(['.', 'e', 'E']) {
      s.push_str(".0");
    }
    s
  }
}

impl Eq for FiniteF64 {}

impl Display for FiniteF64 {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(&self.format_json())
  }
}
