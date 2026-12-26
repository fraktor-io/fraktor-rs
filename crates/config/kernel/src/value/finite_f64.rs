// SPDX-License-Identifier: Apache-2.0

//! Finite IEEE 754 double-precision floating-point wrapper preventing NaN and infinities.

use alloc::{
  boxed::Box,
  string::{String, ToString},
};
use core::fmt::{Display, Formatter, Result as FmtResult};

/// Finite IEEE 754 double-precision floating-point number (never NaN or infinite).
///
/// Two numbers are equal when their values are, whatever text they were read from.
#[derive(Debug, Clone)]
pub struct FiniteF64 {
  value: f64,
  source_text: Option<Box<str>>,
}

impl FiniteF64 {
  /// Creates a `FiniteF64` from `value`, returning `None` for NaN or infinities.
  pub fn new(value: f64) -> Option<Self> {
    value.is_finite().then_some(Self { value, source_text: None })
  }

  /// Creates the number that `text` stands for in a document.
  pub(crate) fn with_source_text(value: f64, text: &str) -> Option<Self> {
    Self::new(value).map(|number| Self { source_text: Some(Box::from(text)), ..number })
  }

  /// Returns the number as the document wrote it, such as `1.50`, when it was read from one.
  pub fn source_text(&self) -> Option<&str> {
    self.source_text.as_deref()
  }

  /// Returns the underlying finite `f64` value.
  pub fn get(&self) -> f64 {
    self.value
  }

  /// Formats this finite number as an RFC 8259 JSON decimal literal.
  pub(crate) fn format_json(&self) -> String {
    if self.value == 0.0 {
      return if self.value.is_sign_negative() { "-0.0" } else { "0.0" }.to_string();
    }
    let mut s = self.value.to_string();
    if !s.contains(['.', 'e', 'E']) {
      s.push_str(".0");
    }
    s
  }
}

impl PartialEq for FiniteF64 {
  fn eq(&self, other: &Self) -> bool {
    self.value == other.value
  }
}

impl Eq for FiniteF64 {}

impl Display for FiniteF64 {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(&self.format_json())
  }
}
