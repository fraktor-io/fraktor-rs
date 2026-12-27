// SPDX-License-Identifier: Apache-2.0

//! Double-precision number of a configuration, which is never NaN.

use alloc::{
  boxed::Box,
  format,
  string::{String, ToString},
};
use core::fmt::{Display, Formatter, Result as FmtResult};

/// IEEE 754 double-precision floating-point number that is not NaN.
///
/// A number beyond the range of `f64`, such as `1e400`, is infinite. Two numbers are equal when their values
/// are, whatever text they were read from.
#[derive(Debug, Clone)]
pub struct NonNanF64 {
  value: f64,
  source_text: Option<Box<str>>,
}

impl NonNanF64 {
  /// Creates a `NonNanF64` from `value`, returning `None` for NaN.
  pub fn new(value: f64) -> Option<Self> {
    (!value.is_nan()).then_some(Self { value, source_text: None })
  }

  /// Creates the number that `text` stands for in a document.
  pub(crate) fn with_source_text(value: f64, text: &str) -> Option<Self> {
    Self::new(value).map(|number| Self { source_text: Some(Box::from(text)), ..number })
  }

  /// Returns the number as the document wrote it, such as `1.50`, when it was read from one.
  pub fn source_text(&self) -> Option<&str> {
    self.source_text.as_deref()
  }

  /// Returns the underlying `f64` value.
  pub fn get(&self) -> f64 {
    self.value
  }

  /// Formats the value as `ConfigRenderOptions.concise` does: a whole number that fits in 64 bits as an
  /// integer, and any other one in the form that the Javadoc of `Double.toString` describes.
  fn format_concise(&self) -> String {
    let value = self.value;
    if value.is_infinite() {
      return if value > 0.0 { "Infinity" } else { "-Infinity" }.to_string();
    }
    let whole = value as i64;
    if whole as f64 == value {
      return whole.to_string();
    }
    if (1e-3..1e7).contains(&value.abs()) {
      return value.to_string();
    }
    let shortest = format!("{value:e}");
    // At least one digit follows the dot. It is the one that brings the text closest to the value.
    let text = if shortest.contains('.') { shortest } else { format!("{value:.1e}") };
    text.replace('e', "E")
  }
}

impl PartialEq for NonNanF64 {
  fn eq(&self, other: &Self) -> bool {
    self.value == other.value
  }
}

impl Eq for NonNanF64 {}

impl Display for NonNanF64 {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(&self.format_concise())
  }
}
