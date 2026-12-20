// SPDX-License-Identifier: Apache-2.0

//! Error recorded as the cause of a rejected non-ASCII message in the typed logging example.

use core::{error::Error, fmt};

/// The input that the ASCII validator rejected.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NonAsciiInput {
  input: String,
}

impl NonAsciiInput {
  /// Creates the error for `input`.
  #[must_use]
  pub fn new(input: impl Into<String>) -> Self {
    Self { input: input.into() }
  }
}

impl fmt::Display for NonAsciiInput {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "expecting ascii input, got [{}]", self.input)
  }
}

impl Error for NonAsciiInput {}
