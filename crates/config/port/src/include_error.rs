// SPDX-License-Identifier: Apache-2.0

//! Failures to read an included document.

use alloc::string::String;
use core::{
  error::Error,
  fmt::{Display, Formatter, Result as FmtResult},
};

/// Reason why an [`IncludeResolver`](crate::IncludeResolver) cannot tell what the target holds.
///
/// A target that does not exist is no failure.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncludeError {
  reason: String,
}

impl IncludeError {
  /// Creates an error with the reason why the read failed.
  pub fn new(reason: impl Into<String>) -> Self {
    Self { reason: reason.into() }
  }

  /// Returns why the read failed.
  pub fn reason(&self) -> &str {
    &self.reason
  }
}

impl Display for IncludeError {
  fn fmt(&self, f: &mut Formatter<'_>) -> FmtResult {
    f.write_str(&self.reason)
  }
}

impl Error for IncludeError {}
