// SPDX-License-Identifier: Apache-2.0

use std::{fmt, ops::Deref};

/// Non-empty actionable remediation guidance attached to every violation.
///
/// The inner string is private so callers cannot construct an empty or
/// whitespace-only remediation value.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Remediation(String);

impl Remediation {
  /// Creates remediation guidance if `text` contains non-whitespace characters.
  pub fn new(text: impl Into<String>) -> Option<Self> {
    let text = text.into();
    if text.trim().is_empty() { None } else { Some(Self(text)) }
  }

  /// Creates remediation guidance from a non-empty string, panicking if empty.
  pub fn from_non_empty(text: impl Into<String>) -> Self {
    Self::new(text).expect("remediation guidance must be non-empty")
  }

  /// Returns the guidance text as a string slice.
  pub fn as_str(&self) -> &str {
    &self.0
  }
}

impl AsRef<str> for Remediation {
  fn as_ref(&self) -> &str {
    self.as_str()
  }
}

impl Deref for Remediation {
  type Target = str;

  fn deref(&self) -> &Self::Target {
    self.as_str()
  }
}

impl fmt::Display for Remediation {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(&self.0)
  }
}
