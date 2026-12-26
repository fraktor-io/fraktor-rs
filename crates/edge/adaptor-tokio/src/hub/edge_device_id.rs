// SPDX-License-Identifier: Apache-2.0

//! Authenticated identifier of an edge device managed by [`super::TokioEdgeHub`].

use std::fmt;

/// Non-empty identifier that maps an authenticated edge device to its proxy actor.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct EdgeDeviceId(String);

impl EdgeDeviceId {
  /// Creates a device identifier from `value`, returning `None` if `value` is empty.
  #[must_use]
  pub fn new(value: impl Into<String>) -> Option<Self> {
    let value = value.into();
    if value.is_empty() {
      None
    } else {
      Some(Self(value))
    }
  }

  /// Returns the identifier as a string slice.
  #[must_use]
  pub fn as_str(&self) -> &str {
    &self.0
  }
}

impl fmt::Display for EdgeDeviceId {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.write_str(&self.0)
  }
}
