// SPDX-License-Identifier: Apache-2.0

//! The answer of [`crate::include::UrlRule`].

/// Whether a text is a URL that `include url()` can name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UrlVerdict {
  /// The text is no URL.
  Refused,
  /// The text is a URL.
  Accepted,
}
