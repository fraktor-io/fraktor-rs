// SPDX-License-Identifier: Apache-2.0

//! The answer of [`crate::include::UrlRule`].

/// Whether a text is a URL that `include url()` can name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UrlVerdict {
  /// The text is no URL.
  Refused,
  /// The text is a URL.
  Accepted,
  /// The text is a URL if the bytes `start..end` are an IPv6 address, which stood in brackets.
  AcceptedIfIpv6 {
    /// Index of the first byte of the address.
    start: usize,
    /// Index after the last byte of the address, without a zone.
    end: usize,
  },
}
