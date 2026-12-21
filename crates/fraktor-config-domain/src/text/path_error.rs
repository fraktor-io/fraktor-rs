// SPDX-License-Identifier: Apache-2.0

//! Error variants returned by [`crate::text::PathExpr::scan`].

/// Failure reported while scanning a HOCON path expression.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PathError {
  /// The path expression or one of its dot-separated segments is empty.
  EmptySegment,
  /// A double-quoted or triple-quoted segment reached end-of-input without a closing delimiter.
  UnclosedQuote,
  /// The path expression has more segments than the configured bound permits.
  DepthExceeded,
}
