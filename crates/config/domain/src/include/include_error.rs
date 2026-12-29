// SPDX-License-Identifier: Apache-2.0

//! Error variants returned by [`crate::include::IncludeBudget`].

/// Failure reported when an include would pass a limit, or when no include is open.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncludeError {
  /// Include depth is already at the configured maximum.
  DepthExceeded,
  /// `leave` was called when no included document was open.
  DepthUnderflow,
  /// The included bytes would exceed the configured maximum.
  BytesExceeded,
}
