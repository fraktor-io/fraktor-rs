// SPDX-License-Identifier: Apache-2.0

//! Error variants returned by [`crate::text::NestingBudget`].

/// Failure reported when a parser resource budget limit is reached or depth underflows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BudgetError {
  /// Nesting depth is already at or above the configured maximum.
  DepthExceeded,
  /// `leave` was called when nesting depth was already zero.
  DepthUnderflow,
  /// Document byte consumption would exceed the configured maximum.
  BytesExceeded,
  /// Token consumption would exceed the configured maximum.
  TokensExceeded,
}
