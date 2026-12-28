// SPDX-License-Identifier: Apache-2.0

//! Error variants returned by [`crate::resolve::ExpansionBudget`].

/// Failure reported when substitution expansion exceeds its configured bounds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExpansionError {
  /// Resolved byte count would exceed the configured maximum.
  BytesExceeded,
  /// Resolution step count would exceed the configured maximum.
  StepsExceeded,
  /// The budget was already exhausted by a prior limit violation.
  Exhausted,
}
