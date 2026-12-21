// SPDX-License-Identifier: Apache-2.0
//! Aggregated status of the required checks for a PR head.
use core::fmt;

/// Outcome over the set of required status checks of `main`.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum CheckRollup {
  /// Every required check reported a passing latest outcome after the PR became ready.
  Success,
  /// No required check failed, but at least one is missing, queued, or running.
  Pending,
  /// At least one required check reported a failing latest outcome.
  Failure,
}

impl fmt::Debug for CheckRollup {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Success => f.write_str("Success"),
      | Self::Pending => f.write_str("Pending"),
      | Self::Failure => f.write_str("Failure"),
    }
  }
}
