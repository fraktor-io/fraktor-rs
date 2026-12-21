// SPDX-License-Identifier: Apache-2.0
//! GitHub `mergeable` judgment for a PR head.
use core::fmt;

/// GitHub mergeability state.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum MergeableState {
  /// GitHub computed that the PR merges cleanly into `main`.
  Mergeable,
  /// GitHub reported merge conflicts with `main`.
  Conflicting,
  /// GitHub has not computed mergeability yet or returned an unrecognized value.
  Unknown,
}

impl fmt::Debug for MergeableState {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Mergeable => f.write_str("Mergeable"),
      | Self::Conflicting => f.write_str("Conflicting"),
      | Self::Unknown => f.write_str("Unknown"),
    }
  }
}
