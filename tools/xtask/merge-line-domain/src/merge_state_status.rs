// SPDX-License-Identifier: Apache-2.0
//! GitHub `mergeStateStatus` classification for merge-line readiness.
use core::fmt;

/// GitHub merge state status.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum MergeStateStatus {
  /// Ready to merge cleanly.
  Clean,
  /// Required checks pass; non-required checks may be unstable.
  Unstable,
  /// Ready with repository hooks.
  HasHooks,
  /// Blocked by branch protection, required reviews, or another policy.
  Blocked,
  /// Merge conflict prevents clean merge.
  Dirty,
  /// Behind base branch where strict branch protection blocks merge.
  Behind,
  /// Unrecognized or still computing; fails closed.
  Unknown,
}

impl MergeStateStatus {
  /// Whether GitHub reports this merge state as ready for arming auto-merge.
  pub const fn is_ready(self) -> bool {
    matches!(self, Self::Clean | Self::Unstable | Self::HasHooks)
  }
}

impl fmt::Debug for MergeStateStatus {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Clean => f.write_str("Clean"),
      | Self::Unstable => f.write_str("Unstable"),
      | Self::HasHooks => f.write_str("HasHooks"),
      | Self::Blocked => f.write_str("Blocked"),
      | Self::Dirty => f.write_str("Dirty"),
      | Self::Behind => f.write_str("Behind"),
      | Self::Unknown => f.write_str("Unknown"),
    }
  }
}
