// SPDX-License-Identifier: Apache-2.0
//! Failure removals visible in the merge queue history of a PR.

/// The latest failure removal that the readable merge queue history supports.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueRemoval {
  /// The whole history is readable and holds no failure removal.
  None,
  /// The merge queue last removed the PR with a failure at this time.
  Failed {
    /// Unix epoch seconds of the removal.
    at: u64,
  },
  /// The readable part holds no failure removal, but older entries are cut off.
  Hidden {
    /// Unix epoch seconds of the oldest readable entry. A hidden removal is not later than this.
    before: u64,
  },
}
