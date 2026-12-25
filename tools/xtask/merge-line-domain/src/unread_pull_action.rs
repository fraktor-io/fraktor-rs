// SPDX-License-Identifier: Apache-2.0
//! Pass-level disposition when a single pull request cannot be read completely (#2289).

/// Pass-level disposition when one pull request fails to read completely.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UnreadPullAction {
  /// Stop the pass immediately without writing to any pull request.
  StopPass,
  /// Leave the unreadable pull request out of `pulls` and continue the pass with the remaining
  /// readable pull requests.
  LeaveOut {
    /// Whether the unread pull request was reported as in the merge queue in the open-PR listing
    /// and must remain counted in `queued_outside`.
    count_as_queued: bool,
  },
}
