// SPDX-License-Identifier: Apache-2.0
//! Automated reviewer check state observed on a PR head.

/// Normalized state of a single automated reviewer on the current PR head.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReviewerCheckState {
  /// Reviewer has not reported any check or status on this head yet.
  Absent,
  /// Reviewer check or status is queued or in progress.
  Pending,
  /// Reviewer completed cleanly (`SUCCESS`).
  Success,
  /// Reviewer reached a terminal neutral state (for example, rate-limited `NEUTRAL`).
  Neutral,
  /// Reviewer explicitly skipped the head (`SKIPPED`).
  Skipped,
  /// Reviewer failed, timed out, was cancelled, required action, or reported conflicting states.
  Failed,
}
