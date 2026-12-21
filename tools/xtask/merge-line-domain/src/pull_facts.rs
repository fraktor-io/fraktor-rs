// SPDX-License-Identifier: Apache-2.0
//! Pure facts of a single open, non-draft, same-repository PR targeting `main`.
use crate::{CheckRollup, MergeStateStatus, MergeableState, Stage};

/// Normalized PR state passed into the pure merge-line decision function.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PullFacts {
  /// Operating stage (`Serial` = 1, `Parallel` = 2).
  pub stage: Stage,
  /// Required checks outcome after the PR's latest `ready_for_review` event.
  pub checks: CheckRollup,
  /// Count of unresolved review threads across all pages.
  pub unresolved_threads: u32,
  /// GitHub `mergeable` classification.
  pub mergeable: MergeableState,
  /// GitHub `mergeStateStatus` classification.
  pub merge_state: MergeStateStatus,
  /// Whether the PR carries the `merge-hold` label.
  pub hold_label: bool,
  /// Whether the PR head already contains `main` (used only in Stage 1).
  pub contains_main: bool,
  /// Whether the PR already carries an active `autoMergeRequest`.
  pub auto_merge: bool,
  /// Whether this PR is currently in the merge queue.
  pub in_queue: bool,
  /// Whether any PR (in line or outside, e.g. fork/draft) is currently in the merge queue.
  pub any_in_queue: bool,
  /// Whether the current head was removed from the merge queue with a failure.
  pub ejected_head: bool,
  /// Whether the PR currently carries the `queue:ejected` label.
  pub ejected_label: bool,
  /// Whether the current conflicting head already has a merge-line conflict comment.
  pub conflict_noted: bool,
  /// Whether the review gate currently blocks arming (`ReviewGateVerdict::Wait`).
  pub review_waiting: bool,
}
