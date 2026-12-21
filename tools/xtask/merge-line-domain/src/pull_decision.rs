// SPDX-License-Identifier: Apache-2.0
//! Pure per-PR action verdict emitted by `decide_pull`.

/// Per-PR decision produced from verified snapshot evidence and normalized PR facts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PullDecision {
  /// Whether the PR is ready and eligible in the line (even if already carrying auto-merge).
  pub eligible: bool,
  /// Whether this PR should be armed with auto-merge pinned to its head SHA.
  pub should_arm: bool,
  /// Whether this PR is eligible for `update-branch` (Stage 1 only; caller caps at `UPDATE_LIMIT`).
  pub should_update_branch: bool,
  /// Whether `queue:ejected` should be added to this PR (Stage 2 only).
  pub should_label_ejected: bool,
  /// Whether `queue:ejected` should be removed from this PR (Stage 2 only).
  pub should_unlabel_ejected: bool,
  /// Whether a conflict comment should be posted for this PR head (Stage 2 only).
  pub should_comment_conflict: bool,
}

impl PullDecision {
  /// Fail-closed empty decision emitting no actions.
  pub const fn none() -> Self {
    Self {
      eligible: false,
      should_arm: false,
      should_update_branch: false,
      should_label_ejected: false,
      should_unlabel_ejected: false,
      should_comment_conflict: false,
    }
  }
}
