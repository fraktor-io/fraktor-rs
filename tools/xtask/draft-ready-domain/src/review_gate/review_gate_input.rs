// SPDX-License-Identifier: Apache-2.0
//! Pure inputs for the Draft Ready automated review and unresolved-thread gate.

/// Normalized reviewer and review-thread counts for a candidate Draft PR.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ReviewGateInput {
  /// Whether the configured required-reviewer list parsed cleanly (fail-closed on invalid syntax).
  pub config_valid: bool,
  /// Number of configured automated reviewers that must reach a terminal acceptable state.
  pub required_reviewers: u32,
  /// Number of configured automated reviewers that have reached `Success`, `Neutral`, or `Skipped`.
  pub completed_reviewers: u32,
  /// Number of configured automated reviewers in a blocking (`Pending` or `Failed`) state.
  pub blocking_reviewers: u32,
  /// Whether `reviewThreads` pagination completed with valid boolean `isResolved` on every thread.
  pub threads_complete: bool,
  /// Number of unresolved review threads on the PR.
  pub unresolved_threads: u32,
}
