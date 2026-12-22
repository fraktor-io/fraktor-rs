// SPDX-License-Identifier: Apache-2.0
//! Verdict of evaluating automated reviewer completion and unresolved review threads.

/// Outcome of the Draft Ready automated review and unresolved-thread gate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ReviewGateVerdict {
  /// Every configured automated reviewer reached a terminal acceptable state and 0 threads are unresolved.
  Ready,
  /// Reviewer configuration is invalid (fail-closed).
  InvalidConfig,
  /// Review thread pagination or resolution metadata is incomplete (fail-closed).
  IncompleteThreads,
  /// At least one review thread is still unresolved.
  UnresolvedThreads,
  /// At least one configured automated reviewer is still running or failed.
  ReviewerBlocking,
  /// At least one configured automated reviewer has not reported a terminal acceptable state yet.
  WaitingReviewers,
}
