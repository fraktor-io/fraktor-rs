// SPDX-License-Identifier: Apache-2.0

/// Pure write-plan verdict for an issue reconciliation step.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum WriteDecision {
  /// Skip because the issue is closed.
  SkipClosed,
  /// Skip because the GitHub `/issues` item is a pull request.
  SkipPullRequest,
  /// Skip because all computed labels are already present (case-insensitively).
  NoMissingLabels,
  /// Apply the computed missing labels while preserving existing labels.
  AddLabels,
}
