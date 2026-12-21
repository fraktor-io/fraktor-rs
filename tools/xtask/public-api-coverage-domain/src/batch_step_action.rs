// SPDX-License-Identifier: Apache-2.0

/// Deduplication decision for scheduling a replay registration in the batched `trace-read` pass.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BatchStepAction {
  /// Schedule the replay path for evaluation in the single `trace-read` pass.
  Enqueue,
  /// Reuse the outcome already scheduled for this replay path.
  ReuseCached,
}
