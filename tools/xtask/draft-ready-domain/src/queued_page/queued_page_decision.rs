// SPDX-License-Identifier: Apache-2.0

/// Decision for one page of the queued runs of a workflow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueuedPageDecision {
  /// Count the runs of this page, which is the last one.
  Count,
  /// Count the runs of this page and read the next one.
  ReadNext,
  /// Discard this response and read a fresh one after the planned delay, in milliseconds.
  RetryAfter(u64),
  /// Stop reading and hold regular promotions, because the queue cannot be counted.
  Backpressure,
}
