// SPDX-License-Identifier: Apache-2.0

/// Decision for one queued-runs response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueuedPageDecision {
  /// Validate and count the runs in this response.
  Count,
  /// Discard this response and read a fresh one after the planned delay, in milliseconds.
  RetryAfter(u64),
  /// Return the incomplete page error.
  Stop,
}
