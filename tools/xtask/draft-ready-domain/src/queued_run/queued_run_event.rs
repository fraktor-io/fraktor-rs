// SPDX-License-Identifier: Apache-2.0

/// The event that started a queued run, as far as counting it needs to know.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueuedRunEvent {
  /// The run checks a merge group of the merge queue.
  MergeGroup,
  /// Any other event, including one that is missing or unknown.
  Other,
}
