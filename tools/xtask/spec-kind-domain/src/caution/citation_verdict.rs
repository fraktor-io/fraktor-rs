// SPDX-License-Identifier: Apache-2.0
/// Verdict on one approval that a `CAUTION` note cites.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum CitationVerdict {
  /// A lasting difference records it.
  Recorded,
  /// A lasting difference has the issue, but not the day.
  DayNotRecorded,
  /// Only temporary differences have the issue, and nobody approved those to stay.
  NotLasting,
  /// No difference has the issue.
  Orphan,
}
