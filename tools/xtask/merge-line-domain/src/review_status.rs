// SPDX-License-Identifier: Apache-2.0
//! Automated review bot status for the current PR head.
use core::fmt;

/// Observed CodeRabbit state on the current PR head.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum ReviewStatus {
  /// CodeRabbit has neither reviewed nor reported a check/status on this head yet.
  Absent,
  /// CodeRabbit check or status is queued or in progress.
  Pending,
  /// CodeRabbit reported an error or non-skip failure.
  Failure,
  /// CodeRabbit completed a review or explicitly skipped / rate-limited on this head.
  Success,
}

impl fmt::Debug for ReviewStatus {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::Absent => f.write_str("Absent"),
      | Self::Pending => f.write_str("Pending"),
      | Self::Failure => f.write_str("Failure"),
      | Self::Success => f.write_str("Success"),
    }
  }
}
