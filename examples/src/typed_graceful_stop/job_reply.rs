// SPDX-License-Identifier: Apache-2.0

//! Reply returned by the typed graceful-stop coordinator when rejecting late work.

/// Reply sent to callers whose jobs arrive after shutdown has started.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JobReply {
  /// The coordinator is shutting down and cannot accept new jobs.
  ServiceUnavailable,
}

impl JobReply {
  /// Returns the human-readable rejection text matching the classic example.
  #[must_use]
  pub const fn as_str(self) -> &'static str {
    match self {
      | Self::ServiceUnavailable => "service unavailable, shutting down",
    }
  }
}
