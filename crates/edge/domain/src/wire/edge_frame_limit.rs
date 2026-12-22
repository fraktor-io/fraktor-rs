// SPDX-License-Identifier: Apache-2.0

//! Limit on the payload of one frame.

use super::EdgePayloadProgress;

/// Largest payload that a receiver buffers for one frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeFrameLimit {
  max_payload_bytes: u16,
}

impl EdgeFrameLimit {
  /// Creates the limit from the largest payload size in bytes.
  #[must_use]
  pub const fn new(max_payload_bytes: u16) -> Self {
    Self { max_payload_bytes }
  }

  /// Decides whether a frame that announces `announced` payload bytes can be taken when `arrived`
  /// bytes follow its header.
  ///
  /// An oversized frame is refused from its header alone. A receiver therefore never waits for, or
  /// buffers, more than one payload of the permitted size.
  #[must_use]
  pub const fn progress(self, announced: u16, arrived: usize) -> EdgePayloadProgress {
    if announced > self.max_payload_bytes {
      EdgePayloadProgress::TooLarge
    } else if arrived < announced as usize {
      EdgePayloadProgress::Incomplete
    } else {
      EdgePayloadProgress::Complete
    }
  }
}
