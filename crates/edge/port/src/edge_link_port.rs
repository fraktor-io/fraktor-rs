// SPDX-License-Identifier: Apache-2.0

//! Transport link port trait driven by the sans-IO edge kernel.

use crate::{frame::EdgeFrame, EdgeLinkError};

/// Bidirectional edge transport link that never blocks.
pub trait EdgeLinkPort {
  /// Sends a single framed message over the link.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError`] when the link cannot accept or transmit the frame.
  fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError>;

  /// Takes the next received frame, or `None` when no complete frame has arrived yet.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError`] when the link is closed, fails, or received bytes that do not form a
  /// frame.
  fn try_recv_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError>;

  /// Closes the underlying transport link.
  fn close(&mut self);

  /// Returns the number of outbound frames currently buffered in this link, if queued.
  fn queued_outbound_frames(&self) -> usize {
    0
  }
}
