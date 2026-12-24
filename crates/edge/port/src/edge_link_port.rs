// SPDX-License-Identifier: Apache-2.0

//! Transport link port trait driven by the sans-IO edge kernel.

use crate::{frame::EdgeFrame, EdgeLinkError};

/// Bidirectional edge transport link that never blocks.
///
/// A link that is dropped without [`Self::close`] aborts its connection, because its host has stopped.
/// If the device has ended its sending side by then, the transport writes what the link has accepted and
/// closes the connection instead.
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
  ///
  /// The link then refuses frames with [`EdgeLinkError::Backpressure`] and takes no more from the
  /// transport, but [`Self::try_recv_frame`] still hands over every complete frame that the link had
  /// received. Frames that the transport has not written may be lost.
  fn close(&mut self);

  /// Returns the number of outbound frames currently buffered in this link, if queued.
  fn queued_outbound_frames(&self) -> usize {
    0
  }
}
