// SPDX-License-Identifier: Apache-2.0

//! Place for the link of a device that may be away.

use fraktor_edge_port::{frame::EdgeFrame, EdgeLinkError, EdgeLinkPort};

/// Current link of the device. An empty slot behaves as a closed link.
///
/// At most one connection writes at a time, so the slot also holds the link that is still finishing.
#[derive(Debug)]
pub(crate) struct LinkSlot<L> {
  pub(crate) link: Option<L>,
  /// Link of a device that has ended its sending side. The transport still writes what the link has
  /// accepted.
  finishing: Option<L>,
}

impl<L: EdgeLinkPort> LinkSlot<L> {
  pub(crate) const fn empty() -> Self {
    Self { link: None, finishing: None }
  }

  /// Uses `link` from now on, and ends the writes of an earlier one.
  pub(crate) fn fill(&mut self, link: L) {
    if let Some(mut finishing) = self.finishing.take() {
      finishing.close();
    }
    self.link = Some(link);
  }

  /// Gives up the current link, but lets it write what it has accepted.
  pub(crate) fn finish(&mut self) {
    self.finishing = self.link.take();
  }
}

impl<L: EdgeLinkPort> EdgeLinkPort for LinkSlot<L> {
  fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    self.link.as_mut().map_or(Err(EdgeLinkError::Closed), |link| link.send_frame(frame))
  }

  fn try_recv_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError> {
    self.link.as_mut().map_or(Ok(None), EdgeLinkPort::try_recv_frame)
  }

  fn close(&mut self) {
    if let Some(mut link) = self.link.take() {
      link.close();
    }
  }

  fn queued_outbound_frames(&self) -> usize {
    self.link.as_ref().map_or(0, EdgeLinkPort::queued_outbound_frames)
  }
}
