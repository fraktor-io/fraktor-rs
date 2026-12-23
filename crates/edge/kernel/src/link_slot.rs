// SPDX-License-Identifier: Apache-2.0

//! Place for the link of a device that may be away.

use fraktor_edge_port::{frame::EdgeFrame, EdgeLinkError, EdgeLinkPort};

/// Current link of the device. An empty slot behaves as a closed link.
#[derive(Debug)]
pub(crate) struct LinkSlot<L> {
  pub(crate) link: Option<L>,
  /// Whether the link is about to be given up. It then takes no more frames, but still hands over
  /// those that have arrived.
  retiring: bool,
}

impl<L> LinkSlot<L> {
  pub(crate) const fn empty() -> Self {
    Self { link: None, retiring: false }
  }

  pub(crate) fn fill(&mut self, link: L) {
    *self = Self { link: Some(link), retiring: false };
  }

  pub(crate) const fn retire(&mut self) {
    self.retiring = true;
  }
}

impl<L: EdgeLinkPort> EdgeLinkPort for LinkSlot<L> {
  fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    if self.retiring {
      return Err(EdgeLinkError::Backpressure);
    }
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
