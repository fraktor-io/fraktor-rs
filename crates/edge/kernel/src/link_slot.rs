// SPDX-License-Identifier: Apache-2.0

//! Place for the link of a device that may be away.

use fraktor_edge_port::{frame::EdgeFrame, EdgeLinkError, EdgeLinkPort};

/// Current link of the device. An empty slot behaves as a closed link.
#[derive(Debug)]
pub(crate) struct LinkSlot<L>(pub(crate) Option<L>);

impl<L: EdgeLinkPort> EdgeLinkPort for LinkSlot<L> {
  fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    self.0.as_mut().map_or(Err(EdgeLinkError::Closed), |link| link.send_frame(frame))
  }

  fn try_recv_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError> {
    self.0.as_mut().map_or(Ok(None), EdgeLinkPort::try_recv_frame)
  }

  fn close(&mut self) {
    if let Some(mut link) = self.0.take() {
      link.close();
    }
  }

  fn queued_outbound_frames(&self) -> usize {
    self.0.as_ref().map_or(0, EdgeLinkPort::queued_outbound_frames)
  }
}
