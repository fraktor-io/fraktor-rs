// SPDX-License-Identifier: Apache-2.0

//! End of the connection that the gateway actor holds.

#[cfg(test)]
#[path = "tokio_edge_link_test.rs"]
mod tests;

use std::sync::Arc;

use fraktor_edge_port::{frame::EdgeFrame, EdgeLinkError, EdgeLinkPort};
use tokio::sync::mpsc::{error::TryRecvError, Receiver};

use super::{LinkWaker, OutboundQueue};

/// Non-blocking link over the queues of the connection task. Dropping it ends the connection.
///
/// The link does not report `queued_outbound_frames`, because the kernel would then hold messages to
/// the limit of control frames. [`OutboundQueue`] bounds both.
pub(crate) struct TokioEdgeLink {
  outbound: Arc<OutboundQueue>,
  inbound: Receiver<EdgeFrame>,
  waker: Arc<LinkWaker>,
  turn: usize,
}

impl TokioEdgeLink {
  pub(crate) const fn new(outbound: Arc<OutboundQueue>, inbound: Receiver<EdgeFrame>, waker: Arc<LinkWaker>) -> Self {
    Self { outbound, inbound, waker, turn: 0 }
  }

  /// Starts a turn that takes at most one full inbound queue, so that a fast device cannot keep the
  /// actor from its other messages.
  pub(crate) fn start_turn(&mut self) {
    self.waker.rearm();
    self.turn = self.inbound.max_capacity();
  }
}

impl EdgeLinkPort for TokioEdgeLink {
  fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    self.outbound.push(frame.clone())
  }

  fn try_recv_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError> {
    if self.turn == 0 {
      self.waker.wake();
      return Ok(None);
    }
    self.turn -= 1;
    match self.inbound.try_recv() {
      | Ok(frame) => Ok(Some(frame)),
      | Err(TryRecvError::Empty) => Ok(None),
      | Err(TryRecvError::Disconnected) => Err(EdgeLinkError::Closed),
    }
  }

  fn close(&mut self) {
    self.inbound.close();
  }
}
