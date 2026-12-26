// SPDX-License-Identifier: Apache-2.0

//! End of the connection that the gateway actor holds.

#[cfg(test)]
#[path = "tokio_edge_link_test.rs"]
mod tests;

use std::sync::Arc;

use fraktor_edge_port::{frame::EdgeFrame, EdgeLinkError, EdgeLinkPort};
use tokio::sync::{
  mpsc::{error::TryRecvError, Receiver},
  oneshot,
};

use super::{LinkWaker, OutboundQueue};

/// Non-blocking link over the queues of the connection task. Closing it ends the connection, and
/// dropping it before that resets the connection.
///
/// Once the device has ended its sending side, the connection goes on until the frames in the send
/// queue have been written, or until the link is closed. Dropping the link then changes nothing. A
/// WebSocket device that has closed gets no further frames, so its connection does not wait for them.
///
/// The link does not report `queued_outbound_frames`, because the kernel would then hold messages to
/// the limit of control frames. [`OutboundQueue`] bounds both.
pub(crate) struct TokioEdgeLink {
  /// Taken away at the end, so that the connection task sees the last frame.
  outbound: Option<Arc<OutboundQueue>>,
  inbound: Receiver<EdgeFrame>,
  /// Tells the connection task that the link has been closed, or by its drop that the actor has gone.
  closed: Option<oneshot::Sender<()>>,
  waker: Arc<LinkWaker>,
  turn: usize,
}

impl TokioEdgeLink {
  pub(crate) const fn new(
    outbound: Arc<OutboundQueue>,
    inbound: Receiver<EdgeFrame>,
    closed: oneshot::Sender<()>,
    waker: Arc<LinkWaker>,
  ) -> Self {
    Self { outbound: Some(outbound), inbound, closed: Some(closed), waker, turn: 0 }
  }

  /// Returns the wake-up of this link, which no other link shares.
  pub(crate) fn waker(&self) -> Arc<LinkWaker> {
    Arc::clone(&self.waker)
  }

  /// Tells whether `waker` belongs to this link.
  pub(crate) fn is_woken_by(&self, waker: &Arc<LinkWaker>) -> bool {
    Arc::ptr_eq(&self.waker, waker)
  }

  /// Starts a turn that takes only the frames that have arrived. The device cannot have sent them in
  /// answer to a message that leaves during the turn, and a fast device cannot keep the actor from its
  /// other messages.
  pub(crate) fn start_turn(&mut self) {
    // A frame that arrives after this wakes the actor again, whether the turn takes it or not.
    self.waker.rearm();
    self.turn = self.inbound.len();
  }

  fn end_connection(&mut self) -> EdgeLinkError {
    self.outbound = None;
    EdgeLinkError::Closed
  }
}

impl EdgeLinkPort for TokioEdgeLink {
  fn send_frame(&mut self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    self.outbound.as_ref().map_or(Err(EdgeLinkError::Backpressure), |queue| queue.push(frame.clone()))
  }

  fn try_recv_frame(&mut self) -> Result<Option<EdgeFrame>, EdgeLinkError> {
    if self.turn == 0 {
      // Nothing arrives after the end, so the end must be looked at first.
      let ended = self.inbound.is_closed();
      if !self.inbound.is_empty() {
        self.waker.wake();
      } else if ended {
        return Err(self.end_connection());
      }
      return Ok(None);
    }
    self.turn -= 1;
    match self.inbound.try_recv() {
      | Ok(frame) => Ok(Some(frame)),
      | Err(TryRecvError::Empty) => Ok(None),
      | Err(TryRecvError::Disconnected) => Err(self.end_connection()),
    }
  }

  fn close(&mut self) {
    self.inbound.close();
    self.outbound = None;
    // The task is gone if the connection has already ended.
    self.closed.take().map_or(Ok(()), |closed| closed.send(())).unwrap_or_default();
    // Nothing more arrives, so what is left is bounded and needs no further turn.
    self.turn = self.inbound.max_capacity();
  }
}
