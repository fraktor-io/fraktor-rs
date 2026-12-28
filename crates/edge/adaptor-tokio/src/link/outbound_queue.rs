// SPDX-License-Identifier: Apache-2.0

//! Send queue of a connection.

use std::sync::Arc;

use fraktor_edge_kernel_domain::EdgeProfile;
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError,
};
use tokio::sync::{
  mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender},
  OwnedSemaphorePermit, Semaphore,
};

/// Frame with the slot that it occupies until the connection task takes it.
pub(crate) type QueuedFrame = (EdgeFrame, OwnedSemaphorePermit);

/// Bounded queue with separate slots for messages and for control frames.
///
/// A device that returns credit only for messages it has received never has credit for more messages
/// than there are slots, so its messages find a slot however many control frames wait. A device that
/// grants more finds the slots full. All frames still leave in the order of their sequence numbers.
///
/// A queue that is closed or that nobody reads any more has no room either. Only the receiving side of the link tells
/// that the connection has ended, so that the frames that arrived before it are still handled.
pub(crate) struct OutboundQueue {
  frames: UnboundedSender<QueuedFrame>,
  messages: Arc<Semaphore>,
  controls: Arc<Semaphore>,
}

impl OutboundQueue {
  /// Returns the queue and the end from which the connection task takes frames.
  pub(crate) fn new(profile: EdgeProfile) -> (Self, UnboundedReceiver<QueuedFrame>) {
    let (frames, queued) = unbounded_channel();
    let slots = |count: u16| Arc::new(Semaphore::new(count.into()));
    let queue =
      Self { frames, messages: slots(profile.initial_credits()), controls: slots(profile.max_outbound_queue()) };
    (queue, queued)
  }

  /// Refuses every further frame. The connection task can still take those in the queue.
  pub(super) fn close(&self) {
    self.messages.close();
    self.controls.close();
  }

  pub(super) fn push(&self, frame: EdgeFrame) -> Result<(), EdgeLinkError> {
    let slots = match frame.kind() {
      | EdgeFrameKind::Data => &self.messages,
      | EdgeFrameKind::Handshake
      | EdgeFrameKind::HandshakeAck
      | EdgeFrameKind::HandshakeReject
      | EdgeFrameKind::CreditGrant
      | EdgeFrameKind::Ping
      | EdgeFrameKind::Pong => &self.controls,
    };
    let slot = Arc::clone(slots).try_acquire_owned().map_err(|_| EdgeLinkError::Backpressure)?;
    self.frames.send((frame, slot)).map_err(|_| EdgeLinkError::Backpressure)
  }
}
