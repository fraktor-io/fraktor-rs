// SPDX-License-Identifier: Apache-2.0

//! Gateway end of an edge session.

use alloc::vec::Vec;

use fraktor_edge_kernel_domain::{
  offline::EdgeOfflinePolicy,
  session::{EdgeSessionError, EdgeSessionEvent, EdgeSessionState, EdgeSessionTransition},
  EdgeCreditBudget, EdgeProfile,
};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError, EdgeLinkPort,
};

use crate::{
  flow::{SessionFlow, SessionOffer},
  message::{EdgeMessage, EdgeTellOutcome},
};

/// Handshake that opened the active session, kept until the edge device sends another frame.
#[derive(Debug, Clone)]
struct AcceptedHandshake {
  frame: EdgeFrame,
  answer: SessionOffer,
}

/// Sans-IO gateway proxy that stands for the actors of one edge device inside the cluster.
///
/// The proxy performs no I/O. Its host tells it the messages meant for the device's actors, reports
/// link events, and hands the drained messages to local actors. Delivery is at most once: messages
/// handed to a link that then closes are not sent again.
#[derive(Debug, Clone)]
pub struct EdgeGatewayProxy {
  state: EdgeSessionState,
  flow: SessionFlow,
  accepted_handshake: Option<AcceptedHandshake>,
}

impl EdgeGatewayProxy {
  /// Creates a proxy in [`EdgeSessionState::Disconnected`]. `policy` selects the message to lose
  /// when the queue is full.
  #[must_use]
  pub const fn new(profile: EdgeProfile, policy: EdgeOfflinePolicy) -> Self {
    Self { state: EdgeSessionState::Disconnected, flow: SessionFlow::new(profile, policy), accepted_handshake: None }
  }

  /// Returns the current session state.
  #[must_use]
  pub const fn state(&self) -> EdgeSessionState {
    self.state
  }

  /// Returns the credits granted by the edge device. [`Self::tell`] sends only within them.
  #[must_use]
  pub const fn credits(&self) -> EdgeCreditBudget {
    self.flow.credits()
  }

  /// Returns the credits granted to the edge device and not used yet.
  #[must_use]
  pub const fn inbound_window(&self) -> EdgeCreditBudget {
    self.flow.inbound_window()
  }

  /// Returns the number of messages that wait to be sent.
  #[must_use]
  pub fn queued_messages(&self) -> usize {
    self.flow.queued()
  }

  /// Removes and returns the messages received from the edge device, making room to grant credits
  /// again.
  pub fn drain_delivered(&mut self) -> Vec<EdgeMessage> {
    self.flow.drain_received()
  }

  /// Removes and returns the messages that wait to be sent, so that a stopping host can send them to
  /// dead letters.
  #[must_use = "the returned messages are lost unless the host sends them to dead letters"]
  pub fn drain_queued(&mut self) -> Vec<EdgeMessage> {
    self.flow.drain_queued()
  }

  /// Sends `message`, or queues it under the offline policy while it cannot be sent.
  ///
  /// A message waits while the session is not active, has no credit, or finds the link's send queue
  /// full, because an actor that tells a message cannot be asked to repeat it. Queued messages leave
  /// first and in order.
  ///
  /// A full queue neither refuses the message nor closes the session. It loses one message under the
  /// offline policy, and the outcome reports it: [`EdgeTellOutcome::Dropped`] for `message` itself,
  /// or [`EdgeTellOutcome::QueuedAfterEviction`] with the oldest one. The host sends the lost message
  /// to dead letters.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::FrameTooLarge`] if the message does not fit a frame in any state, or
  /// any error of `link` other than [`EdgeLinkError::Backpressure`]. The message is then neither
  /// sent nor queued.
  pub fn tell(&mut self, message: &EdgeMessage, link: &mut dyn EdgeLinkPort) -> Result<EdgeTellOutcome, EdgeLinkError> {
    self.flow.tell_or_queue(self.state, message, link)
  }

  /// Grants the edge device up to `count` more credits and returns the number granted.
  ///
  /// Less than `count` is granted when the device would exceed the session capacity, or when
  /// received messages still wait to be drained.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::Closed`] if the session is not active,
  /// [`EdgeLinkError::Backpressure`] if the link's send queue is full, or any error of `link`.
  pub fn grant_credits(&mut self, count: u16, link: &mut dyn EdgeLinkPort) -> Result<u16, EdgeLinkError> {
    self.ensure_active()?;
    self.flow.grant_credits(count, link)
  }

  /// Handles a frame received from the edge device, then sends queued messages that have credit.
  ///
  /// A `Handshake` opens the session. When the link delivers that frame again, the proxy repeats
  /// its acknowledgement and grants nothing more. The session is open even if the acknowledgement does
  /// not fit the link's send queue, because the frames that follow the handshake may have arrived
  /// already.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::DuplicateFrame`] for a frame that is not newer than the last accepted
  /// one, [`EdgeLinkError::FrameTooLarge`] for an oversized frame, [`EdgeLinkError::MalformedFrame`]
  /// for an undecodable or unexpected frame, [`EdgeLinkError::Closed`] for a session frame before
  /// the session is active, [`EdgeLinkError::Backpressure`] for a message sent without credit or a
  /// reply that does not fit the link's send queue, or any error of `link`.
  pub fn on_inbound(&mut self, frame: &EdgeFrame, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    match frame.kind() {
      | EdgeFrameKind::Handshake if self.state == EdgeSessionState::Active => {
        return self.repeat_handshake_ack(frame, link);
      },
      | EdgeFrameKind::Handshake => {
        self.flow.screen(frame)?;
        self.accept_handshake(frame, link)?;
        return self.flow.flush(link);
      },
      | EdgeFrameKind::Data | EdgeFrameKind::CreditGrant | EdgeFrameKind::Ping => {
        self.ensure_active()?;
        self.flow.screen(frame)?;
        self.flow.on_session_frame(frame, link)?;
        self.accepted_handshake = None;
      },
      | EdgeFrameKind::HandshakeAck | EdgeFrameKind::HandshakeReject | EdgeFrameKind::Pong => {
        self.flow.screen(frame)?;
        return Err(EdgeLinkError::MalformedFrame);
      },
    }
    self.flow.commit(frame);
    self.flow.flush(link)
  }

  /// Handles every frame waiting in `link`, skipping duplicates, and returns the number accepted.
  ///
  /// # Errors
  /// Returns the first error other than [`EdgeLinkError::DuplicateFrame`] of [`Self::on_inbound`]
  /// or `link`. The frame that caused it is lost.
  ///
  /// This includes a `Ping` or a `Handshake` whose reply does not fit the link's send queue.
  /// Keeping the frame instead would stop both ends from receiving when both send queues are full.
  pub fn poll_link(&mut self, link: &mut dyn EdgeLinkPort) -> Result<usize, EdgeLinkError> {
    self.flow.flush(link)?;
    let mut accepted = 0;
    while let Some(frame) = link.try_recv_frame()? {
      match self.on_inbound(&frame, link) {
        | Ok(()) => accepted += 1,
        | Err(EdgeLinkError::DuplicateFrame) => {},
        | Err(error) => return Err(error),
      }
    }
    Ok(accepted)
  }

  /// Refuses the edge device with a `HandshakeReject` frame. The offline queue is kept.
  ///
  /// The host calls this instead of passing the `Handshake` frame to [`Self::on_inbound`].
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::MalformedFrame`] if the session is already active,
  /// [`EdgeLinkError::Backpressure`] if the link's send queue is full, or any error of `link`.
  pub fn reject_handshake(&mut self, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    if self.state == EdgeSessionState::Active {
      return Err(EdgeLinkError::MalformedFrame);
    }
    self.flow.send_control(EdgeFrameKind::HandshakeReject, Vec::new(), link)?;
    self.state = EdgeSessionState::Disconnected;
    Ok(())
  }

  /// Records that the edge device's link closed. The offline queue is kept for its next session.
  ///
  /// The host must report this before it hands over frames of a new link, because the device may
  /// have restarted its frame numbers.
  ///
  /// # Errors
  /// Returns [`EdgeSessionError::InvalidTransition`] if the session is not active.
  pub fn on_peer_disconnected(&mut self) -> Result<(), EdgeSessionError> {
    self.state = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::LinkClosed)?;
    self.flow.close();
    self.accepted_handshake = None;
    Ok(())
  }

  /// Opens the session, and then reports whether the acknowledgement was sent.
  fn accept_handshake(&mut self, frame: &EdgeFrame, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    let request = SessionOffer::decode(frame.payload())?;
    let next = self.state_after_handshake().map_err(|_| EdgeLinkError::MalformedFrame)?;
    let answer = self.flow.offer();
    let acknowledged = self.flow.send_control(EdgeFrameKind::HandshakeAck, answer.encode(), link);
    if acknowledged.is_err_and(|error| error != EdgeLinkError::Backpressure) {
      return acknowledged;
    }
    self.state = next;
    self.flow.open(request);
    self.accepted_handshake = Some(AcceptedHandshake { frame: frame.clone(), answer });
    self.flow.commit(frame);
    acknowledged
  }

  fn repeat_handshake_ack(&mut self, frame: &EdgeFrame, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    match &self.accepted_handshake {
      | Some(accepted) if accepted.frame == *frame => {
        self.flow.send_control(EdgeFrameKind::HandshakeAck, accepted.answer.encode(), link)
      },
      | _ => Err(EdgeLinkError::MalformedFrame),
    }
  }

  /// Runs the handshake through the shared transition table. The proxy does not dial, so a received
  /// handshake stands for the connection steps that the edge device has already taken.
  fn state_after_handshake(&self) -> Result<EdgeSessionState, EdgeSessionError> {
    let dialed = match self.state {
      | EdgeSessionState::Reconnecting => EdgeSessionEvent::BackoffElapsed,
      | _ => EdgeSessionEvent::ConnectRequested,
    };
    [dialed, EdgeSessionEvent::LinkOpened, EdgeSessionEvent::HandshakeAccepted]
      .into_iter()
      .try_fold(self.state, EdgeSessionTransition::next_state)
  }

  fn ensure_active(&self) -> Result<(), EdgeLinkError> {
    if self.state == EdgeSessionState::Active {
      Ok(())
    } else {
      Err(EdgeLinkError::Closed)
    }
  }
}
