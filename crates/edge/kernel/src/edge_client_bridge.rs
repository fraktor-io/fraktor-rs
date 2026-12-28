// SPDX-License-Identifier: Apache-2.0

//! Edge device end of an edge session.

use alloc::vec::Vec;

use fraktor_edge_kernel_domain::{
  offline::EdgeOfflinePolicy,
  session::{EdgeSessionError, EdgeSessionEvent, EdgeSessionState, EdgeSessionTransition},
  EdgeCreditBudget, EdgeProfile, EdgeReconnectBackoff,
};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeClockPort, EdgeLinkError, EdgeLinkPort, EdgeTimerPort,
};

use crate::{
  flow::{SessionFlow, SessionOffer},
  message::{EdgeMessage, EdgeTellOutcome},
};

/// Sans-IO client bridge that connects one edge device to its gateway and exchanges actor messages.
///
/// The bridge performs no I/O. Its host opens links, reports what happened to them, and calls
/// [`Self::on_deadline`] when the armed timer fires. Delivery is at most once: messages handed to a
/// link that then closes are not sent again.
#[derive(Debug, Clone)]
pub struct EdgeClientBridge {
  profile: EdgeProfile,
  state: EdgeSessionState,
  flow: SessionFlow,
  backoff: EdgeReconnectBackoff,
  deadline_millis: u64,
  pong_count: u32,
}

impl EdgeClientBridge {
  /// Creates a bridge in [`EdgeSessionState::Disconnected`]. `policy` selects the message to lose
  /// when the offline queue is full.
  #[must_use]
  pub const fn new(profile: EdgeProfile, policy: EdgeOfflinePolicy) -> Self {
    Self {
      profile,
      state: EdgeSessionState::Disconnected,
      flow: SessionFlow::new(profile, policy),
      backoff: profile.reconnect_backoff(),
      deadline_millis: 0,
      pong_count: 0,
    }
  }

  /// Returns the resource profile of this bridge.
  #[must_use]
  pub const fn profile(&self) -> EdgeProfile {
    self.profile
  }

  /// Returns the current session state.
  #[must_use]
  pub const fn state(&self) -> EdgeSessionState {
    self.state
  }

  /// Returns the credits granted by the gateway, which limit [`Self::tell`].
  #[must_use]
  pub const fn credits(&self) -> EdgeCreditBudget {
    self.flow.credits()
  }

  /// Returns the credits granted to the gateway and not used yet.
  #[must_use]
  pub const fn inbound_window(&self) -> EdgeCreditBudget {
    self.flow.inbound_window()
  }

  /// Returns the number of messages in the offline queue.
  #[must_use]
  pub fn queued_messages(&self) -> usize {
    self.flow.queued()
  }

  /// Returns the number of `Pong` frames received since the bridge was created.
  #[must_use]
  pub const fn pong_count(&self) -> u32 {
    self.pong_count
  }

  /// Removes and returns the received messages, making room to grant credits again.
  pub fn drain_received(&mut self) -> Vec<EdgeMessage> {
    self.flow.drain_received()
  }

  /// Removes and returns the messages of the offline queue, so that a stopping host can report
  /// them as undeliverable.
  pub fn drain_queued(&mut self) -> Vec<EdgeMessage> {
    self.flow.drain_queued()
  }

  /// Starts connecting and arms the connect timeout. The host opens a link next.
  ///
  /// # Errors
  /// Returns [`EdgeSessionError::InvalidTransition`] if the bridge is not disconnected.
  pub fn connect(&mut self, clock: &dyn EdgeClockPort, timer: &mut dyn EdgeTimerPort) -> Result<(), EdgeSessionError> {
    self.state = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::ConnectRequested)?;
    self.backoff.reset();
    self.arm(self.profile.connect_timeout_millis(), clock, timer);
    Ok(())
  }

  /// Records that the link has opened and sends the `Handshake` frame.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::Closed`] if the bridge is not connecting,
  /// [`EdgeLinkError::Backpressure`] if the link's send queue is full, or any error of `link`. The
  /// bridge then keeps connecting until its deadline.
  pub fn on_link_opened(&mut self, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    let next =
      EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::LinkOpened).map_err(|_| EdgeLinkError::Closed)?;
    let offer = self.flow.offer();
    self.flow.send_control(EdgeFrameKind::Handshake, offer.encode(), link)?;
    self.state = next;
    Ok(())
  }

  /// Sends `message` while the session is active, and otherwise applies the offline policy to it.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::FrameTooLarge`] if the message does not fit a frame in any state,
  /// [`EdgeLinkError::Backpressure`] if the active session has no credit or the link's send queue
  /// is full, or any error of `link`. The message is then neither sent nor queued.
  pub fn tell(&mut self, message: &EdgeMessage, link: &mut dyn EdgeLinkPort) -> Result<EdgeTellOutcome, EdgeLinkError> {
    self.flow.tell(self.state, message, link)
  }

  /// Sends a `Ping` frame, which the gateway answers with a `Pong` carrying the same `payload`.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::Closed`] if the session is not active,
  /// [`EdgeLinkError::FrameTooLarge`] if `payload` does not fit a frame,
  /// [`EdgeLinkError::Backpressure`] if the link's send queue is full, or any error of `link`.
  pub fn send_ping(&mut self, payload: Vec<u8>, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    self.ensure_active()?;
    self.flow.send_control(EdgeFrameKind::Ping, payload, link)
  }

  /// Grants the gateway up to `count` more credits and returns the number granted.
  ///
  /// Less than `count` is granted when the gateway would exceed the session capacity, or when
  /// received messages still wait to be drained.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::Closed`] if the session is not active,
  /// [`EdgeLinkError::Backpressure`] if the link's send queue is full, or any error of `link`.
  pub fn grant_credits(&mut self, count: u16, link: &mut dyn EdgeLinkPort) -> Result<u16, EdgeLinkError> {
    self.ensure_active()?;
    self.flow.grant_credits(count, link)
  }

  /// Handles a frame received from the gateway, then sends queued messages that have credit.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::DuplicateFrame`] for a frame that is not newer than the last accepted
  /// one, [`EdgeLinkError::FrameTooLarge`] for an oversized frame, [`EdgeLinkError::MalformedFrame`]
  /// for an undecodable or unexpected frame, [`EdgeLinkError::Closed`] for a session frame before
  /// the session is active, [`EdgeLinkError::Backpressure`] for a message sent without credit or a
  /// reply that does not fit the link's send queue, or any error of `link`.
  pub fn on_inbound(&mut self, frame: &EdgeFrame, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    self.flow.screen(frame)?;
    match frame.kind() {
      | EdgeFrameKind::HandshakeAck => self.on_handshake_ack(frame.payload())?,
      | EdgeFrameKind::HandshakeReject => return self.on_handshake_reject(),
      | EdgeFrameKind::Pong => {
        self.ensure_active()?;
        self.pong_count = self.pong_count.saturating_add(1);
      },
      | EdgeFrameKind::Data | EdgeFrameKind::CreditGrant | EdgeFrameKind::Ping => {
        self.ensure_active()?;
        self.flow.on_session_frame(frame, link)?;
      },
      | EdgeFrameKind::Handshake => return Err(EdgeLinkError::MalformedFrame),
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
  /// This includes a `Ping` whose reply does not fit the link's send queue.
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

  /// Records that the link was lost or could not be opened, and arms the reconnect delay.
  ///
  /// # Errors
  /// Returns [`EdgeSessionError::InvalidTransition`] if the bridge has already given the link up.
  pub fn on_link_closed(
    &mut self,
    clock: &dyn EdgeClockPort,
    timer: &mut dyn EdgeTimerPort,
  ) -> Result<(), EdgeSessionError> {
    self.state = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::LinkClosed)?;
    self.flow.close();
    self.arm(self.backoff.delay_millis(), clock, timer);
    self.backoff.advance();
    Ok(())
  }

  /// Handles a firing of the timer and returns the state after it.
  ///
  /// [`EdgeSessionState::Connecting`] asks the host to open a new link. A connection attempt that
  /// has run out of time closes `link` and returns [`EdgeSessionState::Reconnecting`]. A firing
  /// before the deadline arms the timer again, and one in a settled state changes nothing.
  ///
  /// # Errors
  /// Returns [`EdgeSessionError::InvalidTransition`] if the deadline is not permitted in the
  /// current state, which the transition table rules out.
  pub fn on_deadline(
    &mut self,
    clock: &dyn EdgeClockPort,
    timer: &mut dyn EdgeTimerPort,
    link: &mut dyn EdgeLinkPort,
  ) -> Result<EdgeSessionState, EdgeSessionError> {
    let Some(event) = self.state.deadline_event() else {
      return Ok(self.state);
    };
    if clock.now_millis() < self.deadline_millis {
      timer.arm(self.deadline_millis);
    } else if event == EdgeSessionEvent::LinkClosed {
      link.close();
      self.on_link_closed(clock, timer)?;
    } else {
      self.state = EdgeSessionTransition::next_state(self.state, event)?;
      self.arm(self.profile.connect_timeout_millis(), clock, timer);
    }
    Ok(self.state)
  }

  /// A repeated acknowledgement of an active session is accepted and grants nothing.
  fn on_handshake_ack(&mut self, payload: &[u8]) -> Result<(), EdgeLinkError> {
    let offer = SessionOffer::decode(payload)?;
    if self.state != EdgeSessionState::Active {
      self.state = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::HandshakeAccepted)
        .map_err(|_| EdgeLinkError::MalformedFrame)?;
      self.flow.open(offer);
      self.backoff.reset();
    }
    Ok(())
  }

  /// The next attempt uses a new link, so the numbering of this one is forgotten.
  fn on_handshake_reject(&mut self) -> Result<(), EdgeLinkError> {
    self.state = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::HandshakeRejected)
      .map_err(|_| EdgeLinkError::MalformedFrame)?;
    self.flow.close();
    Ok(())
  }

  fn ensure_active(&self) -> Result<(), EdgeLinkError> {
    if self.state == EdgeSessionState::Active {
      Ok(())
    } else {
      Err(EdgeLinkError::Closed)
    }
  }

  fn arm(&mut self, delay_millis: u32, clock: &dyn EdgeClockPort, timer: &mut dyn EdgeTimerPort) {
    self.deadline_millis = clock.now_millis().saturating_add(u64::from(delay_millis));
    timer.arm(self.deadline_millis);
  }
}
