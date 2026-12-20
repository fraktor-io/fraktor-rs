// SPDX-License-Identifier: Apache-2.0

//! Sans-IO gateway-side proxy state machine for a single edge peer.

use alloc::vec::Vec;
use core::mem;

use fraktor_edge_domain::{
  session::{EdgeSessionError, EdgeSessionEvent, EdgeSessionState, EdgeSessionTransition},
  EdgeCreditBudget, EdgeProfile,
};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError, EdgeLinkPort,
};

/// Sans-IO gateway proxy managing handshake, liveness, credits, and inbound data for one edge peer.
#[derive(Debug, Clone)]
pub struct EdgeGatewayProxy {
  profile: EdgeProfile,
  state: EdgeSessionState,
  next_seq: u32,
  credits_granted: u16,
  peer_credits: EdgeCreditBudget,
  last_inbound_seq: Option<u32>,
  last_handshake_seq: Option<u32>,
  last_handshake_requested: u16,
  last_handshake_grant: u16,
  delivered: Vec<Vec<u8>>,
}

impl EdgeGatewayProxy {
  /// Creates a new gateway proxy in [`EdgeSessionState::Disconnected`] using `profile`.
  #[must_use]
  pub const fn new(profile: EdgeProfile) -> Self {
    Self {
      profile,
      state: EdgeSessionState::Disconnected,
      next_seq: 1,
      credits_granted: 0,
      peer_credits: profile.empty_credit_budget(),
      last_inbound_seq: None,
      last_handshake_seq: None,
      last_handshake_requested: 0,
      last_handshake_grant: 0,
      delivered: Vec::new(),
    }
  }

  /// Returns the current [`EdgeSessionState`] tracked for the peer.
  #[must_use]
  pub const fn state(&self) -> EdgeSessionState {
    self.state
  }

  /// Returns the cumulative credits granted in the current active session.
  #[must_use]
  pub const fn credits_granted(&self) -> u16 {
    self.credits_granted
  }

  /// Returns a slice of payloads delivered to the proxy sink so far.
  #[must_use]
  pub fn delivered(&self) -> &[Vec<u8>] {
    &self.delivered
  }

  /// Drains and returns all payloads delivered to the proxy sink.
  pub fn drain_delivered(&mut self) -> Vec<Vec<u8>> {
    mem::take(&mut self.delivered)
  }

  /// Processes an inbound [`EdgeFrame`] from the edge client peer.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::MalformedFrame`] for unexpected frame kinds, duplicate/stale
  /// sequence numbers, malformed handshakes, or state mismatches, [`EdgeLinkError::Closed`] if
  /// a data or ping frame arrives before activation, [`EdgeLinkError::FrameTooLarge`] for
  /// oversized payloads, [`EdgeLinkError::Backpressure`] when peer credits are exhausted or the
  /// inbound delivery buffer or outbound reply queue is full, or propagates any error from `link`.
  pub fn on_inbound(&mut self, frame: &EdgeFrame, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    self.ensure_frame_sized(frame.payload())?;
    match frame.kind() {
      | EdgeFrameKind::Handshake => self.handle_handshake(frame, link),
      | EdgeFrameKind::Ping => {
        self.ensure_active()?;
        self.ensure_newer_seq(frame.seq())?;
        self.ensure_outbound_capacity(link)?;
        let pong = self.allocate_frame(EdgeFrameKind::Pong, frame.payload().to_vec());
        link.send_frame(&pong)?;
        self.last_inbound_seq = Some(frame.seq());
        Ok(())
      },
      | EdgeFrameKind::Data => {
        self.ensure_active()?;
        self.ensure_newer_seq(frame.seq())?;
        if !self.peer_credits.can_send(1) {
          return Err(EdgeLinkError::Backpressure);
        }
        if self.delivered.len() >= usize::from(self.profile.max_outbound_queue()) {
          return Err(EdgeLinkError::Backpressure);
        }
        if !self.peer_credits.try_consume(1) {
          return Err(EdgeLinkError::Backpressure);
        }
        self.delivered.push(frame.payload().to_vec());
        self.last_inbound_seq = Some(frame.seq());
        Ok(())
      },
      | EdgeFrameKind::CreditGrant
      | EdgeFrameKind::Pong
      | EdgeFrameKind::HandshakeAck
      | EdgeFrameKind::HandshakeReject => Err(EdgeLinkError::MalformedFrame),
    }
  }

  /// Sends an explicit `CreditGrant` frame advertising only the effective credit increment
  /// admitted by the receiver ledger under the negotiated session capacity.
  ///
  /// When the peer's tracked credit budget is already at capacity (for example while previously
  /// sent data frames are still in flight), no frame is emitted and `Ok(())` is returned so
  /// client and gateway credit ledgers cannot diverge.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::Closed`] when the proxy is not active,
  /// [`EdgeLinkError::Backpressure`] if the outbound link queue reached `max_outbound_queue`,
  /// or propagates any error from `link`.
  pub fn grant_credits(&mut self, count: u16, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    self.ensure_active()?;
    let headroom = self.peer_credits.capacity().saturating_sub(self.peer_credits.available());
    let admitted = count.min(headroom);
    if admitted == 0 {
      return Ok(());
    }
    self.ensure_outbound_capacity(link)?;
    let grant = self.allocate_frame(EdgeFrameKind::CreditGrant, admitted.to_be_bytes().to_vec());
    link.send_frame(&grant)?;
    self.credits_granted = self.credits_granted.saturating_add(admitted);
    self.peer_credits.replenish(admitted);
    Ok(())
  }

  /// Sends a `HandshakeReject` frame to deny an incoming handshake and resets to
  /// [`EdgeSessionState::Disconnected`].
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::MalformedFrame`] if the session is already active,
  /// [`EdgeLinkError::Backpressure`] if the outbound link queue reached `max_outbound_queue`,
  /// or propagates any error from `link`.
  pub fn reject_handshake(&mut self, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    if self.state == EdgeSessionState::Active {
      return Err(EdgeLinkError::MalformedFrame);
    }
    self.ensure_outbound_capacity(link)?;
    let reject = self.allocate_frame(EdgeFrameKind::HandshakeReject, Vec::new());
    link.send_frame(&reject)?;
    self.state = EdgeSessionState::Disconnected;
    self.clear_session_accounting();
    Ok(())
  }

  /// Records peer link disconnection, transitioning into [`EdgeSessionState::Reconnecting`] and
  /// clearing granted credit accounting.
  ///
  /// # Errors
  /// Returns [`EdgeSessionError::InvalidTransition`] if the current state cannot close.
  pub fn on_peer_disconnected(&mut self) -> Result<(), EdgeSessionError> {
    self.state = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::LinkClosed)?;
    self.clear_session_accounting();
    Ok(())
  }

  fn handle_handshake(&mut self, frame: &EdgeFrame, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    let requested = decode_u16_exact(frame.payload())?;
    if self.state == EdgeSessionState::Active {
      return self.resend_handshake_ack(frame.seq(), requested, link);
    }
    self.ensure_newer_seq(frame.seq())?;
    let handshaking = self.transition_to_handshaking()?;
    let active = EdgeSessionTransition::next_state(handshaking, EdgeSessionEvent::HandshakeAccepted)
      .map_err(|_| EdgeLinkError::MalformedFrame)?;
    self.ensure_outbound_capacity(link)?;
    let initial = requested.min(self.profile.initial_credits());
    let ack = self.allocate_frame(EdgeFrameKind::HandshakeAck, initial.to_be_bytes().to_vec());
    link.send_frame(&ack)?;
    self.state = active;
    self.credits_granted = initial;
    self.peer_credits = EdgeCreditBudget::full(initial);
    self.last_inbound_seq = Some(frame.seq());
    self.last_handshake_seq = Some(frame.seq());
    self.last_handshake_requested = requested;
    self.last_handshake_grant = initial;
    Ok(())
  }

  fn resend_handshake_ack(
    &mut self,
    seq: u32,
    requested: u16,
    link: &mut dyn EdgeLinkPort,
  ) -> Result<(), EdgeLinkError> {
    let awaiting_first_active_frame = self.last_inbound_seq == self.last_handshake_seq;
    let same_or_newer = self.last_handshake_seq == Some(seq) || self.is_newer_inbound_seq(seq);
    if !awaiting_first_active_frame || !same_or_newer || requested != self.last_handshake_requested {
      return Err(EdgeLinkError::MalformedFrame);
    }
    self.ensure_outbound_capacity(link)?;
    let ack = self.allocate_frame(EdgeFrameKind::HandshakeAck, self.last_handshake_grant.to_be_bytes().to_vec());
    link.send_frame(&ack)?;
    self.last_handshake_seq = Some(seq);
    self.last_inbound_seq = Some(seq);
    Ok(())
  }

  fn transition_to_handshaking(&self) -> Result<EdgeSessionState, EdgeLinkError> {
    match self.state {
      | EdgeSessionState::Disconnected => {
        let connecting = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::ConnectRequested)
          .map_err(|_| EdgeLinkError::MalformedFrame)?;
        EdgeSessionTransition::next_state(connecting, EdgeSessionEvent::LinkOpened)
          .map_err(|_| EdgeLinkError::MalformedFrame)
      },
      | EdgeSessionState::Reconnecting => {
        let connecting = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::BackoffElapsed)
          .map_err(|_| EdgeLinkError::MalformedFrame)?;
        EdgeSessionTransition::next_state(connecting, EdgeSessionEvent::LinkOpened)
          .map_err(|_| EdgeLinkError::MalformedFrame)
      },
      | EdgeSessionState::Connecting => EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::LinkOpened)
        .map_err(|_| EdgeLinkError::MalformedFrame),
      | EdgeSessionState::Handshaking => Ok(EdgeSessionState::Handshaking),
      | EdgeSessionState::Active => Err(EdgeLinkError::MalformedFrame),
    }
  }

  fn clear_session_accounting(&mut self) {
    self.credits_granted = 0;
    self.peer_credits = self.profile.empty_credit_budget();
    self.last_handshake_seq = None;
    self.last_handshake_requested = 0;
    self.last_handshake_grant = 0;
  }

  fn ensure_active(&self) -> Result<(), EdgeLinkError> {
    if self.state != EdgeSessionState::Active {
      return Err(EdgeLinkError::Closed);
    }
    Ok(())
  }

  fn ensure_frame_sized(&self, payload: &[u8]) -> Result<(), EdgeLinkError> {
    if payload.len() > usize::from(self.profile.max_frame_bytes()) {
      return Err(EdgeLinkError::FrameTooLarge);
    }
    Ok(())
  }

  fn ensure_outbound_capacity(&self, link: &dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    if link.queued_outbound_frames() >= usize::from(self.profile.max_outbound_queue()) {
      return Err(EdgeLinkError::Backpressure);
    }
    Ok(())
  }

  fn is_newer_inbound_seq(&self, seq: u32) -> bool {
    match self.last_inbound_seq {
      | None => true,
      | Some(last) => is_newer_seq(seq, last),
    }
  }

  fn ensure_newer_seq(&self, seq: u32) -> Result<(), EdgeLinkError> {
    if !self.is_newer_inbound_seq(seq) {
      return Err(EdgeLinkError::MalformedFrame);
    }
    Ok(())
  }

  fn allocate_frame(&mut self, kind: EdgeFrameKind, payload: Vec<u8>) -> EdgeFrame {
    let seq = self.next_seq;
    self.next_seq = self.next_seq.wrapping_add(1);
    EdgeFrame::new(seq, kind, payload)
  }
}

fn is_newer_seq(seq: u32, last: u32) -> bool {
  let diff = seq.wrapping_sub(last);
  diff != 0 && diff < (u32::MAX / 2)
}

fn decode_u16_exact(bytes: &[u8]) -> Result<u16, EdgeLinkError> {
  match bytes {
    | [hi, lo] => Ok(u16::from_be_bytes([*hi, *lo])),
    | _ => Err(EdgeLinkError::MalformedFrame),
  }
}
