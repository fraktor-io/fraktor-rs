// SPDX-License-Identifier: Apache-2.0

//! Sans-IO edge client bridge managing session lifecycle, credits, and framing.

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

/// Sans-IO client-side bridge coordinating handshake, flow-control credits, and data framing.
#[derive(Debug, Clone)]
pub struct EdgeClientBridge {
  profile: EdgeProfile,
  state: EdgeSessionState,
  credits: EdgeCreditBudget,
  next_seq: u32,
  last_inbound_seq: Option<u32>,
  received_data: Vec<Vec<u8>>,
  pong_count: u32,
}

impl EdgeClientBridge {
  /// Creates a new client bridge in [`EdgeSessionState::Disconnected`] using `profile`.
  #[must_use]
  pub const fn new(profile: EdgeProfile) -> Self {
    Self {
      profile,
      state: EdgeSessionState::Disconnected,
      credits: profile.empty_credit_budget(),
      next_seq: 1,
      last_inbound_seq: None,
      received_data: Vec::new(),
      pong_count: 0,
    }
  }

  /// Returns the static resource profile configured for this bridge.
  #[must_use]
  pub const fn profile(&self) -> EdgeProfile {
    self.profile
  }

  /// Returns the current [`EdgeSessionState`].
  #[must_use]
  pub const fn state(&self) -> EdgeSessionState {
    self.state
  }

  /// Returns a snapshot of the current [`EdgeCreditBudget`].
  #[must_use]
  pub const fn credits(&self) -> EdgeCreditBudget {
    self.credits
  }

  /// Returns the number of `Pong` frames received while active.
  #[must_use]
  pub const fn pong_count(&self) -> u32 {
    self.pong_count
  }

  /// Drains and returns all inbound `Data` payloads received so far.
  pub fn drain_received(&mut self) -> Vec<Vec<u8>> {
    mem::take(&mut self.received_data)
  }

  /// Requests initiating a connection from [`EdgeSessionState::Disconnected`].
  ///
  /// # Errors
  /// Returns [`EdgeSessionError::InvalidTransition`] if the bridge is not disconnected.
  pub fn connect(&mut self) -> Result<(), EdgeSessionError> {
    self.state = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::ConnectRequested)?;
    Ok(())
  }

  /// Notifies the bridge that the underlying transport link opened and emits a `Handshake` frame.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::Closed`] if the bridge is not in [`EdgeSessionState::Connecting`],
  /// [`EdgeLinkError::Backpressure`] if the outbound link queue reached `max_outbound_queue`,
  /// or propagates any error from `link`.
  pub fn on_link_opened(&mut self, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    let next =
      EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::LinkOpened).map_err(|_| EdgeLinkError::Closed)?;
    self.ensure_outbound_capacity(link)?;
    let frame = self.allocate_frame(EdgeFrameKind::Handshake, self.profile.initial_credits().to_be_bytes().to_vec());
    link.send_frame(&frame)?;
    self.state = next;
    Ok(())
  }

  /// Sends a `Ping` liveness probe while the session is [`EdgeSessionState::Active`].
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::Closed`] if the session is not active, [`EdgeLinkError::FrameTooLarge`]
  /// if `payload` exceeds `max_frame_bytes`, [`EdgeLinkError::Backpressure`] if the outbound link
  /// queue reached `max_outbound_queue`, or propagates any error from `link`.
  pub fn send_ping(&mut self, payload: Vec<u8>, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    self.ensure_active_and_sized(&payload)?;
    self.ensure_outbound_capacity(link)?;
    let frame = self.allocate_frame(EdgeFrameKind::Ping, payload);
    link.send_frame(&frame)
  }

  /// Sends a flow-controlled `Data` frame while the session is [`EdgeSessionState::Active`].
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::Closed`] if not active, [`EdgeLinkError::FrameTooLarge`] if `payload`
  /// exceeds `max_frame_bytes`, [`EdgeLinkError::Backpressure`] if no credit is available or the
  /// outbound link queue reached `max_outbound_queue`, or propagates any error from `link`.
  pub fn send_data(&mut self, payload: Vec<u8>, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    self.ensure_active_and_sized(&payload)?;
    if !self.credits.can_send(1) {
      return Err(EdgeLinkError::Backpressure);
    }
    self.ensure_outbound_capacity(link)?;
    let frame = self.allocate_frame(EdgeFrameKind::Data, payload);
    link.send_frame(&frame)?;
    if !self.credits.try_consume(1) {
      return Err(EdgeLinkError::Backpressure);
    }
    Ok(())
  }

  /// Processes an inbound [`EdgeFrame`] received from the gateway.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::MalformedFrame`] for unexpected frame kinds, duplicate/stale
  /// sequence numbers, or state mismatches, [`EdgeLinkError::FrameTooLarge`] for oversized
  /// frames, [`EdgeLinkError::Backpressure`] when the inbound receive buffer or outbound reply
  /// queue is full, or propagates any error from `link`.
  pub fn on_inbound(&mut self, frame: &EdgeFrame, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    self.ensure_frame_sized(frame.payload())?;
    self.ensure_newer_seq(frame.seq())?;
    let outcome = match frame.kind() {
      | EdgeFrameKind::HandshakeAck => self.handle_handshake_ack(frame.payload()),
      | EdgeFrameKind::HandshakeReject => self.handle_handshake_reject(),
      | EdgeFrameKind::CreditGrant => self.handle_credit_grant(frame.payload()),
      | EdgeFrameKind::Ping => self.handle_ping(frame.payload(), link),
      | EdgeFrameKind::Pong => self.handle_pong(),
      | EdgeFrameKind::Data => self.handle_data(frame.payload()),
      | EdgeFrameKind::Handshake => Err(EdgeLinkError::MalformedFrame),
    };
    outcome?;
    self.last_inbound_seq = Some(frame.seq());
    Ok(())
  }

  fn handle_handshake_ack(&mut self, payload: &[u8]) -> Result<(), EdgeLinkError> {
    let next = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::HandshakeAccepted)
      .map_err(|_| EdgeLinkError::MalformedFrame)?;
    let granted = decode_u16_exact(payload)?;
    self.state = next;
    self.credits.replenish(granted);
    Ok(())
  }

  fn handle_handshake_reject(&mut self) -> Result<(), EdgeLinkError> {
    let next = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::HandshakeRejected)
      .map_err(|_| EdgeLinkError::MalformedFrame)?;
    self.state = next;
    self.credits = self.profile.empty_credit_budget();
    Ok(())
  }

  fn handle_credit_grant(&mut self, payload: &[u8]) -> Result<(), EdgeLinkError> {
    self.ensure_active()?;
    let granted = decode_u16_exact(payload)?;
    self.credits.replenish(granted);
    Ok(())
  }

  fn handle_ping(&mut self, payload: &[u8], link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    self.ensure_active()?;
    self.ensure_outbound_capacity(link)?;
    let pong = self.allocate_frame(EdgeFrameKind::Pong, payload.to_vec());
    link.send_frame(&pong)
  }

  fn handle_pong(&mut self) -> Result<(), EdgeLinkError> {
    self.ensure_active()?;
    self.pong_count = self.pong_count.saturating_add(1);
    Ok(())
  }

  fn handle_data(&mut self, payload: &[u8]) -> Result<(), EdgeLinkError> {
    self.ensure_active()?;
    if self.received_data.len() >= usize::from(self.profile.max_outbound_queue()) {
      return Err(EdgeLinkError::Backpressure);
    }
    self.received_data.push(payload.to_vec());
    Ok(())
  }

  /// Records a transport link drop, transitioning into [`EdgeSessionState::Reconnecting`] and
  /// clearing available send credits.
  ///
  /// # Errors
  /// Returns [`EdgeSessionError::InvalidTransition`] if the current state cannot close.
  pub fn on_link_closed(&mut self) -> Result<(), EdgeSessionError> {
    self.state = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::LinkClosed)?;
    self.credits = self.profile.empty_credit_budget();
    Ok(())
  }

  /// Records reconnect backoff completion, transitioning into [`EdgeSessionState::Connecting`].
  ///
  /// # Errors
  /// Returns [`EdgeSessionError::InvalidTransition`] if the bridge is not reconnecting.
  pub fn on_backoff_elapsed(&mut self) -> Result<(), EdgeSessionError> {
    self.state = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::BackoffElapsed)?;
    Ok(())
  }

  /// Records a rejected handshake, returning to [`EdgeSessionState::Disconnected`].
  ///
  /// # Errors
  /// Returns [`EdgeSessionError::InvalidTransition`] if the bridge is not handshaking.
  pub fn on_handshake_rejected(&mut self) -> Result<(), EdgeSessionError> {
    self.state = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::HandshakeRejected)?;
    self.credits = self.profile.empty_credit_budget();
    Ok(())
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

  fn ensure_active_and_sized(&self, payload: &[u8]) -> Result<(), EdgeLinkError> {
    self.ensure_active()?;
    self.ensure_frame_sized(payload)
  }

  fn ensure_outbound_capacity(&self, link: &dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    if link.queued_outbound_frames() >= usize::from(self.profile.max_outbound_queue()) {
      return Err(EdgeLinkError::Backpressure);
    }
    Ok(())
  }

  fn ensure_newer_seq(&self, seq: u32) -> Result<(), EdgeLinkError> {
    if let Some(last) = self.last_inbound_seq {
      if !is_newer_seq(seq, last) {
        return Err(EdgeLinkError::MalformedFrame);
      }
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
