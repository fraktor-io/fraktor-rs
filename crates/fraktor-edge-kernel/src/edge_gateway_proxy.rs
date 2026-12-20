// SPDX-License-Identifier: Apache-2.0

//! Sans-IO gateway-side proxy state machine for a single edge peer.

use alloc::vec::Vec;
use core::mem;

use fraktor_edge_domain::{
  session::{EdgeSessionError, EdgeSessionEvent, EdgeSessionState, EdgeSessionTransition},
  EdgeProfile,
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
  delivered: Vec<Vec<u8>>,
}

impl EdgeGatewayProxy {
  /// Creates a new gateway proxy in [`EdgeSessionState::Disconnected`] using `profile`.
  #[must_use]
  pub const fn new(profile: EdgeProfile) -> Self {
    Self { profile, state: EdgeSessionState::Disconnected, next_seq: 1, credits_granted: 0, delivered: Vec::new() }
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
  /// Returns [`EdgeLinkError::MalformedFrame`] for unexpected frame kinds or state mismatches,
  /// [`EdgeLinkError::Closed`] if a data or ping frame arrives before activation,
  /// [`EdgeLinkError::FrameTooLarge`] for oversized payloads, or propagates any error from `link`.
  pub fn on_inbound(&mut self, frame: &EdgeFrame, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    match frame.kind() {
      | EdgeFrameKind::Handshake => self.handle_handshake(link),
      | EdgeFrameKind::Ping => {
        self.ensure_active_and_sized(frame.payload())?;
        let pong = self.allocate_frame(EdgeFrameKind::Pong, frame.payload().to_vec());
        link.send_frame(&pong)
      },
      | EdgeFrameKind::Data => {
        self.ensure_active_and_sized(frame.payload())?;
        self.delivered.push(frame.payload().to_vec());
        Ok(())
      },
      | EdgeFrameKind::CreditGrant | EdgeFrameKind::Pong => {
        if self.state != EdgeSessionState::Active {
          return Err(EdgeLinkError::Closed);
        }
        Ok(())
      },
      | EdgeFrameKind::HandshakeAck => Err(EdgeLinkError::MalformedFrame),
    }
  }

  /// Sends an explicit `CreditGrant` frame to replenish `count` send credits on the peer.
  ///
  /// # Errors
  /// Returns [`EdgeLinkError::Closed`] when the proxy is not active, or propagates any error from `link`.
  pub fn grant_credits(&mut self, count: u16, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    if self.state != EdgeSessionState::Active {
      return Err(EdgeLinkError::Closed);
    }
    let grant = self.allocate_frame(EdgeFrameKind::CreditGrant, count.to_be_bytes().to_vec());
    link.send_frame(&grant)?;
    self.credits_granted = self.credits_granted.saturating_add(count);
    Ok(())
  }

  /// Records peer link disconnection, transitioning into [`EdgeSessionState::Reconnecting`] and
  /// clearing granted credit accounting.
  ///
  /// # Errors
  /// Returns [`EdgeSessionError::InvalidTransition`] if the current state cannot close.
  pub fn on_peer_disconnected(&mut self) -> Result<(), EdgeSessionError> {
    self.state = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::LinkClosed)?;
    self.credits_granted = 0;
    Ok(())
  }

  fn handle_handshake(&mut self, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    let handshaking = match self.state {
      | EdgeSessionState::Disconnected => {
        let connecting = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::ConnectRequested)
          .map_err(|_| EdgeLinkError::MalformedFrame)?;
        EdgeSessionTransition::next_state(connecting, EdgeSessionEvent::LinkOpened)
          .map_err(|_| EdgeLinkError::MalformedFrame)?
      },
      | EdgeSessionState::Reconnecting => {
        let connecting = EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::BackoffElapsed)
          .map_err(|_| EdgeLinkError::MalformedFrame)?;
        EdgeSessionTransition::next_state(connecting, EdgeSessionEvent::LinkOpened)
          .map_err(|_| EdgeLinkError::MalformedFrame)?
      },
      | EdgeSessionState::Connecting => EdgeSessionTransition::next_state(self.state, EdgeSessionEvent::LinkOpened)
        .map_err(|_| EdgeLinkError::MalformedFrame)?,
      | EdgeSessionState::Handshaking => EdgeSessionState::Handshaking,
      | EdgeSessionState::Active => return Err(EdgeLinkError::MalformedFrame),
    };
    let active = EdgeSessionTransition::next_state(handshaking, EdgeSessionEvent::HandshakeAccepted)
      .map_err(|_| EdgeLinkError::MalformedFrame)?;
    let initial = self.profile.initial_credits();
    let ack = self.allocate_frame(EdgeFrameKind::HandshakeAck, initial.to_be_bytes().to_vec());
    link.send_frame(&ack)?;
    self.state = active;
    self.credits_granted = initial;
    Ok(())
  }

  fn ensure_active_and_sized(&self, payload: &[u8]) -> Result<(), EdgeLinkError> {
    if self.state != EdgeSessionState::Active {
      return Err(EdgeLinkError::Closed);
    }
    if payload.len() > usize::from(self.profile.max_frame_bytes()) {
      return Err(EdgeLinkError::FrameTooLarge);
    }
    Ok(())
  }

  fn allocate_frame(&mut self, kind: EdgeFrameKind, payload: Vec<u8>) -> EdgeFrame {
    let seq = self.next_seq;
    self.next_seq = self.next_seq.wrapping_add(1);
    EdgeFrame::new(seq, kind, payload)
  }
}
