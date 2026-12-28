// SPDX-License-Identifier: Apache-2.0

//! Both halves of an edge session, as each end holds them.

use alloc::vec::Vec;

use fraktor_edge_kernel_domain::{
  offline::EdgeOfflinePolicy, session::EdgeSessionState, EdgeCreditBudget, EdgeProfile,
};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError, EdgeLinkPort,
};

use super::{InboundFlow, OutboundFlow, SessionOffer};
use crate::message::{EdgeMessage, EdgeTellOutcome};

/// Message exchange of one end, which is the same for the edge device and the gateway.
#[derive(Debug, Clone)]
pub(crate) struct SessionFlow {
  offer: SessionOffer,
  inbound: InboundFlow,
  outbound: OutboundFlow,
}

impl SessionFlow {
  pub(crate) const fn new(profile: EdgeProfile, policy: EdgeOfflinePolicy) -> Self {
    Self {
      offer: SessionOffer { capacity: 0, window: 0 },
      inbound: InboundFlow::new(profile),
      outbound: OutboundFlow::new(profile, policy),
    }
  }

  pub(crate) const fn credits(&self) -> EdgeCreditBudget {
    self.outbound.credits()
  }

  pub(crate) const fn inbound_window(&self) -> EdgeCreditBudget {
    self.inbound.window()
  }

  pub(crate) fn queued(&self) -> usize {
    self.outbound.queued()
  }

  pub(crate) fn drain_queued(&mut self) -> Vec<EdgeMessage> {
    self.outbound.drain_queue()
  }

  pub(crate) fn drain_received(&mut self) -> Vec<EdgeMessage> {
    self.inbound.drain()
  }

  /// Offers this end's window and remembers it, because messages may be drained before the peer
  /// answers.
  pub(crate) fn offer(&mut self) -> SessionOffer {
    self.offer = self.inbound.offer();
    self.offer
  }

  /// Opens both halves with the smaller capacity of both ends, so that neither end counts credits
  /// the other cannot hold.
  pub(crate) fn open(&mut self, peer: SessionOffer) {
    let capacity = self.offer.capacity.min(peer.capacity);
    self.inbound.open(EdgeCreditBudget::new(capacity, self.offer.window));
    self.outbound.open(EdgeCreditBudget::new(capacity, peer.window));
  }

  pub(crate) fn close(&mut self) {
    self.inbound.close();
    self.outbound.close();
  }

  pub(crate) fn tell(
    &mut self,
    state: EdgeSessionState,
    message: &EdgeMessage,
    link: &mut dyn EdgeLinkPort,
  ) -> Result<EdgeTellOutcome, EdgeLinkError> {
    self.outbound.tell(state, message, link)
  }

  pub(crate) fn tell_or_queue(
    &mut self,
    state: EdgeSessionState,
    message: &EdgeMessage,
    link: &mut dyn EdgeLinkPort,
  ) -> Result<EdgeTellOutcome, EdgeLinkError> {
    self.outbound.tell_or_queue(state, message, link)
  }

  pub(crate) fn flush(&mut self, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    self.outbound.flush(link)
  }

  pub(crate) fn send_control(
    &mut self,
    kind: EdgeFrameKind,
    payload: Vec<u8>,
    link: &mut dyn EdgeLinkPort,
  ) -> Result<(), EdgeLinkError> {
    self.outbound.send_frame(kind, payload, link)
  }

  pub(crate) fn grant_credits(&mut self, count: u16, link: &mut dyn EdgeLinkPort) -> Result<u16, EdgeLinkError> {
    let admitted = self.inbound.admissible_grant(count);
    if admitted > 0 {
      self.outbound.send_frame(EdgeFrameKind::CreditGrant, admitted.to_be_bytes().to_vec(), link)?;
      self.inbound.replenish(admitted);
    }
    Ok(admitted)
  }

  pub(crate) fn screen(&self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    self.inbound.screen(frame)
  }

  pub(crate) fn commit(&mut self, frame: &EdgeFrame) {
    self.inbound.commit(frame);
  }

  /// Handles the frame kinds that both ends of an active session receive.
  pub(crate) fn on_session_frame(
    &mut self,
    frame: &EdgeFrame,
    link: &mut dyn EdgeLinkPort,
  ) -> Result<(), EdgeLinkError> {
    match frame.kind() {
      | EdgeFrameKind::Data => self.inbound.receive(frame.payload()),
      | EdgeFrameKind::Ping => self.outbound.send_frame(EdgeFrameKind::Pong, frame.payload().to_vec(), link),
      | EdgeFrameKind::CreditGrant => match frame.payload() {
        | [high, low] => {
          self.outbound.replenish(u16::from_be_bytes([*high, *low]));
          Ok(())
        },
        | _ => Err(EdgeLinkError::MalformedFrame),
      },
      | EdgeFrameKind::Handshake
      | EdgeFrameKind::HandshakeAck
      | EdgeFrameKind::HandshakeReject
      | EdgeFrameKind::Pong => Err(EdgeLinkError::MalformedFrame),
    }
  }
}
