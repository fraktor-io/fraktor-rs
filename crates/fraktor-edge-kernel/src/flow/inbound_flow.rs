// SPDX-License-Identifier: Apache-2.0

//! Receiving half of an edge session.

use alloc::vec::Vec;
use core::mem;

use fraktor_edge_domain::{
  sequence::{EdgeInboundSequence, EdgeSequence},
  EdgeCreditBudget, EdgeProfile,
};
use fraktor_edge_port::{frame::EdgeFrame, EdgeLinkError};

use super::SessionOffer;
use crate::message::EdgeMessage;

/// Deduplicates received frames and buffers no more messages than it has granted credits for.
#[derive(Debug, Clone)]
pub(super) struct InboundFlow {
  profile: EdgeProfile,
  window: EdgeCreditBudget,
  sequence: EdgeInboundSequence,
  buffer: Vec<EdgeMessage>,
}

impl InboundFlow {
  pub(super) const fn new(profile: EdgeProfile) -> Self {
    Self { profile, window: profile.empty_credit_budget(), sequence: EdgeInboundSequence::new(), buffer: Vec::new() }
  }

  pub(super) const fn window(&self) -> EdgeCreditBudget {
    self.window
  }

  pub(super) fn offer(&self) -> SessionOffer {
    let capacity = self.profile.initial_credits();
    SessionOffer { capacity, window: capacity.saturating_sub(self.buffered()) }
  }

  pub(super) const fn open(&mut self, window: EdgeCreditBudget) {
    self.window = window;
  }

  pub(super) fn close(&mut self) {
    self.window = self.profile.empty_credit_budget();
    self.sequence = EdgeInboundSequence::new();
  }

  pub(super) fn screen(&self, frame: &EdgeFrame) -> Result<(), EdgeLinkError> {
    if frame.payload().len() > usize::from(self.profile.max_frame_bytes()) {
      return Err(EdgeLinkError::FrameTooLarge);
    }
    if !self.sequence.admits(EdgeSequence::new(frame.seq())) {
      return Err(EdgeLinkError::DuplicateFrame);
    }
    Ok(())
  }

  pub(super) fn commit(&mut self, frame: &EdgeFrame) {
    self.sequence.accept(EdgeSequence::new(frame.seq()));
  }

  pub(super) fn receive(&mut self, payload: &[u8]) -> Result<(), EdgeLinkError> {
    let message = EdgeMessage::decode(payload)?;
    if !self.window.try_consume(1) {
      return Err(EdgeLinkError::Backpressure);
    }
    self.buffer.push(message);
    Ok(())
  }

  pub(super) fn drain(&mut self) -> Vec<EdgeMessage> {
    mem::take(&mut self.buffer)
  }

  /// Limits a grant to the credits that the peer is missing and the buffer has room for.
  pub(super) fn admissible_grant(&self, count: u16) -> u16 {
    let headroom = self.window.capacity().saturating_sub(self.window.available());
    count.min(headroom.saturating_sub(self.buffered()))
  }

  pub(super) fn replenish(&mut self, count: u16) {
    self.window.replenish(count);
  }

  fn buffered(&self) -> u16 {
    u16::try_from(self.buffer.len()).unwrap_or(u16::MAX)
  }
}
