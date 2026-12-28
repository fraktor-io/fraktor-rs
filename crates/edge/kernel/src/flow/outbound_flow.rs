// SPDX-License-Identifier: Apache-2.0

//! Sending half of an edge session.

use alloc::{collections::VecDeque, vec::Vec};

use fraktor_edge_kernel_domain::{
  offline::{EdgeOfflinePolicy, EdgeOutboundDecision},
  sequence::EdgeSequence,
  session::EdgeSessionState,
  EdgeCreditBudget, EdgeProfile,
};
use fraktor_edge_port::{
  frame::{EdgeFrame, EdgeFrameKind},
  EdgeLinkError, EdgeLinkPort,
};

use crate::message::{EdgeMessage, EdgeTellOutcome};

/// Numbers sent frames, spends the credits granted by the peer, and keeps messages while offline.
#[derive(Debug, Clone)]
pub(super) struct OutboundFlow {
  profile: EdgeProfile,
  policy: EdgeOfflinePolicy,
  credits: EdgeCreditBudget,
  next_seq: EdgeSequence,
  queue: VecDeque<EdgeMessage>,
}

impl OutboundFlow {
  pub(super) const fn new(profile: EdgeProfile, policy: EdgeOfflinePolicy) -> Self {
    Self {
      profile,
      policy,
      credits: profile.empty_credit_budget(),
      next_seq: EdgeSequence::new(1),
      queue: VecDeque::new(),
    }
  }

  pub(super) const fn credits(&self) -> EdgeCreditBudget {
    self.credits
  }

  pub(super) fn queued(&self) -> usize {
    self.queue.len()
  }

  pub(super) fn drain_queue(&mut self) -> Vec<EdgeMessage> {
    self.queue.drain(..).collect()
  }

  pub(super) fn open(&mut self, credits: EdgeCreditBudget) {
    self.credits = credits;
  }

  pub(super) fn close(&mut self) {
    self.credits = self.profile.empty_credit_budget();
  }

  pub(super) fn replenish(&mut self, count: u16) {
    self.credits.replenish(count);
  }

  pub(super) fn tell(
    &mut self,
    state: EdgeSessionState,
    message: &EdgeMessage,
    link: &mut dyn EdgeLinkPort,
  ) -> Result<EdgeTellOutcome, EdgeLinkError> {
    self.ensure_sized(message.encoded_len())?;
    if state == EdgeSessionState::Active {
      self.flush(link)?;
    }
    let decision = self.policy.decide(state, self.credits, self.queued_count(), self.profile.max_offline_queue());
    self.carry_out(decision, message, link)
  }

  /// Does the same as [`Self::tell`], but queues a message that an active session would refuse.
  pub(super) fn tell_or_queue(
    &mut self,
    state: EdgeSessionState,
    message: &EdgeMessage,
    link: &mut dyn EdgeLinkPort,
  ) -> Result<EdgeTellOutcome, EdgeLinkError> {
    match self.tell(state, message, link) {
      | Err(EdgeLinkError::Backpressure) => {
        let decision = self.policy.decide_offline(self.queued_count(), self.profile.max_offline_queue());
        self.carry_out(decision, message, link)
      },
      | told => told,
    }
  }

  fn carry_out(
    &mut self,
    decision: EdgeOutboundDecision,
    message: &EdgeMessage,
    link: &mut dyn EdgeLinkPort,
  ) -> Result<EdgeTellOutcome, EdgeLinkError> {
    match decision {
      | EdgeOutboundDecision::Send => {
        self.send_message(message, link)?;
        Ok(EdgeTellOutcome::Sent)
      },
      | EdgeOutboundDecision::Backpressure => Err(EdgeLinkError::Backpressure),
      | EdgeOutboundDecision::Queue => {
        self.queue.push_back(message.clone());
        Ok(EdgeTellOutcome::Queued)
      },
      | EdgeOutboundDecision::EvictOldest => {
        let evicted = self.queue.pop_front();
        self.queue.push_back(message.clone());
        Ok(evicted.map_or(EdgeTellOutcome::Queued, EdgeTellOutcome::QueuedAfterEviction))
      },
      | EdgeOutboundDecision::DropNewest => Ok(EdgeTellOutcome::Dropped),
    }
  }

  /// Sends queued messages in order until credits, the link's send queue, or the messages run out.
  pub(super) fn flush(&mut self, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    while self.credits.can_send(1) && self.has_link_room(link) {
      let Some(message) = self.queue.pop_front() else {
        break;
      };
      match self.send_message(&message, link) {
        | Ok(()) => {},
        | Err(EdgeLinkError::Backpressure) => {
          self.queue.push_front(message);
          break;
        },
        | Err(error) => {
          self.queue.push_front(message);
          return Err(error);
        },
      }
    }
    Ok(())
  }

  pub(super) fn send_frame(
    &mut self,
    kind: EdgeFrameKind,
    payload: Vec<u8>,
    link: &mut dyn EdgeLinkPort,
  ) -> Result<(), EdgeLinkError> {
    self.ensure_sized(payload.len())?;
    if !self.has_link_room(link) {
      return Err(EdgeLinkError::Backpressure);
    }
    let frame = EdgeFrame::new(self.next_seq.value(), kind, payload);
    self.next_seq = self.next_seq.successor();
    link.send_frame(&frame)
  }

  fn send_message(&mut self, message: &EdgeMessage, link: &mut dyn EdgeLinkPort) -> Result<(), EdgeLinkError> {
    self.send_frame(EdgeFrameKind::Data, message.encode(), link)?;
    self.credits.try_consume(1);
    Ok(())
  }

  fn queued_count(&self) -> u16 {
    u16::try_from(self.queue.len()).unwrap_or(u16::MAX)
  }

  fn ensure_sized(&self, payload_len: usize) -> Result<(), EdgeLinkError> {
    if payload_len > usize::from(self.profile.max_frame_bytes()) {
      return Err(EdgeLinkError::FrameTooLarge);
    }
    Ok(())
  }

  fn has_link_room(&self, link: &dyn EdgeLinkPort) -> bool {
    link.queued_outbound_frames() < usize::from(self.profile.max_outbound_queue())
  }
}
