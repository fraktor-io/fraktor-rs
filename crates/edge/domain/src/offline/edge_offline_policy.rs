// SPDX-License-Identifier: Apache-2.0

//! Overflow policy of the bounded queue of outbound messages.

use super::EdgeOutboundDecision;
use crate::{session::EdgeSessionState, EdgeCreditBudget};

/// Selects the message to lose when the queue of outbound messages is full.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EdgeOfflinePolicy {
  /// Keep the queued messages and drop the new one, as commands need.
  DropNewest,
  /// Evict the oldest queued message for the new one, as sensor readings need.
  DropOldest,
}

impl EdgeOfflinePolicy {
  /// Decides what to do with a new message, given the session `state`, its send `credits`, and an
  /// offline queue that holds `queued` of at most `capacity` messages.
  ///
  /// An active session never queues: it sends or refuses. It also refuses while older messages
  /// are still queued, so a new message cannot overtake them.
  #[must_use]
  pub const fn decide(
    self,
    state: EdgeSessionState,
    credits: EdgeCreditBudget,
    queued: u16,
    capacity: u16,
  ) -> EdgeOutboundDecision {
    match state {
      | EdgeSessionState::Active => {
        if queued == 0 && credits.can_send(1) {
          EdgeOutboundDecision::Send
        } else {
          EdgeOutboundDecision::Backpressure
        }
      },
      | EdgeSessionState::Disconnected
      | EdgeSessionState::Connecting
      | EdgeSessionState::Handshaking
      | EdgeSessionState::Reconnecting => self.decide_offline(queued, capacity),
    }
  }

  /// Decides what to do with a message that cannot be sent now and must not be refused, given a
  /// queue that holds `queued` of at most `capacity` messages.
  #[must_use]
  pub const fn decide_offline(self, queued: u16, capacity: u16) -> EdgeOutboundDecision {
    if queued < capacity {
      EdgeOutboundDecision::Queue
    } else if capacity == 0 {
      EdgeOutboundDecision::DropNewest
    } else {
      match self {
        | Self::DropNewest => EdgeOutboundDecision::DropNewest,
        | Self::DropOldest => EdgeOutboundDecision::EvictOldest,
      }
    }
  }
}
