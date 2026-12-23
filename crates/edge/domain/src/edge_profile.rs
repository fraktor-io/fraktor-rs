// SPDX-License-Identifier: Apache-2.0

//! Resource profile defaults for constrained and standard edge targets.

use crate::{EdgeCreditBudget, EdgeReconnectBackoff};

/// Static resource profile sizing the frames, credits, queues, and reconnect delays of an edge target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeProfile {
  max_frame_bytes: u16,
  initial_credits: u16,
  max_outbound_queue: u16,
  max_offline_queue: u16,
  max_waiting_connections: u16,
  connect_timeout_millis: u32,
  min_backoff_millis: u32,
  max_backoff_millis: u32,
}

impl EdgeProfile {
  /// Profile tuned for constrained MCUs such as RP2040 (264 KiB SRAM).
  #[must_use]
  pub const fn constrained() -> Self {
    Self {
      max_frame_bytes: 2048,
      initial_credits: 8,
      max_outbound_queue: 8,
      max_offline_queue: 8,
      max_waiting_connections: 4,
      connect_timeout_millis: 10_000,
      min_backoff_millis: 500,
      max_backoff_millis: 30_000,
    }
  }

  /// Profile tuned for standard edge targets such as RP2350 and Wasm runtimes.
  #[must_use]
  pub const fn standard() -> Self {
    Self {
      max_frame_bytes: 16384,
      initial_credits: 64,
      max_outbound_queue: 64,
      max_offline_queue: 256,
      max_waiting_connections: 16,
      connect_timeout_millis: 10_000,
      min_backoff_millis: 500,
      max_backoff_millis: 30_000,
    }
  }

  /// Returns the maximum payload size in bytes for a single frame.
  #[must_use]
  pub const fn max_frame_bytes(&self) -> u16 {
    self.max_frame_bytes
  }

  /// Returns the credits granted when a session opens, which is also the maximum number of received
  /// messages waiting to be drained.
  #[must_use]
  pub const fn initial_credits(&self) -> u16 {
    self.initial_credits
  }

  /// Returns the maximum number of frames waiting in the link's own send queue.
  #[must_use]
  pub const fn max_outbound_queue(&self) -> u16 {
    self.max_outbound_queue
  }

  /// Returns the maximum number of messages kept while they cannot be sent.
  #[must_use]
  pub const fn max_offline_queue(&self) -> u16 {
    self.max_offline_queue
  }

  /// Returns the maximum number of connections that a gateway keeps before they are offered to its
  /// session.
  #[must_use]
  pub const fn max_waiting_connections(&self) -> u16 {
    self.max_waiting_connections
  }

  /// Returns how many of the `waiting` connections a gateway closes, oldest first, before it lets
  /// another one wait.
  ///
  /// The one that has waited longest is the least likely to greet.
  #[must_use]
  pub const fn surplus_connections(&self, waiting: u16) -> u16 {
    waiting.saturating_sub(self.max_waiting_connections.saturating_sub(1))
  }

  /// Returns how long a connection attempt may take, from its start to the accepted handshake.
  #[must_use]
  pub const fn connect_timeout_millis(&self) -> u32 {
    self.connect_timeout_millis
  }

  /// Creates the reconnect backoff at its minimum delay.
  #[must_use]
  pub const fn reconnect_backoff(&self) -> EdgeReconnectBackoff {
    EdgeReconnectBackoff::new(self.min_backoff_millis, self.max_backoff_millis)
  }

  /// Creates an empty [`EdgeCreditBudget`] whose capacity matches [`Self::initial_credits`].
  #[must_use]
  pub const fn empty_credit_budget(&self) -> EdgeCreditBudget {
    EdgeCreditBudget::new(self.initial_credits, 0)
  }
}
