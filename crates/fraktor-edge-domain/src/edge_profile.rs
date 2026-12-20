// SPDX-License-Identifier: Apache-2.0

//! Resource profile defaults for constrained and standard edge targets.

use crate::EdgeCreditBudget;

/// Static resource profile sizing frames, credits, and outbound queue depth for an edge target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeProfile {
  max_frame_bytes: u16,
  initial_credits: u16,
  max_outbound_queue: u16,
}

impl EdgeProfile {
  /// Profile tuned for constrained MCUs such as RP2040 (264 KiB SRAM).
  #[must_use]
  pub const fn constrained() -> Self {
    Self { max_frame_bytes: 2048, initial_credits: 8, max_outbound_queue: 8 }
  }

  /// Profile tuned for standard edge targets such as RP2350 and Wasm runtimes.
  #[must_use]
  pub const fn standard() -> Self {
    Self { max_frame_bytes: 16384, initial_credits: 64, max_outbound_queue: 64 }
  }

  /// Returns the maximum payload size in bytes for a single frame.
  #[must_use]
  pub const fn max_frame_bytes(&self) -> u16 {
    self.max_frame_bytes
  }

  /// Returns the initial credit grant capacity for a session.
  #[must_use]
  pub const fn initial_credits(&self) -> u16 {
    self.initial_credits
  }

  /// Returns the maximum number of queued outbound frames.
  #[must_use]
  pub const fn max_outbound_queue(&self) -> u16 {
    self.max_outbound_queue
  }

  /// Creates an empty [`EdgeCreditBudget`] whose capacity matches [`Self::initial_credits`].
  #[must_use]
  pub const fn empty_credit_budget(&self) -> EdgeCreditBudget {
    EdgeCreditBudget::new(self.initial_credits, 0)
  }
}
