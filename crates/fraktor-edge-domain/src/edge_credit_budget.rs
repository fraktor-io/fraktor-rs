// SPDX-License-Identifier: Apache-2.0

//! Bounded credit accounting for flow-controlled edge sessions.

/// Bounded credit budget preventing unbounded outbound buffering on constrained MCUs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeCreditBudget {
  capacity: u16,
  available: u16,
}

impl EdgeCreditBudget {
  /// Creates a budget with the given `capacity`, clamping `initial` to at most `capacity`.
  #[must_use]
  pub const fn new(capacity: u16, initial: u16) -> Self {
    let available = if initial > capacity { capacity } else { initial };
    Self { capacity, available }
  }

  /// Creates a budget initialized at full `capacity`.
  #[must_use]
  pub const fn full(capacity: u16) -> Self {
    Self { capacity, available: capacity }
  }

  /// Returns the maximum number of credits this budget may hold.
  #[must_use]
  pub const fn capacity(&self) -> u16 {
    self.capacity
  }

  /// Returns the currently available credits.
  #[must_use]
  pub const fn available(&self) -> u16 {
    self.available
  }

  /// Returns `true` when at least `count` credits are available to send.
  #[must_use]
  pub const fn can_send(&self, count: u16) -> bool {
    self.available >= count
  }

  /// Consumes `count` credits if available, returning `true` on success and leaving the budget
  /// unchanged when insufficient credits remain.
  pub const fn try_consume(&mut self, count: u16) -> bool {
    if self.available >= count {
      self.available -= count;
      true
    } else {
      false
    }
  }

  /// Replenishes up to `count` credits, saturating at [`Self::capacity`].
  pub const fn replenish(&mut self, count: u16) {
    let sum = self.available.saturating_add(count);
    self.available = if sum > self.capacity { self.capacity } else { sum };
  }
}
