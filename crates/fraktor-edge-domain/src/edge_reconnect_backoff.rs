// SPDX-License-Identifier: Apache-2.0

//! Capped exponential delay between connection attempts.

/// Delay before the next connection attempt, doubling from a minimum up to a maximum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EdgeReconnectBackoff {
  min_millis: u32,
  max_millis: u32,
  delay_millis: u32,
}

impl EdgeReconnectBackoff {
  /// Creates a backoff starting at `min_millis`, raising `max_millis` to at least `min_millis`.
  #[must_use]
  pub const fn new(min_millis: u32, max_millis: u32) -> Self {
    let max_millis = if max_millis < min_millis { min_millis } else { max_millis };
    Self { min_millis, max_millis, delay_millis: min_millis }
  }

  /// Returns the delay before the next attempt.
  #[must_use]
  pub const fn delay_millis(&self) -> u32 {
    self.delay_millis
  }

  /// Doubles the delay after a lost or failed attempt, up to the maximum.
  pub const fn advance(&mut self) {
    let doubled = self.delay_millis.saturating_add(self.delay_millis);
    self.delay_millis = if doubled > self.max_millis { self.max_millis } else { doubled };
  }

  /// Returns to the minimum delay once a session has become active.
  pub const fn reset(&mut self) {
    self.delay_millis = self.min_millis;
  }
}
