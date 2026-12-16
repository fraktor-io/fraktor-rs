// SPDX-License-Identifier: Apache-2.0

//! Deterministic monotonic clock for scheduler and receive-timeout examples.

use std::{
  sync::atomic::{AtomicU64, Ordering},
  time::Duration,
};

use fraktor_actor_port::Clock;

/// Monotonic clock controlled explicitly by tests and deterministic examples.
pub struct ManualClock {
  nanos: AtomicU64,
}

impl ManualClock {
  /// Creates a clock starting at `Duration::ZERO`.
  #[must_use]
  pub fn new() -> Self {
    Self { nanos: AtomicU64::new(0) }
  }

  /// Advances the clock forward by `delta`.
  pub fn advance(&self, delta: Duration) {
    let added = u64::try_from(delta.as_nanos()).unwrap_or(u64::MAX);
    self.nanos.fetch_add(added, Ordering::AcqRel);
  }

  /// Returns the current elapsed time in whole milliseconds.
  #[must_use]
  pub fn now_millis(&self) -> u128 {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire)).as_millis()
  }
}

impl Default for ManualClock {
  fn default() -> Self {
    Self::new()
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.nanos.load(Ordering::Acquire))
  }
}
