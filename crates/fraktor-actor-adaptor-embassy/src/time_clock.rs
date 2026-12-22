// SPDX-License-Identifier: Apache-2.0

//! Monotonic [`Clock`] implementation backed directly by `embassy_time::Instant`.

use core::time::Duration;

use embassy_time::Instant;
use fraktor_actor_port::Clock;

/// Zero-allocation monotonic [`Clock`] backed directly by `embassy_time::Instant::now`.
///
/// Requires an active `embassy-time` time driver (for example `embassy-rp`
/// hardware timers on RP2040/RP2350 or `embassy-time/mock-driver` in host
/// tests).
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct EmbassyTimeClock;

impl EmbassyTimeClock {
  /// Creates a clock reading directly from `embassy_time::Instant::now`.
  #[must_use]
  pub const fn new() -> Self {
    Self
  }
}

impl Clock for EmbassyTimeClock {
  fn monotonic(&self) -> Duration {
    Duration::from_micros(Instant::now().as_micros())
  }
}
