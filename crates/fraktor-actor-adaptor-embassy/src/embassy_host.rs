// SPDX-License-Identifier: Apache-2.0

//! Hardware and Embassy executor seam required by the actor driver.

use core::time::Duration;

/// Pluggable Embassy runtime seam: monotonic clock, timer arm/cancel,
/// hardware randomness, and cooperative pump notifications.
///
/// Board-specific crates implement this trait on top of `embassy-time` timers
/// and target entropy peripherals (such as RP2350 TRNG or RP2040 ROSC).
pub trait EmbassyHost: Send + Sync {
  /// Monotonic time since boot; never moves backwards.
  fn now(&self) -> Duration;

  /// Arms a one-shot timer that invokes
  /// [`EmbassyWakeSignal::on_timer`](crate::EmbassyWakeSignal::on_timer) with
  /// `token` once `after` has elapsed.
  fn set_timer(&self, token: u32, after: Duration);

  /// Cancels the pending timer identified by `token`, if it has not fired.
  fn clear_timer(&self, token: u32);

  /// Requests that the Embassy executor poll
  /// [`EmbassyDriver::pump`](crate::EmbassyDriver::pump) on a subsequent turn.
  fn request_pump(&self);

  /// Returns a 64-bit random value from the host entropy source.
  fn random_u64(&self) -> u64;
}
