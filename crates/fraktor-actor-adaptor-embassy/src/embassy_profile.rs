// SPDX-License-Identifier: Apache-2.0

//! Bounded configuration presets for RAM-constrained Cortex-M Embassy targets.

use core::time::Duration;

use fraktor_actor_kernel::kernel::actor::SchedulerSettings;

/// Bounded runtime defaults for Cortex-M Embassy targets (#2063).
///
/// Embedded microcontrollers such as RP2040 (264 KB SRAM, Cortex-M0+) and
/// RP2350 (520 KB SRAM, Cortex-M33) benefit from smaller timer wheels and
/// bounded mailbox capacities compared to server defaults.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct EmbassyProfile {
  mailbox_capacity: usize,
  tick_duration: Duration,
  ticks_per_wheel: u32,
  shutdown_timeout: Duration,
}

impl EmbassyProfile {
  /// Conservative defaults sized for RP2040 (`thumbv6m-none-eabi`, 264 KB SRAM).
  #[must_use]
  pub const fn rp2040() -> Self {
    Self {
      mailbox_capacity: 16,
      tick_duration: Duration::from_millis(10),
      ticks_per_wheel: 64,
      shutdown_timeout: Duration::from_secs(2),
    }
  }

  /// Balanced defaults sized for RP2350 (`thumbv7em-none-eabihf`, 520 KB SRAM).
  #[must_use]
  pub const fn rp2350() -> Self {
    Self {
      mailbox_capacity: 32,
      tick_duration: Duration::from_millis(10),
      ticks_per_wheel: 128,
      shutdown_timeout: Duration::from_secs(3),
    }
  }

  /// Returns the recommended bounded mailbox capacity for actors under this profile.
  #[must_use]
  pub const fn mailbox_capacity(&self) -> usize {
    self.mailbox_capacity
  }

  /// Returns the scheduler tick duration.
  #[must_use]
  pub const fn tick_duration(&self) -> Duration {
    self.tick_duration
  }

  /// Returns the scheduler wheel bucket count (always a power of two).
  #[must_use]
  pub const fn ticks_per_wheel(&self) -> u32 {
    self.ticks_per_wheel
  }

  /// Returns the scheduler shutdown timeout.
  #[must_use]
  pub const fn shutdown_timeout(&self) -> Duration {
    self.shutdown_timeout
  }

  /// Builds [`SchedulerSettings`] matching this profile's bounded wheel parameters.
  #[must_use]
  pub fn scheduler_settings(&self) -> SchedulerSettings {
    SchedulerSettings::new(self.tick_duration)
      .with_ticks_per_wheel(self.ticks_per_wheel)
      .with_shutdown_timeout(self.shutdown_timeout)
  }
}

impl Default for EmbassyProfile {
  fn default() -> Self {
    Self::rp2040()
  }
}
