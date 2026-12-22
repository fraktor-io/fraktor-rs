// SPDX-License-Identifier: Apache-2.0
//! Fail-closed configuration validation error for Merge Queue concurrency auto-tuning.

use core::fmt;

/// Fail-closed configuration error. Any variant aborts without mutating the ruleset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigError {
  InvalidNumber,
  ZeroSlotsPerEntry,
  MinConcurrencyBelowFloor,
  MinExceedsMax,
  ZeroScaleUpThreshold,
  ZeroScaleUpCooldown,
}

impl fmt::Display for ConfigError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::InvalidNumber => f.write_str("invalid unsigned integer in configuration"),
      | Self::ZeroSlotsPerEntry => f.write_str("slots_per_entry must be >= 1"),
      | Self::MinConcurrencyBelowFloor => f.write_str("min_concurrency must be >= 2"),
      | Self::MinExceedsMax => f.write_str("min_concurrency must be <= max_concurrency"),
      | Self::ZeroScaleUpThreshold => f.write_str("scale_up_threshold must be >= 1"),
      | Self::ZeroScaleUpCooldown => f.write_str("scale_up_cooldown_secs must be >= 1"),
    }
  }
}
