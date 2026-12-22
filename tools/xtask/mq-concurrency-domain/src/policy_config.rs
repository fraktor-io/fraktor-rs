// SPDX-License-Identifier: Apache-2.0
//! Validated policy parameters for Merge Queue concurrency auto-tuning.

use crate::{
  ConfigError, DEFAULT_MAX_CONCURRENCY, DEFAULT_MIN_CONCURRENCY, DEFAULT_SCALE_UP_COOLDOWN_SECS,
  DEFAULT_SCALE_UP_THRESHOLD, DEFAULT_SLOTS_PER_ENTRY, DEFAULT_UP_STREAK, MIN_CONCURRENCY_FLOOR,
};

/// Validated policy parameters for merge queue concurrency auto-tuning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PolicyConfig {
  /// Number of online `fraktor-mq` runners budgeted per merge queue entry (`>= 1`).
  pub slots_per_entry: u32,
  /// Lower concurrency bound (`>= MIN_CONCURRENCY_FLOOR`, i.e. `>= 2`).
  pub min_concurrency: u32,
  /// Upper concurrency bound (`>= min_concurrency`).
  pub max_concurrency: u32,
  /// Consecutive observations with `desired > current` before stepping up by `+1` (`>= 1`).
  pub scale_up_threshold: u32,
}

impl PolicyConfig {
  /// Default fail-safe configuration (`slots_per_entry=2, min=2, max=4, threshold=3`).
  pub const fn defaults() -> Self {
    Self {
      slots_per_entry: DEFAULT_SLOTS_PER_ENTRY,
      min_concurrency: DEFAULT_MIN_CONCURRENCY,
      max_concurrency: DEFAULT_MAX_CONCURRENCY,
      scale_up_threshold: DEFAULT_SCALE_UP_THRESHOLD,
    }
  }

  /// Constructs and validates a `PolicyConfig`, failing closed on below-floor, zero, or
  /// out-of-order bounds.
  pub const fn new(
    slots_per_entry: u32,
    min_concurrency: u32,
    max_concurrency: u32,
    scale_up_threshold: u32,
  ) -> Result<Self, ConfigError> {
    Self { slots_per_entry, min_concurrency, max_concurrency, scale_up_threshold }.validate()
  }

  /// Validates this `PolicyConfig`, failing closed on below-floor, zero, or out-of-order bounds.
  pub const fn validate(self) -> Result<Self, ConfigError> {
    if self.slots_per_entry == 0 {
      return Err(ConfigError::ZeroSlotsPerEntry);
    }
    if self.min_concurrency < MIN_CONCURRENCY_FLOOR {
      return Err(ConfigError::MinConcurrencyBelowFloor);
    }
    if self.min_concurrency > self.max_concurrency {
      return Err(ConfigError::MinExceedsMax);
    }
    if self.scale_up_threshold == 0 {
      return Err(ConfigError::ZeroScaleUpThreshold);
    }
    Ok(self)
  }

  /// Parses raw environment/variable strings into `(PolicyConfig, up_streak)`.
  ///
  /// Empty/whitespace strings resolve to safe defaults (`slots_per_entry=2`, `min_concurrency=2`,
  /// `max_concurrency=4`, `scale_up_threshold=3`, `up_streak=0`). Any non-numeric, negative,
  /// overflowing, below-floor (`min < 2`), zero (for positive-only parameters), or out-of-order
  /// (`min > max`) value returns `Err(ConfigError)`.
  pub fn parse(
    slots_per_entry: &str,
    min_concurrency: &str,
    max_concurrency: &str,
    scale_up_threshold: &str,
    up_streak: &str,
  ) -> Result<(Self, u32), ConfigError> {
    let config = Self::new(
      parse_u32_or_default(slots_per_entry, DEFAULT_SLOTS_PER_ENTRY)?,
      parse_u32_or_default(min_concurrency, DEFAULT_MIN_CONCURRENCY)?,
      parse_u32_or_default(max_concurrency, DEFAULT_MAX_CONCURRENCY)?,
      parse_u32_or_default(scale_up_threshold, DEFAULT_SCALE_UP_THRESHOLD)?,
    )?;
    let streak = parse_u32_or_default(up_streak, DEFAULT_UP_STREAK)?;
    Ok((config, streak))
  }

  /// Parses `MQ_CONCURRENCY_SCALE_UP_COOLDOWN_SECS` with fail-closed validation (`>= 1`).
  pub fn parse_scale_up_cooldown_secs(raw: &str) -> Result<u32, ConfigError> {
    let val = parse_u32_or_default(raw, DEFAULT_SCALE_UP_COOLDOWN_SECS)?;
    if val == 0 {
      return Err(ConfigError::ZeroScaleUpCooldown);
    }
    Ok(val)
  }
}

fn parse_u32_or_default(raw: &str, default: u32) -> Result<u32, ConfigError> {
  let trimmed = raw.trim();
  if trimmed.is_empty() {
    return Ok(default);
  }
  if !trimmed.bytes().all(|b| b.is_ascii_digit()) {
    return Err(ConfigError::InvalidNumber);
  }
  trimmed.parse::<u32>().map_err(|_| ConfigError::InvalidNumber)
}
