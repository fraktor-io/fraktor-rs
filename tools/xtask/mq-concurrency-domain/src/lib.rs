// SPDX-License-Identifier: Apache-2.0
//! Pure asymmetric-hysteresis Merge Queue concurrency controller (#2104).
//!
//! Policy:
//! - Compute `desired = clamp(online_mq_runners / slots_per_entry, min_concurrency, max_concurrency)`.
//! - Scale down immediately (`desired < current`): drop straight to `desired` on the first
//!   observation and reset `up_streak` to `0`.
//! - Hold steady (`desired == current`): idempotent `NoOp` (no ruleset mutation) and reset
//!   `up_streak` to `0`.
//! - Scale up slowly (`desired > current`): increment `up_streak` saturating; once
//!   `up_streak + 1 >= scale_up_threshold`, step up smoothly by `+1` (bounded by `desired` and
//!   `max_concurrency`) and reset `up_streak` to `0` so each subsequent `+1` step also requires a
//!   full stability streak. Otherwise emit `HoldForScaleUp` with no ruleset mutation.
#![no_std]

use core::fmt;

/// Default runner slots required per concurrent merge queue entry.
pub const DEFAULT_SLOTS_PER_ENTRY: u32 = 2;
/// Default minimum merge queue concurrency (never 0).
pub const DEFAULT_MIN_CONCURRENCY: u32 = 1;
/// Default maximum merge queue concurrency.
pub const DEFAULT_MAX_CONCURRENCY: u32 = 4;
/// Default consecutive higher-capacity observations required before stepping up by `+1`.
pub const DEFAULT_SCALE_UP_THRESHOLD: u32 = 3;
/// Default persisted consecutive scale-up streak.
pub const DEFAULT_UP_STREAK: u32 = 0;

/// Validated policy parameters for merge queue concurrency auto-tuning.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PolicyConfig {
  /// Number of online `fraktor-mq` runners budgeted per merge queue entry (`>= 1`).
  pub slots_per_entry: u32,
  /// Lower concurrency bound (`>= 1`).
  pub min_concurrency: u32,
  /// Upper concurrency bound (`>= min_concurrency`).
  pub max_concurrency: u32,
  /// Consecutive observations with `desired > current` before stepping up by `+1` (`>= 1`).
  pub scale_up_threshold: u32,
}

impl PolicyConfig {
  /// Default fail-safe configuration (`slots_per_entry=2, min=1, max=4, threshold=3`).
  pub const fn defaults() -> Self {
    Self {
      slots_per_entry: DEFAULT_SLOTS_PER_ENTRY,
      min_concurrency: DEFAULT_MIN_CONCURRENCY,
      max_concurrency: DEFAULT_MAX_CONCURRENCY,
      scale_up_threshold: DEFAULT_SCALE_UP_THRESHOLD,
    }
  }
}

/// Fail-closed configuration error. Any variant aborts without mutating the ruleset.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ConfigError {
  InvalidNumber,
  ZeroSlotsPerEntry,
  ZeroMinConcurrency,
  MinExceedsMax,
  ZeroScaleUpThreshold,
}

impl fmt::Display for ConfigError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::InvalidNumber => f.write_str("invalid unsigned integer in configuration"),
      | Self::ZeroSlotsPerEntry => f.write_str("slots_per_entry must be >= 1"),
      | Self::ZeroMinConcurrency => f.write_str("min_concurrency must be >= 1"),
      | Self::MinExceedsMax => f.write_str("min_concurrency must be <= max_concurrency"),
      | Self::ZeroScaleUpThreshold => f.write_str("scale_up_threshold must be >= 1"),
    }
  }
}

/// Control action emitted by the asymmetric hysteresis state machine.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Action {
  /// Immediate drop to `target` (`desired < current`).
  ScaleDown { target: u32 },
  /// Smooth `+1` step up to `target` after reaching `scale_up_threshold`.
  ScaleUp { target: u32 },
  /// Damped wait while accumulating consecutive scale-up observations; does not mutate ruleset.
  HoldForScaleUp { next_streak: u32 },
  /// Steady state (`desired == current`); does not mutate ruleset.
  NoOp,
}

/// Whether `action` requires updating the GitHub Merge Queue ruleset.
pub fn mutates_ruleset(action: Action) -> bool {
  match action {
    | Action::ScaleDown { .. } | Action::ScaleUp { .. } => true,
    | Action::HoldForScaleUp { .. } | Action::NoOp => false,
  }
}

/// Target concurrency carried by a mutating action, or `None` for non-mutating actions.
pub fn action_target(action: Action) -> Option<u32> {
  match action {
    | Action::ScaleDown { target } | Action::ScaleUp { target } => Some(target),
    | Action::HoldForScaleUp { .. } | Action::NoOp => None,
  }
}

/// Output of one control cycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Decision {
  /// Clamped desired concurrency derived from online runners.
  pub desired: u32,
  /// Chosen control action.
  pub action: Action,
  /// Persisted consecutive scale-up streak after this observation.
  pub next_up_streak: u32,
}

/// Computes `clamp(online_mq_runners / slots_per_entry, min_concurrency, max_concurrency)`.
///
/// Fails closed (`None`) when `slots_per_entry == 0`, `min_concurrency == 0`, or
/// `min_concurrency > max_concurrency`. When `online_mq_runners == 0`, returns
/// `Some(min_concurrency)` (never `0`).
pub fn compute_desired(
  online_mq_runners: u32,
  slots_per_entry: u32,
  min_concurrency: u32,
  max_concurrency: u32,
) -> Option<u32> {
  if slots_per_entry == 0 || min_concurrency == 0 || min_concurrency > max_concurrency {
    return None;
  }
  let raw = online_mq_runners / slots_per_entry;
  if raw < min_concurrency {
    Some(min_concurrency)
  } else if raw > max_concurrency {
    Some(max_concurrency)
  } else {
    Some(raw)
  }
}

/// Runs one step of the asymmetric hysteresis state machine.
///
/// Fails closed (`None`) when `scale_up_threshold == 0`.
/// - `desired < current`: immediate `ScaleDown { target: desired }` and `next_up_streak = 0`.
/// - `desired == current`: idempotent `NoOp` and `next_up_streak = 0`.
/// - `desired > current`: `candidate = up_streak.saturating_add(1)`. If
///   `candidate >= scale_up_threshold`, emits `ScaleUp { target: current + 1 }` (smooth `+1` step
///   preventing overshoot and requiring fresh stability before the next step) with
///   `next_up_streak = 0`; otherwise emits `HoldForScaleUp { next_streak: candidate }`.
pub fn decide_hysteresis(current: u32, desired: u32, up_streak: u32, scale_up_threshold: u32) -> Option<Decision> {
  if scale_up_threshold == 0 {
    return None;
  }
  if desired < current {
    return Some(Decision { desired, action: Action::ScaleDown { target: desired }, next_up_streak: 0 });
  }
  if desired == current {
    return Some(Decision { desired, action: Action::NoOp, next_up_streak: 0 });
  }
  let candidate_streak = if up_streak == u32::MAX { u32::MAX } else { up_streak + 1 };
  if candidate_streak >= scale_up_threshold {
    let target = current + 1;
    Some(Decision { desired, action: Action::ScaleUp { target }, next_up_streak: 0 })
  } else {
    Some(Decision {
      desired,
      action: Action::HoldForScaleUp { next_streak: candidate_streak },
      next_up_streak: candidate_streak,
    })
  }
}

/// End-to-end pure decision from validated `config`, observed online runners, current ruleset
/// concurrency, and persisted `up_streak`. Fails closed (`None`) on any invalid config invariant.
pub fn evaluate(config: PolicyConfig, online_mq_runners: u32, current: u32, up_streak: u32) -> Option<Decision> {
  match compute_desired(online_mq_runners, config.slots_per_entry, config.min_concurrency, config.max_concurrency) {
    | Some(desired) => decide_hysteresis(current, desired, up_streak, config.scale_up_threshold),
    | None => None,
  }
}

/// Validates a `PolicyConfig`, failing closed on zero or out-of-order bounds.
pub fn validate_config(config: PolicyConfig) -> Result<PolicyConfig, ConfigError> {
  if config.slots_per_entry == 0 {
    return Err(ConfigError::ZeroSlotsPerEntry);
  }
  if config.min_concurrency == 0 {
    return Err(ConfigError::ZeroMinConcurrency);
  }
  if config.min_concurrency > config.max_concurrency {
    return Err(ConfigError::MinExceedsMax);
  }
  if config.scale_up_threshold == 0 {
    return Err(ConfigError::ZeroScaleUpThreshold);
  }
  Ok(config)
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

/// Parses raw environment/variable strings into `(PolicyConfig, up_streak)`.
///
/// Empty/whitespace strings resolve to safe defaults (`slots_per_entry=2`, `min_concurrency=1`,
/// `max_concurrency=4`, `scale_up_threshold=3`, `up_streak=0`). Any non-numeric, negative,
/// overflowing, zero (for positive-only parameters), or out-of-order (`min > max`) value returns
/// `Err(ConfigError)`.
pub fn parse_config(
  slots_per_entry: &str,
  min_concurrency: &str,
  max_concurrency: &str,
  scale_up_threshold: &str,
  up_streak: &str,
) -> Result<(PolicyConfig, u32), ConfigError> {
  let config = validate_config(PolicyConfig {
    slots_per_entry: parse_u32_or_default(slots_per_entry, DEFAULT_SLOTS_PER_ENTRY)?,
    min_concurrency: parse_u32_or_default(min_concurrency, DEFAULT_MIN_CONCURRENCY)?,
    max_concurrency: parse_u32_or_default(max_concurrency, DEFAULT_MAX_CONCURRENCY)?,
    scale_up_threshold: parse_u32_or_default(scale_up_threshold, DEFAULT_SCALE_UP_THRESHOLD)?,
  })?;
  let streak = parse_u32_or_default(up_streak, DEFAULT_UP_STREAK)?;
  Ok((config, streak))
}

#[cfg(test)]
mod tests {
  use super::*;

  #[test]
  fn compute_desired_clamps_and_handles_zero_runners() {
    assert_eq!(compute_desired(0, 2, 1, 4), Some(1));
    assert_eq!(compute_desired(1, 2, 1, 4), Some(1));
    assert_eq!(compute_desired(4, 2, 1, 4), Some(2));
    assert_eq!(compute_desired(7, 2, 1, 4), Some(3));
    assert_eq!(compute_desired(8, 2, 1, 4), Some(4));
    assert_eq!(compute_desired(20, 2, 1, 4), Some(4));
    assert_eq!(compute_desired(0, 2, 2, 4), Some(2));
  }

  #[test]
  fn compute_desired_rejects_invalid_bounds() {
    assert_eq!(compute_desired(4, 0, 1, 4), None);
    assert_eq!(compute_desired(4, 2, 0, 4), None);
    assert_eq!(compute_desired(4, 2, 5, 4), None);
  }

  #[test]
  fn scale_down_is_immediate_and_resets_streak() {
    let cfg = PolicyConfig::defaults();
    let d = evaluate(cfg, 2, 4, 2).unwrap();
    assert_eq!(d, Decision { desired: 1, action: Action::ScaleDown { target: 1 }, next_up_streak: 0 });
    assert!(mutates_ruleset(d.action));
    assert_eq!(action_target(d.action), Some(1));

    let zero_runners = evaluate(cfg, 0, 3, 1).unwrap();
    assert_eq!(zero_runners, Decision { desired: 1, action: Action::ScaleDown { target: 1 }, next_up_streak: 0 });
  }

  #[test]
  fn scale_up_is_damped_and_steps_by_one() {
    let cfg = PolicyConfig::defaults();
    let d1 = evaluate(cfg, 8, 1, 0).unwrap();
    assert_eq!(d1, Decision { desired: 4, action: Action::HoldForScaleUp { next_streak: 1 }, next_up_streak: 1 });
    assert!(!mutates_ruleset(d1.action));
    assert_eq!(action_target(d1.action), None);

    let d2 = evaluate(cfg, 8, 1, d1.next_up_streak).unwrap();
    assert_eq!(d2, Decision { desired: 4, action: Action::HoldForScaleUp { next_streak: 2 }, next_up_streak: 2 });
    assert!(!mutates_ruleset(d2.action));

    let d3 = evaluate(cfg, 8, 1, d2.next_up_streak).unwrap();
    assert_eq!(d3, Decision { desired: 4, action: Action::ScaleUp { target: 2 }, next_up_streak: 0 });
    assert!(mutates_ruleset(d3.action));
    assert_eq!(action_target(d3.action), Some(2));
  }

  #[test]
  fn steady_state_is_idempotent_noop_and_resets_streak() {
    let cfg = PolicyConfig::defaults();
    let d = evaluate(cfg, 4, 2, 2).unwrap();
    assert_eq!(d, Decision { desired: 2, action: Action::NoOp, next_up_streak: 0 });
    assert!(!mutates_ruleset(d.action));
    assert_eq!(action_target(d.action), None);
  }

  #[test]
  fn saturating_streak_does_not_overflow() {
    let d = decide_hysteresis(1, 4, u32::MAX, 3).unwrap();
    assert_eq!(d, Decision { desired: 4, action: Action::ScaleUp { target: 2 }, next_up_streak: 0 });
    assert_eq!(decide_hysteresis(1, 4, 0, 0), None);
  }

  #[test]
  fn parse_config_defaults_and_fail_closed_errors() {
    assert_eq!(parse_config("", " ", "", "", ""), Ok((PolicyConfig::defaults(), 0)));
    assert_eq!(
      parse_config("3", "2", "6", "4", "2"),
      Ok((PolicyConfig { slots_per_entry: 3, min_concurrency: 2, max_concurrency: 6, scale_up_threshold: 4 }, 2))
    );
    assert_eq!(parse_config("0", "1", "4", "3", "0"), Err(ConfigError::ZeroSlotsPerEntry));
    assert_eq!(parse_config("2", "0", "4", "3", "0"), Err(ConfigError::ZeroMinConcurrency));
    assert_eq!(parse_config("2", "5", "4", "3", "0"), Err(ConfigError::MinExceedsMax));
    assert_eq!(parse_config("2", "1", "4", "0", "0"), Err(ConfigError::ZeroScaleUpThreshold));
    assert_eq!(parse_config("-1", "1", "4", "3", "0"), Err(ConfigError::InvalidNumber));
    assert_eq!(parse_config("+2", "1", "4", "3", "0"), Err(ConfigError::InvalidNumber));
    assert_eq!(parse_config("abc", "1", "4", "3", "0"), Err(ConfigError::InvalidNumber));
    assert_eq!(parse_config("2", "1", "4", "3", "999999999999999"), Err(ConfigError::InvalidNumber));
  }
}
