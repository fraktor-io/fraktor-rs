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

mod action;
mod config_error;
mod decision;
mod policy_config;
#[cfg(test)]
#[path = "lib_test.rs"]
mod tests;

pub use action::Action;
pub use config_error::ConfigError;
pub use decision::Decision;
pub use policy_config::PolicyConfig;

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

/// End-to-end pure decision gated by whether the triggering event is a scheduled tick (#2118).
///
/// Only scheduled ticks (`is_scheduled == true`) may advance `up_streak` or emit `Action::ScaleUp`.
/// Non-scheduled event-driven runs (such as `workflow_run` or `workflow_dispatch`) still execute
/// immediate `Action::ScaleDown` when `desired < current` (resetting `up_streak` to `0`) and
/// idempotent `Action::NoOp` when steady, while holding `up_streak` unchanged whenever
/// `desired > current` so rapid event bursts can never accelerate scale-up.
pub fn evaluate_with_schedule(
  config: PolicyConfig,
  online_mq_runners: u32,
  current: u32,
  up_streak: u32,
  is_scheduled: bool,
) -> Option<Decision> {
  match evaluate(config, online_mq_runners, current, up_streak) {
    | Some(base_decision) => Some(base_decision.apply_schedule_gate(up_streak, is_scheduled)),
    | None => None,
  }
}
