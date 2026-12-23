// SPDX-License-Identifier: Apache-2.0
//! Pure asymmetric-hysteresis Merge Queue concurrency controller (#2104).
//!
//! Policy:
//! - Compute `desired = clamp(online_mq_runners / slots_per_entry, min_concurrency, max_concurrency)`.
//! - Scale down (`desired < current`) only when the runners stay too few for
//!   `RECOUNT_WINDOW_SECS` (#2494): count them again every `RECOUNT_INTERVAL_SECS` within the same
//!   cycle and end as soon as one count is enough. After the window, drop straight to the value for
//!   the highest count and reset `up_streak` to `0`. A cycle that counted again never raises the
//!   concurrency or the streak.
//! - Hold steady (`desired == current`): idempotent `NoOp` (no ruleset mutation) and reset
//!   `up_streak` to `0`.
//! - Scale up slowly (`desired > current`): increment `up_streak` saturating; once
//!   `up_streak + 1 >= scale_up_threshold`, step up smoothly by `+1` (bounded by `desired` and
//!   `max_concurrency`) and reset `up_streak` to `0` so each subsequent `+1` step also requires a
//!   full stability streak. Otherwise emit `HoldForScaleUp` with no ruleset mutation.
#![no_std]

mod action;
mod config_error;
mod cycle;
mod decision;
mod policy_config;
mod runner_count;
#[cfg(test)]
#[path = "lib_test.rs"]
mod tests;

pub use action::Action;
pub use config_error::ConfigError;
pub use cycle::Cycle;
pub use decision::Decision;
pub use policy_config::PolicyConfig;
pub use runner_count::RunnerCount;

/// Default runner slots required per concurrent merge queue entry.
pub const DEFAULT_SLOTS_PER_ENTRY: u32 = 2;
/// Hard minimum merge queue concurrency floor (#2176): a loss of runners must never throttle the
/// Merge Queue down to `1` or `0`.
pub const MIN_CONCURRENCY_FLOOR: u32 = 2;
/// Default minimum merge queue concurrency (`>= MIN_CONCURRENCY_FLOOR`).
pub const DEFAULT_MIN_CONCURRENCY: u32 = MIN_CONCURRENCY_FLOOR;
/// Default maximum merge queue concurrency.
pub const DEFAULT_MAX_CONCURRENCY: u32 = 4;
/// Default consecutive higher-capacity observations required before stepping up by `+1`.
pub const DEFAULT_SCALE_UP_THRESHOLD: u32 = 3;
/// Default persisted consecutive scale-up streak.
pub const DEFAULT_UP_STREAK: u32 = 0;
/// Default minimum elapsed seconds between non-scheduled scale-up streak advances (4 minutes).
pub const DEFAULT_SCALE_UP_COOLDOWN_SECS: u32 = 240;
/// Seconds between two counts of the runners while they are too few (#2494).
pub const RECOUNT_INTERVAL_SECS: u32 = 15;
/// Seconds for which the runners must stay too few before the concurrency drops (#2494). The
/// longest of 18 measured runner replacements took 85 seconds.
pub const RECOUNT_WINDOW_SECS: u32 = 180;
/// Seconds after which recounting gives up without a decision, a read that never returns included
/// (#2494). The 15-minute timeout of the job also has to cover the build and the writes.
pub const RECOUNT_LIMIT_SECS: u32 = 300;

/// Computes `clamp(online_mq_runners / slots_per_entry, min_concurrency, max_concurrency)`.
///
/// Fails closed (`None`) when `slots_per_entry == 0`, `min_concurrency < MIN_CONCURRENCY_FLOOR`
/// (`2`), or `min_concurrency > max_concurrency`. When `online_mq_runners == 0` (or below
/// `slots_per_entry * min_concurrency`), returns `Some(min_concurrency)` (at least `2`, never `0`
/// or `1`).
pub fn compute_desired(
  online_mq_runners: u32,
  slots_per_entry: u32,
  min_concurrency: u32,
  max_concurrency: u32,
) -> Option<u32> {
  if slots_per_entry == 0 || min_concurrency < MIN_CONCURRENCY_FLOOR || min_concurrency > max_concurrency {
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

/// Returns whether a control cycle is eligible to advance scale-up hysteresis (#2118, #2176).
///
/// - Scheduled (`schedule`) ticks are always eligible.
/// - Non-scheduled runs (`workflow_run`, `workflow_dispatch`) are eligible once at least
///   `cooldown_secs` seconds have elapsed since the previous streak update, preventing rapid event
///   bursts from accelerating scale-up while ensuring scale-up still progresses when GitHub Actions
///   `schedule` ticks are delayed or dropped.
/// - Fails closed (`false`) for non-scheduled runs when `cooldown_secs == 0`.
pub const fn can_advance_scale_up(
  is_scheduled: bool,
  elapsed_since_last_update_secs: u32,
  cooldown_secs: u32,
) -> bool {
  if is_scheduled {
    return true;
  }
  if cooldown_secs == 0 {
    return false;
  }
  elapsed_since_last_update_secs >= cooldown_secs
}

/// Runs one step of the asymmetric hysteresis state machine.
///
/// Fails closed (`None`) when `scale_up_threshold == 0`.
/// - `desired < current`: `ScaleDown { target: desired }` in one step and `next_up_streak = 0`.
///   `evaluate_cycle` decides when the count behind `desired` is good enough for that.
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

/// End-to-end pure decision gated by schedule and scale-up cooldown (#2118, #2176).
///
/// Scheduled ticks (`is_scheduled == true`) and non-scheduled runs whose previous streak update is
/// at least `cooldown_secs` old (`cooldown_secs >= 1 && elapsed_since_last_update_secs >=
/// cooldown_secs`) may advance `up_streak` and emit `Action::ScaleUp`. Rapid non-scheduled bursts
/// (`elapsed_since_last_update_secs < cooldown_secs`) hold `up_streak` unchanged when
/// `desired > current`, while still emitting `Action::ScaleDown` when `desired < current`
/// (resetting `up_streak` to `0`) and idempotent `Action::NoOp` when steady.
///
/// This decides from one count. A run that writes must use [`evaluate_cycle`], which confirms a
/// `ScaleDown` first.
pub fn evaluate_with_schedule(
  config: PolicyConfig,
  online_mq_runners: u32,
  current: u32,
  up_streak: u32,
  is_scheduled: bool,
  elapsed_since_last_update_secs: u32,
  cooldown_secs: u32,
) -> Option<Decision> {
  let allow_scale_up = can_advance_scale_up(is_scheduled, elapsed_since_last_update_secs, cooldown_secs);
  match evaluate(config, online_mq_runners, current, up_streak) {
    | Some(base_decision) => Some(base_decision.apply_scale_up_gate(up_streak, allow_scale_up)),
    | None => None,
  }
}

/// Decides from every count of one control cycle, or asks for another count (#2494).
///
/// - A first count that does not lower the concurrency decides exactly as
///   [`evaluate_with_schedule`].
/// - A count that is too low for `current` asks for a recount, until a count that started at least
///   `RECOUNT_WINDOW_SECS` after the first one is still too low. Only then does it emit
///   `Action::ScaleDown`, to the value for the highest count of the cycle.
/// - A cycle that counted again and then found enough runners keeps the concurrency. It never emits
///   `Action::ScaleUp` and never advances `up_streak`, whatever `is_scheduled` and the cooldown say.
pub fn evaluate_cycle(
  config: PolicyConfig,
  count: RunnerCount,
  current: u32,
  up_streak: u32,
  is_scheduled: bool,
  elapsed_since_last_update_secs: u32,
  cooldown_secs: u32,
) -> Option<Cycle> {
  match count {
    | RunnerCount::First { online } => {
      match evaluate_with_schedule(
        config,
        online,
        current,
        up_streak,
        is_scheduled,
        elapsed_since_last_update_secs,
        cooldown_secs,
      ) {
        | Some(base_decision) => Some(base_decision.confirm_scale_down(false)),
        | None => None,
      }
    },
    | RunnerCount::Recounted { peak_online, elapsed_secs } => match evaluate(config, peak_online, current, up_streak) {
      | Some(base_decision) => {
        let kept_or_lowered = base_decision.apply_scale_up_gate(up_streak, false);
        Some(kept_or_lowered.confirm_scale_down(elapsed_secs >= RECOUNT_WINDOW_SECS))
      },
      | None => None,
    },
  }
}
