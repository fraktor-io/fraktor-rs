// SPDX-License-Identifier: Apache-2.0
//! Pure bounded exponential backoff policy and delay calculation for `tools/xtask` (#2090).
//!
//! All durations are represented in whole milliseconds (`u64`) using overflow-safe arithmetic so
//! this crate remains `#![no_std]`, zero-dependency, and directly extractable to Lean 4 via
//! Charon and Aeneas.
#![no_std]

/// Configuration for bounded exponential backoff.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackoffPolicy {
  /// Starting delay in milliseconds for the first wait step (`attempt == 0`).
  pub initial_delay_ms: u64,
  /// Upper bound in milliseconds on any single wait step.
  pub max_delay_ms: u64,
  /// Growth factor applied per step (`<= 1` holds constant; `2` doubles).
  pub multiplier: u32,
  /// Maximum number of attempts (`0` means unbounded polling; `>= 1` caps total attempts).
  pub max_attempts: u32,
  /// Optional cap on cumulative wait time across all steps in milliseconds.
  pub max_total_wait_ms: Option<u64>,
}

impl BackoffPolicy {
  /// Creates a bounded exponential backoff policy with an explicit attempt budget and optional
  /// cumulative wait cap.
  pub const fn new(
    initial_delay_ms: u64,
    max_delay_ms: u64,
    multiplier: u32,
    max_attempts: u32,
    max_total_wait_ms: Option<u64>,
  ) -> Self {
    Self { initial_delay_ms, max_delay_ms, multiplier, max_attempts, max_total_wait_ms }
  }

  /// Creates an unbounded-attempt polling policy capped at `max_delay_ms` per step.
  pub const fn unbounded(initial_delay_ms: u64, max_delay_ms: u64, multiplier: u32) -> Self {
    Self { initial_delay_ms, max_delay_ms, multiplier, max_attempts: 0, max_total_wait_ms: None }
  }
}

/// Clamps `delay_ms` to at most `max_delay_ms`.
pub const fn clamp_delay(delay_ms: u64, max_delay_ms: u64) -> u64 {
  if delay_ms < max_delay_ms {
    delay_ms
  } else {
    max_delay_ms
  }
}

/// Caps `delay_ms` to `remaining_ms` when a remaining deadline budget is provided.
pub const fn cap_to_remaining(delay_ms: u64, remaining_ms: Option<u64>) -> u64 {
  match remaining_ms {
    | Some(rem) => clamp_delay(delay_ms, rem),
    | None => delay_ms,
  }
}

/// Computes the next backoff step delay from `current_ms`, multiplying by `multiplier` without
/// overflow and capping at `max_delay_ms`.
///
/// When `multiplier <= 1`, the clamped current delay is returned unchanged so delays are always
/// monotonically non-decreasing.
pub const fn next_step_delay(current_ms: u64, max_delay_ms: u64, multiplier: u32) -> u64 {
  let clamped = clamp_delay(current_ms, max_delay_ms);
  if multiplier <= 1 {
    return clamped;
  }
  let factor = multiplier as u64;
  let threshold = max_delay_ms / factor;
  if clamped > threshold {
    max_delay_ms
  } else {
    clamped * factor
  }
}

/// Computes the capped delay in milliseconds for zero-based retry/poll step `attempt`.
///
/// Terminates in at most 64 iterations even for `attempt == u32::MAX` because the loop exits once
/// `delay` reaches `max_delay_ms`, `delay == 0`, or `multiplier <= 1`.
pub fn delay_for_attempt(initial_delay_ms: u64, max_delay_ms: u64, multiplier: u32, attempt: u32) -> u64 {
  let mut delay = clamp_delay(initial_delay_ms, max_delay_ms);
  if multiplier <= 1 || delay == 0 || delay >= max_delay_ms {
    return delay;
  }
  let mut step = 0u32;
  while step < attempt && delay < max_delay_ms {
    delay = next_step_delay(delay, max_delay_ms, multiplier);
    step += 1;
  }
  delay
}

/// Plans one wait duration given a precomputed `current_delay_ms`, enforcing `policy.max_attempts`,
/// `policy.max_delay_ms`, `policy.max_total_wait_ms`, and an optional `remaining_ms` deadline.
///
/// `attempt_index` is zero-based (`0` = wait after the 1st attempt before the 2nd attempt).
/// Returns `None` when either the attempt budget or the cumulative wait cap is exhausted.
pub const fn plan_step_wait(
  policy: BackoffPolicy,
  attempt_index: u32,
  current_delay_ms: u64,
  total_waited_ms: u64,
  remaining_ms: Option<u64>,
) -> Option<u64> {
  if policy.max_attempts > 0 && (policy.max_attempts <= 1 || attempt_index >= policy.max_attempts - 1) {
    return None;
  }
  let clamped = clamp_delay(current_delay_ms, policy.max_delay_ms);
  let budgeted = match policy.max_total_wait_ms {
    | Some(max_total) => {
      if total_waited_ms >= max_total {
        return None;
      }
      clamp_delay(clamped, max_total - total_waited_ms)
    },
    | None => clamped,
  };
  Some(cap_to_remaining(budgeted, remaining_ms))
}

/// Plans the wait duration in milliseconds for zero-based `attempt_index` directly from `policy`,
/// `total_waited_ms`, and an optional `remaining_ms` deadline.
pub fn plan_wait(
  policy: BackoffPolicy,
  attempt_index: u32,
  total_waited_ms: u64,
  remaining_ms: Option<u64>,
) -> Option<u64> {
  let step_delay = delay_for_attempt(policy.initial_delay_ms, policy.max_delay_ms, policy.multiplier, attempt_index);
  plan_step_wait(policy, attempt_index, step_delay, total_waited_ms, remaining_ms)
}

/// Stateful cursor advancing through a [`BackoffPolicy`] step by step without recomputing from 0.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BackoffSchedule {
  policy: BackoffPolicy,
  current_delay_ms: u64,
  attempt_index: u32,
  total_waited_ms: u64,
}

impl BackoffSchedule {
  /// Starts a new schedule at the clamped initial delay with zero elapsed wait and zero retries.
  pub const fn new(policy: BackoffPolicy) -> Self {
    Self {
      policy,
      current_delay_ms: clamp_delay(policy.initial_delay_ms, policy.max_delay_ms),
      attempt_index: 0,
      total_waited_ms: 0,
    }
  }

  /// Resets the schedule back to its initial delay and zeroed counters.
  pub fn reset(&mut self) {
    self.current_delay_ms = clamp_delay(self.policy.initial_delay_ms, self.policy.max_delay_ms);
    self.attempt_index = 0;
    self.total_waited_ms = 0;
  }

  /// Returns the policy governing this schedule.
  pub const fn policy(&self) -> BackoffPolicy {
    self.policy
  }

  /// Returns the cumulative milliseconds planned so far.
  pub const fn total_waited_ms(&self) -> u64 {
    self.total_waited_ms
  }

  /// Returns the number of retry/poll wait steps planned so far.
  pub const fn retries_planned(&self) -> u32 {
    self.attempt_index
  }

  /// Plans and consumes the next delay in milliseconds, capped to `remaining_ms` when given.
  ///
  /// Returns `None` when the attempt budget or cumulative wait cap is exhausted.
  pub fn next_delay_ms(&mut self, remaining_ms: Option<u64>) -> Option<u64> {
    let wait = match plan_step_wait(
      self.policy,
      self.attempt_index,
      self.current_delay_ms,
      self.total_waited_ms,
      remaining_ms,
    ) {
      | Some(val) => val,
      | None => return None,
    };
    self.current_delay_ms = next_step_delay(self.current_delay_ms, self.policy.max_delay_ms, self.policy.multiplier);
    self.attempt_index = self.attempt_index.saturating_add(1);
    self.total_waited_ms = self.total_waited_ms.saturating_add(wait);
    Some(wait)
  }
}
