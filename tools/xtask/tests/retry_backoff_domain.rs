// SPDX-License-Identifier: Apache-2.0
use retry_backoff_domain::{
  cap_to_remaining, clamp_delay, delay_for_attempt, next_step_delay, plan_step_wait, plan_wait, BackoffPolicy,
  BackoffSchedule,
};

#[test]
fn clamp_and_remaining_bounds() {
  assert_eq!(clamp_delay(10, 250), 10);
  assert_eq!(clamp_delay(300, 250), 250);
  assert_eq!(cap_to_remaining(80, None), 80);
  assert_eq!(cap_to_remaining(80, Some(30)), 30);
  assert_eq!(cap_to_remaining(80, Some(0)), 0);
}

#[test]
fn next_step_delay_doubles_below_cap_and_is_overflow_safe() {
  assert_eq!(next_step_delay(10, 250, 2), 20);
  assert_eq!(next_step_delay(160, 250, 2), 250);
  assert_eq!(next_step_delay(250, 250, 2), 250);
  assert_eq!(next_step_delay(1_000, 2_000, 2), 2_000);
  assert_eq!(next_step_delay(u64::MAX, u64::MAX, 2), u64::MAX);
  assert_eq!(next_step_delay(u64::MAX / 2 + 1, u64::MAX, 2), u64::MAX);
  assert_eq!(next_step_delay(50, 250, 1), 50);
  assert_eq!(next_step_delay(50, 250, 0), 50);
  assert_eq!(next_step_delay(50, 250, u32::MAX), 250);
}

#[test]
fn delay_for_attempt_matches_lean_lock_and_pr_readiness_and_large_attempts() {
  let lean_lock: Vec<u64> = (0..7).map(|a| delay_for_attempt(10, 250, 2, a)).collect();
  assert_eq!(lean_lock, vec![10, 20, 40, 80, 160, 250, 250]);

  assert_eq!(delay_for_attempt(1_000, 2_000, 2, 0), 1_000);
  assert_eq!(delay_for_attempt(1_000, 2_000, 2, 1), 2_000);
  assert_eq!(delay_for_attempt(1_000, 2_000, 2, u32::MAX), 2_000);
  assert_eq!(delay_for_attempt(1, u64::MAX, 2, u32::MAX), u64::MAX);
  assert_eq!(delay_for_attempt(0, 250, 2, u32::MAX), 0);
  assert_eq!(delay_for_attempt(500, 250, 2, 0), 250);
}

#[test]
fn plan_wait_and_schedule_enforce_attempt_and_total_wait_caps() {
  let policy = BackoffPolicy::new(1_000, 4_000, 2, 4, Some(3_500));
  assert_eq!(plan_wait(policy, 0, 0, None), Some(1_000));
  assert_eq!(plan_wait(policy, 1, 1_000, None), Some(2_000));
  assert_eq!(plan_wait(policy, 2, 3_000, None), Some(500));
  assert_eq!(plan_wait(policy, 2, 3_500, None), None);
  assert_eq!(plan_wait(policy, 3, 0, None), None);

  let mut schedule = BackoffSchedule::new(policy);
  assert_eq!(schedule.next_delay_ms(None), Some(1_000));
  assert_eq!(schedule.next_delay_ms(None), Some(2_000));
  assert_eq!(schedule.next_delay_ms(None), Some(500));
  assert_eq!(schedule.next_delay_ms(None), None);
  assert_eq!(schedule.total_waited_ms(), 3_500);
  assert_eq!(schedule.retries_planned(), 3);

  schedule.reset();
  assert_eq!(schedule.total_waited_ms(), 0);
  assert_eq!(schedule.retries_planned(), 0);
  assert_eq!(schedule.next_delay_ms(Some(400)), Some(400));
  assert_eq!(schedule.total_waited_ms(), 400);
}

#[test]
fn plan_step_wait_handles_single_attempt_and_unbounded_policies() {
  let no_retry = BackoffPolicy::new(100, 500, 2, 1, None);
  assert_eq!(plan_step_wait(no_retry, 0, 100, 0, None), None);

  let unbounded = BackoffPolicy::unbounded(10, 250, 2);
  assert_eq!(plan_step_wait(unbounded, u32::MAX, 250, u64::MAX, Some(15)), Some(15));
}
