// SPDX-License-Identifier: Apache-2.0
use super::*;

#[test]
fn compute_desired_clamps_to_floor_of_two_and_handles_zero_and_three_runners() {
  assert_eq!(compute_desired(0, 2, 2, 4), Some(2));
  assert_eq!(compute_desired(1, 2, 2, 4), Some(2));
  assert_eq!(compute_desired(3, 2, 2, 4), Some(2));
  assert_eq!(compute_desired(4, 2, 2, 4), Some(2));
  assert_eq!(compute_desired(7, 2, 2, 4), Some(3));
  assert_eq!(compute_desired(8, 2, 2, 4), Some(4));
  assert_eq!(compute_desired(20, 2, 2, 4), Some(4));
  assert_eq!(compute_desired(0, 2, 3, 4), Some(3));
}

#[test]
fn compute_desired_rejects_invalid_and_below_floor_bounds() {
  assert_eq!(compute_desired(4, 0, 2, 4), None);
  assert_eq!(compute_desired(4, 2, 0, 4), None);
  assert_eq!(compute_desired(4, 2, 1, 4), None);
  assert_eq!(compute_desired(4, 2, 5, 4), None);
}

#[test]
fn scale_down_from_a_settled_count_is_clamped_to_floor_and_resets_streak() {
  let cfg = PolicyConfig::defaults();
  let d = evaluate(cfg, 2, 4, 2).unwrap();
  assert_eq!(d, Decision { desired: 2, action: Action::ScaleDown { target: 2 }, next_up_streak: 0 });
  assert!(d.action.mutates_ruleset());
  assert_eq!(d.action.target(), Some(2));

  let three_runners = evaluate(cfg, 3, 2, 0).unwrap();
  assert_eq!(three_runners, Decision { desired: 2, action: Action::NoOp, next_up_streak: 0 });
  assert!(!three_runners.action.mutates_ruleset());

  let zero_runners = evaluate(cfg, 0, 3, 1).unwrap();
  assert_eq!(zero_runners, Decision { desired: 2, action: Action::ScaleDown { target: 2 }, next_up_streak: 0 });
}

#[test]
fn scale_up_is_damped_and_steps_by_one() {
  let cfg = PolicyConfig::defaults();
  let d1 = evaluate(cfg, 8, 2, 0).unwrap();
  assert_eq!(d1, Decision { desired: 4, action: Action::HoldForScaleUp { next_streak: 1 }, next_up_streak: 1 });
  assert!(!d1.action.mutates_ruleset());
  assert_eq!(d1.action.target(), None);

  let d2 = evaluate(cfg, 8, 2, d1.next_up_streak).unwrap();
  assert_eq!(d2, Decision { desired: 4, action: Action::HoldForScaleUp { next_streak: 2 }, next_up_streak: 2 });
  assert!(!d2.action.mutates_ruleset());

  let d3 = evaluate(cfg, 8, 2, d2.next_up_streak).unwrap();
  assert_eq!(d3, Decision { desired: 4, action: Action::ScaleUp { target: 3 }, next_up_streak: 0 });
  assert!(d3.action.mutates_ruleset());
  assert_eq!(d3.action.target(), Some(3));
}

#[test]
fn steady_state_is_idempotent_noop_and_resets_streak() {
  let cfg = PolicyConfig::defaults();
  let d = evaluate(cfg, 4, 2, 2).unwrap();
  assert_eq!(d, Decision { desired: 2, action: Action::NoOp, next_up_streak: 0 });
  assert!(!d.action.mutates_ruleset());
  assert_eq!(d.action.target(), None);
}

#[test]
fn saturating_streak_does_not_overflow() {
  let d = decide_hysteresis(2, 4, u32::MAX, 3).unwrap();
  assert_eq!(d, Decision { desired: 4, action: Action::ScaleUp { target: 3 }, next_up_streak: 0 });
  assert_eq!(decide_hysteresis(2, 4, 0, 0), None);
}

#[test]
fn can_advance_scale_up_allows_schedule_and_cooled_down_events_only() {
  assert!(can_advance_scale_up(true, 0, 240));
  assert!(can_advance_scale_up(true, 0, 0));
  assert!(!can_advance_scale_up(false, 0, 240));
  assert!(!can_advance_scale_up(false, 239, 240));
  assert!(can_advance_scale_up(false, 240, 240));
  assert!(can_advance_scale_up(false, 600, 240));
  assert!(!can_advance_scale_up(false, 600, 0));
}

#[test]
fn scale_up_gate_holds_scale_up_and_preserves_scale_down() {
  let cfg = PolicyConfig::defaults();
  let would_scale_up = evaluate(cfg, 8, 2, 2).unwrap();
  assert_eq!(
    would_scale_up.apply_scale_up_gate(2, false),
    Decision { desired: 4, action: Action::HoldForScaleUp { next_streak: 2 }, next_up_streak: 2 }
  );
  assert_eq!(would_scale_up.apply_scale_up_gate(2, true), would_scale_up);

  let would_hold = evaluate(cfg, 8, 2, 1).unwrap();
  assert_eq!(
    would_hold.apply_scale_up_gate(1, false),
    Decision { desired: 4, action: Action::HoldForScaleUp { next_streak: 1 }, next_up_streak: 1 }
  );

  let scale_down = evaluate(cfg, 2, 4, 2).unwrap();
  assert_eq!(scale_down.apply_scale_up_gate(2, false), scale_down);

  let noop = evaluate(cfg, 4, 2, 1).unwrap();
  assert_eq!(noop.apply_scale_up_gate(1, false), noop);
}

#[test]
fn evaluate_with_schedule_holds_bursts_and_advances_after_cooldown() {
  let cfg = PolicyConfig::defaults();
  for initial_streak in [0, 1, 2, 3, u32::MAX] {
    let mut streak = initial_streak;
    for _ in 0..10 {
      let d = evaluate_with_schedule(cfg, 8, 2, streak, false, 30, DEFAULT_SCALE_UP_COOLDOWN_SECS).unwrap();
      assert_eq!(
        d,
        Decision {
          desired: 4,
          action: Action::HoldForScaleUp { next_streak: initial_streak },
          next_up_streak: initial_streak
        }
      );
      assert!(!d.action.mutates_ruleset());
      streak = d.next_up_streak;
    }
    assert_eq!(streak, initial_streak);
  }

  // Non-scheduled run after cooldown recovers ruleset stuck at current=1 -> 2.
  let recover_1 = evaluate_with_schedule(cfg, 4, 1, 0, false, 240, DEFAULT_SCALE_UP_COOLDOWN_SECS).unwrap();
  assert_eq!(recover_1, Decision { desired: 2, action: Action::HoldForScaleUp { next_streak: 1 }, next_up_streak: 1 });
  let recover_2 = evaluate_with_schedule(cfg, 4, 1, 1, false, 240, DEFAULT_SCALE_UP_COOLDOWN_SECS).unwrap();
  assert_eq!(recover_2, Decision { desired: 2, action: Action::HoldForScaleUp { next_streak: 2 }, next_up_streak: 2 });
  let recover_3 = evaluate_with_schedule(cfg, 4, 1, 2, false, 240, DEFAULT_SCALE_UP_COOLDOWN_SECS).unwrap();
  assert_eq!(recover_3, Decision { desired: 2, action: Action::ScaleUp { target: 2 }, next_up_streak: 0 });
  assert!(recover_3.action.mutates_ruleset());

  let scale_down = evaluate_with_schedule(cfg, 2, 4, 2, false, 0, DEFAULT_SCALE_UP_COOLDOWN_SECS).unwrap();
  assert_eq!(scale_down, Decision { desired: 2, action: Action::ScaleDown { target: 2 }, next_up_streak: 0 });
  assert!(scale_down.action.mutates_ruleset());

  let scheduled_scale_up = evaluate_with_schedule(cfg, 8, 2, 2, true, 0, DEFAULT_SCALE_UP_COOLDOWN_SECS).unwrap();
  assert_eq!(scheduled_scale_up, Decision { desired: 4, action: Action::ScaleUp { target: 3 }, next_up_streak: 0 });

  let invalid = PolicyConfig { slots_per_entry: 0, min_concurrency: 2, max_concurrency: 4, scale_up_threshold: 3 };
  assert_eq!(evaluate_with_schedule(invalid, 8, 2, 0, false, 300, 240), None);
}

#[test]
fn policy_config_new_and_parse_fail_closed() {
  assert_eq!(PolicyConfig::parse("", " ", "", "", ""), Ok((PolicyConfig::defaults(), 0)));
  assert_eq!(PolicyConfig::defaults().min_concurrency, 2);
  assert_eq!(PolicyConfig::parse("3", "2", "6", "4", "2"), Ok((PolicyConfig::new(3, 2, 6, 4).unwrap(), 2)));
  assert_eq!(PolicyConfig::new(0, 2, 4, 3), Err(ConfigError::ZeroSlotsPerEntry));
  assert_eq!(PolicyConfig::new(2, 0, 4, 3), Err(ConfigError::MinConcurrencyBelowFloor));
  assert_eq!(PolicyConfig::new(2, 1, 4, 3), Err(ConfigError::MinConcurrencyBelowFloor));
  assert_eq!(PolicyConfig::new(2, 5, 4, 3), Err(ConfigError::MinExceedsMax));
  assert_eq!(PolicyConfig::new(2, 2, 4, 0), Err(ConfigError::ZeroScaleUpThreshold));
  assert_eq!(PolicyConfig::parse("0", "2", "4", "3", "0"), Err(ConfigError::ZeroSlotsPerEntry));
  assert_eq!(PolicyConfig::parse("2", "0", "4", "3", "0"), Err(ConfigError::MinConcurrencyBelowFloor));
  assert_eq!(PolicyConfig::parse("2", "1", "4", "3", "0"), Err(ConfigError::MinConcurrencyBelowFloor));
  assert_eq!(PolicyConfig::parse("2", "5", "4", "3", "0"), Err(ConfigError::MinExceedsMax));
  assert_eq!(PolicyConfig::parse("2", "2", "4", "0", "0"), Err(ConfigError::ZeroScaleUpThreshold));
  assert_eq!(PolicyConfig::parse("-1", "2", "4", "3", "0"), Err(ConfigError::InvalidNumber));
  assert_eq!(PolicyConfig::parse("+2", "2", "4", "3", "0"), Err(ConfigError::InvalidNumber));
  assert_eq!(PolicyConfig::parse("abc", "2", "4", "3", "0"), Err(ConfigError::InvalidNumber));
  assert_eq!(PolicyConfig::parse("2", "2", "4", "3", "999999999999999"), Err(ConfigError::InvalidNumber));
  assert_eq!(PolicyConfig::parse_scale_up_cooldown_secs(""), Ok(DEFAULT_SCALE_UP_COOLDOWN_SECS));
  assert_eq!(PolicyConfig::parse_scale_up_cooldown_secs(" 180 "), Ok(180));
  assert_eq!(PolicyConfig::parse_scale_up_cooldown_secs("0"), Err(ConfigError::ZeroScaleUpCooldown));
  assert_eq!(PolicyConfig::parse_scale_up_cooldown_secs("abc"), Err(ConfigError::InvalidNumber));
}

fn cycle(count: RunnerCount, current: u32, streak: u32) -> Cycle {
  evaluate_cycle(PolicyConfig::defaults(), count, current, streak, true, 0, DEFAULT_SCALE_UP_COOLDOWN_SECS).unwrap()
}

fn lowered_to(target: u32) -> Cycle {
  Cycle::Decided(Decision { desired: target, action: Action::ScaleDown { target }, next_up_streak: 0 })
}

#[test]
fn first_low_count_asks_for_a_recount_and_other_first_counts_decide_as_before() {
  let cfg = PolicyConfig::defaults();
  for online in 0..=9 {
    for current in 1..=5 {
      for scheduled in [true, false] {
        let single = evaluate_with_schedule(cfg, online, current, 2, scheduled, 30, 240).unwrap();
        let first = evaluate_cycle(cfg, RunnerCount::First { online }, current, 2, scheduled, 30, 240).unwrap();
        let expected = if single.desired < current { Cycle::Recount } else { Cycle::Decided(single) };
        assert_eq!(first, expected, "online={online} current={current} scheduled={scheduled}");
      }
    }
  }
}

#[test]
fn a_shortage_lowers_only_from_a_count_at_or_after_the_window() {
  let first = RunnerCount::First { online: 5 };
  assert_eq!(cycle(first.recounted(5, 0), 3, 0), Cycle::Recount);
  assert_eq!(cycle(first.recounted(5, RECOUNT_WINDOW_SECS - 1), 3, 0), Cycle::Recount);
  assert_eq!(cycle(first.recounted(5, RECOUNT_WINDOW_SECS), 3, 0), lowered_to(2));
  assert_eq!(cycle(first.recounted(5, u32::MAX), 3, 0), lowered_to(2));
}

#[test]
fn the_highest_count_of_the_cycle_sets_the_target() {
  let count = RunnerCount::First { online: 3 }.recounted(6, 90).recounted(4, 180);
  assert_eq!(count, RunnerCount::Recounted { peak_online: 6, elapsed_secs: 180 });
  assert_eq!(cycle(count, 4, 0), lowered_to(3));
  assert_eq!(cycle(RunnerCount::First { online: 0 }.recounted(0, 180), 4, 0), lowered_to(2));
}

#[test]
fn a_cycle_that_counted_again_keeps_and_never_raises_or_advances_the_streak() {
  let noop = Cycle::Decided(Decision { desired: 3, action: Action::NoOp, next_up_streak: 0 });
  assert_eq!(cycle(RunnerCount::First { online: 5 }.recounted(6, 15), 3, 0), noop);
  assert_eq!(cycle(RunnerCount::First { online: 5 }.recounted(6, 200), 3, 0), noop);

  // A scheduled first count of 8 at streak 2 would raise 3 -> 4. After a recount it holds.
  let raises = Decision { desired: 4, action: Action::ScaleUp { target: 4 }, next_up_streak: 0 };
  assert_eq!(cycle(RunnerCount::First { online: 8 }, 3, 2), Cycle::Decided(raises));
  for streak in 0..=3 {
    let held = Decision { desired: 4, action: Action::HoldForScaleUp { next_streak: streak }, next_up_streak: streak };
    assert_eq!(cycle(RunnerCount::First { online: 5 }.recounted(8, 30), 3, streak), Cycle::Decided(held));
  }
}

#[test]
fn an_invalid_config_refuses_every_count() {
  let invalid = PolicyConfig { slots_per_entry: 0, min_concurrency: 2, max_concurrency: 4, scale_up_threshold: 3 };
  let first = RunnerCount::First { online: 5 };
  assert_eq!(evaluate_cycle(invalid, first, 3, 0, true, 0, 240), None);
  assert_eq!(evaluate_cycle(invalid, first.recounted(5, 180), 3, 0, true, 0, 240), None);
}
