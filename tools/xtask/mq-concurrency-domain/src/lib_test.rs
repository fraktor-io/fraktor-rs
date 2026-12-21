// SPDX-License-Identifier: Apache-2.0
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
  assert!(d.action.mutates_ruleset());
  assert_eq!(d.action.target(), Some(1));

  let zero_runners = evaluate(cfg, 0, 3, 1).unwrap();
  assert_eq!(zero_runners, Decision { desired: 1, action: Action::ScaleDown { target: 1 }, next_up_streak: 0 });
}

#[test]
fn scale_up_is_damped_and_steps_by_one() {
  let cfg = PolicyConfig::defaults();
  let d1 = evaluate(cfg, 8, 1, 0).unwrap();
  assert_eq!(d1, Decision { desired: 4, action: Action::HoldForScaleUp { next_streak: 1 }, next_up_streak: 1 });
  assert!(!d1.action.mutates_ruleset());
  assert_eq!(d1.action.target(), None);

  let d2 = evaluate(cfg, 8, 1, d1.next_up_streak).unwrap();
  assert_eq!(d2, Decision { desired: 4, action: Action::HoldForScaleUp { next_streak: 2 }, next_up_streak: 2 });
  assert!(!d2.action.mutates_ruleset());

  let d3 = evaluate(cfg, 8, 1, d2.next_up_streak).unwrap();
  assert_eq!(d3, Decision { desired: 4, action: Action::ScaleUp { target: 2 }, next_up_streak: 0 });
  assert!(d3.action.mutates_ruleset());
  assert_eq!(d3.action.target(), Some(2));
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
  let d = decide_hysteresis(1, 4, u32::MAX, 3).unwrap();
  assert_eq!(d, Decision { desired: 4, action: Action::ScaleUp { target: 2 }, next_up_streak: 0 });
  assert_eq!(decide_hysteresis(1, 4, 0, 0), None);
}

#[test]
fn schedule_gate_holds_scale_up_and_preserves_scale_down() {
  let cfg = PolicyConfig::defaults();
  let would_scale_up = evaluate(cfg, 8, 1, 2).unwrap();
  assert_eq!(
    would_scale_up.apply_schedule_gate(2, false),
    Decision { desired: 4, action: Action::HoldForScaleUp { next_streak: 2 }, next_up_streak: 2 }
  );
  assert_eq!(would_scale_up.apply_schedule_gate(2, true), would_scale_up);

  let would_hold = evaluate(cfg, 8, 1, 1).unwrap();
  assert_eq!(
    would_hold.apply_schedule_gate(1, false),
    Decision { desired: 4, action: Action::HoldForScaleUp { next_streak: 1 }, next_up_streak: 1 }
  );

  let scale_down = evaluate(cfg, 2, 4, 2).unwrap();
  assert_eq!(scale_down.apply_schedule_gate(2, false), scale_down);

  let noop = evaluate(cfg, 4, 2, 1).unwrap();
  assert_eq!(noop.apply_schedule_gate(1, false), noop);
}

#[test]
fn evaluate_with_schedule_holds_streak_under_non_scheduled_bursts_and_scales_down_immediately() {
  let cfg = PolicyConfig::defaults();
  for initial_streak in [0, 1, 2, 3, u32::MAX] {
    let mut streak = initial_streak;
    for _ in 0..10 {
      let d = evaluate_with_schedule(cfg, 8, 1, streak, false).unwrap();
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

  let scale_down = evaluate_with_schedule(cfg, 2, 4, 2, false).unwrap();
  assert_eq!(scale_down, Decision { desired: 1, action: Action::ScaleDown { target: 1 }, next_up_streak: 0 });
  assert!(scale_down.action.mutates_ruleset());

  let scheduled_scale_up = evaluate_with_schedule(cfg, 8, 1, 2, true).unwrap();
  assert_eq!(scheduled_scale_up, Decision { desired: 4, action: Action::ScaleUp { target: 2 }, next_up_streak: 0 });

  let invalid = PolicyConfig { slots_per_entry: 0, min_concurrency: 1, max_concurrency: 4, scale_up_threshold: 3 };
  assert_eq!(evaluate_with_schedule(invalid, 8, 1, 0, false), None);
}

#[test]
fn policy_config_new_and_parse_fail_closed() {
  assert_eq!(PolicyConfig::parse("", " ", "", "", ""), Ok((PolicyConfig::defaults(), 0)));
  assert_eq!(PolicyConfig::parse("3", "2", "6", "4", "2"), Ok((PolicyConfig::new(3, 2, 6, 4).unwrap(), 2)));
  assert_eq!(PolicyConfig::new(0, 1, 4, 3), Err(ConfigError::ZeroSlotsPerEntry));
  assert_eq!(PolicyConfig::new(2, 0, 4, 3), Err(ConfigError::ZeroMinConcurrency));
  assert_eq!(PolicyConfig::new(2, 5, 4, 3), Err(ConfigError::MinExceedsMax));
  assert_eq!(PolicyConfig::new(2, 1, 4, 0), Err(ConfigError::ZeroScaleUpThreshold));
  assert_eq!(PolicyConfig::parse("0", "1", "4", "3", "0"), Err(ConfigError::ZeroSlotsPerEntry));
  assert_eq!(PolicyConfig::parse("2", "0", "4", "3", "0"), Err(ConfigError::ZeroMinConcurrency));
  assert_eq!(PolicyConfig::parse("2", "5", "4", "3", "0"), Err(ConfigError::MinExceedsMax));
  assert_eq!(PolicyConfig::parse("2", "1", "4", "0", "0"), Err(ConfigError::ZeroScaleUpThreshold));
  assert_eq!(PolicyConfig::parse("-1", "1", "4", "3", "0"), Err(ConfigError::InvalidNumber));
  assert_eq!(PolicyConfig::parse("+2", "1", "4", "3", "0"), Err(ConfigError::InvalidNumber));
  assert_eq!(PolicyConfig::parse("abc", "1", "4", "3", "0"), Err(ConfigError::InvalidNumber));
  assert_eq!(PolicyConfig::parse("2", "1", "4", "3", "999999999999999"), Err(ConfigError::InvalidNumber));
}
