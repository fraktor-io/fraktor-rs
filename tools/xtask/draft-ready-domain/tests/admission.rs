// SPDX-License-Identifier: Apache-2.0

use draft_ready_domain::admission::{
  classify_ready_slot, default_hard_max_ready, effective_ready_cap, free_pr_runners, remaining_budget,
  BackpressureLimit, Budget, DynamicWipInput, Priority, PullBoostPolicy, ReadySlot, RunnerHeadroomLimit, Verdict,
  DEFAULT_BLOCKED_ALLOWANCE,
};

fn static_budget<'a>(
  raw_cap: &'a str,
  healthy_ready: u32,
  raw_max_queued: &'a str,
  queued_heavy_runs: Option<u32>,
) -> Budget {
  Budget::new(DynamicWipInput {
    raw_cap,
    raw_boost_max_ready: "",
    raw_target_mq_depth: "",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready,
    blocked_ready: 0,
    raw_max_queued,
    queued_heavy_runs,
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  })
}

#[test]
fn budget_parsing_and_saturation() {
  assert_eq!(static_budget("", 0, "", Some(0)).cap(), Some(10));
  assert_eq!(static_budget("4294967295", 0, "", Some(0)).cap(), Some(u32::MAX));
  assert_eq!(static_budget("1", 2, "", Some(0)).admit(false), Verdict::AtCapacity);
  assert_eq!(static_budget("0", 0, "", Some(0)).admit(false), Verdict::AtCapacity);
  assert_eq!(static_budget("4294967296", 0, "", Some(0)).admit(false), Verdict::InvalidCap);
  assert_eq!(static_budget("", 0, "", Some(99)).backpressure_limit(), BackpressureLimit::Unlimited);
  assert_eq!(static_budget("", 0, "4294967295", Some(0)).backpressure_limit(), BackpressureLimit::Max(u32::MAX));
  assert_eq!(static_budget("", 0, "4294967296", Some(0)).backpressure_limit(), BackpressureLimit::Invalid);
}

#[test]
fn backpressure_gates_regular_drafts_and_preserves_exempt_priority() {
  let mut at_limit = static_budget("2", 0, "3", Some(3));
  assert!(!at_limit.is_backpressured());
  assert!(at_limit.needs_detail(false));
  assert_eq!(at_limit.admit(false), Verdict::WithinCap);
  assert_eq!(at_limit.queued_heavy_runs(), Some(4));
  assert!(at_limit.is_backpressured());
  assert!(!at_limit.needs_detail(false));
  assert_eq!(at_limit.admit(false), Verdict::Backpressure);
  assert!(at_limit.needs_detail(true));
  assert_eq!(at_limit.admit(true), Verdict::OutOfQuota);

  let mut max_zero = static_budget("5", 0, "0", Some(0));
  assert_eq!(max_zero.admit(true), Verdict::OutOfQuota);
  assert_eq!(max_zero.queued_heavy_runs(), Some(0));
  assert_eq!(max_zero.admit(false), Verdict::WithinCap);
  assert_eq!(max_zero.queued_heavy_runs(), Some(1));
  assert_eq!(max_zero.admit(false), Verdict::Backpressure);

  let mut headroom = static_budget("3", 0, "2", Some(1));
  assert_eq!(headroom.admit(false), Verdict::WithinCap);
  assert_eq!(headroom.queued_heavy_runs(), Some(2));
  assert_eq!(headroom.admit(false), Verdict::WithinCap);
  assert_eq!(headroom.queued_heavy_runs(), Some(3));
  assert_eq!(headroom.admit(false), Verdict::Backpressure);

  let mut over_limit = static_budget("2", 0, "3", Some(4));
  assert!(over_limit.is_backpressured());
  assert!(!over_limit.needs_detail(false));
  assert_eq!(over_limit.admit(false), Verdict::Backpressure);
  assert!(over_limit.needs_detail(true));
  assert_eq!(over_limit.admit(true), Verdict::OutOfQuota);

  let mut unavailable = static_budget("2", 0, "1", None);
  assert_eq!(unavailable.backpressure_limit(), BackpressureLimit::Unavailable);
  assert!(!unavailable.is_invalid());
  assert!(unavailable.is_backpressured());
  assert_eq!(unavailable.queued_heavy_runs(), None);
  assert!(!unavailable.needs_detail(false));
  assert_eq!(unavailable.admit(false), Verdict::Backpressure);
  assert!(unavailable.needs_detail(true));
  assert_eq!(unavailable.admit(true), Verdict::OutOfQuota);

  for bad in ["bad", "-1", "+1", "1.5", " 1", "4294967296"] {
    let mut invalid = static_budget("2", 0, bad, Some(0));
    assert!(invalid.is_invalid(), "{bad}");
    assert!(!invalid.needs_detail(false), "{bad}");
    assert_eq!(invalid.admit(false), Verdict::InvalidCap, "{bad}");
    assert!(invalid.needs_detail(true), "{bad}");
    assert_eq!(invalid.admit(true), Verdict::OutOfQuota, "{bad}");
  }
}

#[test]
fn pull_boost_expands_cap_when_mq_is_low_and_cruises_at_target() {
  let policy = PullBoostPolicy { base_cap: 3, boost_max_ready: 5, target_mq_depth: 4, hard_max_ready: 8 };
  assert_eq!(effective_ready_cap(policy, 0), 5);
  assert_eq!(effective_ready_cap(policy, 1), 5);
  assert_eq!(effective_ready_cap(policy, 2), 5);
  assert_eq!(effective_ready_cap(policy, 3), 4);
  assert_eq!(effective_ready_cap(policy, 4), 3);
  assert_eq!(effective_ready_cap(policy, 10), 3);

  // Zero base_cap remains an unconditional kill switch for regular promotions.
  let kill_switch = PullBoostPolicy { base_cap: 0, boost_max_ready: 5, target_mq_depth: 4, hard_max_ready: 8 };
  assert_eq!(effective_ready_cap(kill_switch, 0), 0);

  // Saturating arithmetic near u32::MAX stays bounded.
  let near_max = PullBoostPolicy {
    base_cap: u32::MAX - 1,
    boost_max_ready: u32::MAX,
    target_mq_depth: 10,
    hard_max_ready: u32::MAX,
  };
  assert_eq!(effective_ready_cap(near_max, 0), u32::MAX);

  // Monotonicity wrt mq_depth and bounds [base_cap, boost_max_ready].
  for mq1 in 0..=8 {
    let c1 = effective_ready_cap(policy, mq1);
    assert!((policy.base_cap..=policy.boost_max_ready).contains(&c1));
    for mq2 in mq1..=8 {
      let c2 = effective_ready_cap(policy, mq2);
      assert!(c2 <= c1, "mq1={mq1} mq2={mq2} c1={c1} c2={c2}");
    }
  }
}

#[test]
fn runner_headroom_enforces_resource_first_brake_and_per_admission_pacing() {
  assert_eq!(free_pr_runners(5, 2), 3);
  assert_eq!(free_pr_runners(2, 5), 0);

  // Even when mq_depth == 0 boosts effective_cap from 3 to 5, free_pr_runners <= min_free
  // (including at the exact threshold free == min_free) defers regular drafts so the reserve
  // is never breached, while exempt drafts still promote.
  for free in [1, 2] {
    let mut congested = Budget::new(DynamicWipInput {
      raw_cap: "3",
      raw_boost_max_ready: "5",
      raw_target_mq_depth: "4",
      raw_hard_max_ready: "",
      mq_depth: 0,
      healthy_ready: 0,
      blocked_ready: 0,
      raw_max_queued: "",
      queued_heavy_runs: Some(0),
      raw_min_free_pr_runners: "2",
      free_pr_runners: Some(free),
    });
    assert_eq!(congested.cap(), Some(5), "free={free}");
    assert_eq!(congested.headroom_limit(), RunnerHeadroomLimit::MinFree(2), "free={free}");
    assert_eq!(congested.free_pr_runners(), Some(free), "free={free}");
    assert!(congested.is_backpressured(), "free={free}");
    assert!(!congested.needs_detail(false), "free={free}");
    assert_eq!(congested.admit(false), Verdict::Backpressure, "free={free}");
    assert!(congested.needs_detail(true), "free={free}");
    assert_eq!(congested.admit(true), Verdict::OutOfQuota, "free={free}");
    assert_eq!(congested.free_pr_runners(), Some(free), "free={free}");
  }

  // MinFree(0) requires at least 1 free runner before admitting a regular draft.
  let mut zero_reserve_empty = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "",
    raw_target_mq_depth: "",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "0",
    free_pr_runners: Some(0),
  });
  assert!(zero_reserve_empty.is_backpressured());
  assert_eq!(zero_reserve_empty.admit(false), Verdict::Backpressure);
  assert_eq!(zero_reserve_empty.admit(true), Verdict::OutOfQuota);

  let mut zero_reserve_one = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "",
    raw_target_mq_depth: "",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "0",
    free_pr_runners: Some(1),
  });
  assert!(!zero_reserve_one.is_backpressured());
  assert_eq!(zero_reserve_one.admit(false), Verdict::WithinCap);
  assert_eq!(zero_reserve_one.free_pr_runners(), Some(0));
  assert!(zero_reserve_one.is_backpressured());
  assert_eq!(zero_reserve_one.admit(false), Verdict::Backpressure);

  // Uncongested with free == 5 > min_free == 2: admits at most 1 regular draft per reconcile
  // pass (collapsing local free_pr_runners to 0) so multi-job fraktor-pr fan-out cannot
  // oversubscribe the runner pool, and a subsequent refresh cannot reopen headroom in the same tick.
  let mut paced = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "4",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "2",
    free_pr_runners: Some(5),
  });
  assert_eq!(paced.cap(), Some(5));
  assert_eq!(paced.remaining(), 5);
  assert_eq!(paced.admit(false), Verdict::WithinCap);
  assert_eq!(paced.free_pr_runners(), Some(0));
  assert!(paced.is_backpressured());
  assert!(!paced.needs_detail(false));
  assert_eq!(paced.admit(false), Verdict::Backpressure);
  paced.refresh(Some(0), Some(0), Some(10));
  assert_eq!(paced.free_pr_runners(), Some(0));
  assert_eq!(paced.admit(false), Verdict::Backpressure);
  assert_eq!(paced.admit(true), Verdict::OutOfQuota);

  // Mid-reconcile refresh catches MQ recovery, external queued spikes, and runner drops after an exempt promotion.
  let mut refreshed = Budget::new(DynamicWipInput {
    raw_cap: "1",
    raw_boost_max_ready: "3",
    raw_target_mq_depth: "2",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "2",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "2",
    free_pr_runners: Some(4),
  });
  assert!(refreshed.has_pull_boost());
  assert_eq!(refreshed.admit(true), Verdict::OutOfQuota);
  refreshed.refresh(Some(2), Some(1), Some(2));
  assert_eq!(refreshed.cap(), Some(1));
  assert_eq!(refreshed.remaining(), 1);
  assert_eq!(refreshed.queued_heavy_runs(), Some(1));
  assert_eq!(refreshed.free_pr_runners(), Some(2));
  assert!(refreshed.is_backpressured());
  assert_eq!(refreshed.admit(false), Verdict::Backpressure);

  // Pull-boost refresh shrinks remaining budget after 1 regular promotion when MQ recovers.
  let mut mq_recovered = Budget::new(DynamicWipInput {
    raw_cap: "1",
    raw_boost_max_ready: "3",
    raw_target_mq_depth: "2",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "2",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  assert_eq!(mq_recovered.admit(false), Verdict::WithinCap);
  assert_eq!(mq_recovered.remaining(), 2);
  assert_eq!(mq_recovered.queued_heavy_runs(), Some(1));
  // Lower observed queued count must not erase the local reservation.
  mq_recovered.refresh(Some(0), Some(0), None);
  assert_eq!(mq_recovered.queued_heavy_runs(), Some(1));
  // MQ recovery to target collapses cap to base_cap=1, leaving 1 - 1 = 0 remaining.
  mq_recovered.refresh(Some(2), Some(1), None);
  assert_eq!(mq_recovered.cap(), Some(1));
  assert_eq!(mq_recovered.remaining(), 0);
  assert_eq!(mq_recovered.admit(false), Verdict::AtCapacity);

  // Unavailable runner headroom fails closed to Backpressure for regular drafts, allows exempt.
  let mut unavailable = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "4",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "2",
    free_pr_runners: None,
  });
  assert_eq!(unavailable.headroom_limit(), RunnerHeadroomLimit::Unavailable);
  assert!(!unavailable.is_invalid());
  assert!(unavailable.is_backpressured());
  assert_eq!(unavailable.free_pr_runners(), None);
  assert_eq!(unavailable.admit(false), Verdict::Backpressure);
  assert_eq!(unavailable.admit(true), Verdict::OutOfQuota);
}

#[test]
fn invalid_dynamic_wip_configs_fail_closed_and_allow_exempt() {
  // boost_max_ready < base_cap is rejected as InvalidCap.
  let mut inverted = Budget::new(DynamicWipInput {
    raw_cap: "5",
    raw_boost_max_ready: "3",
    raw_target_mq_depth: "4",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  assert!(inverted.is_invalid());
  assert_eq!(inverted.cap(), None);
  assert_eq!(inverted.admit(false), Verdict::InvalidCap);
  assert_eq!(inverted.admit(true), Verdict::OutOfQuota);

  // hard_max_ready < boost_max_ready is rejected as InvalidCap.
  let mut inverted_hard = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "4",
    raw_hard_max_ready: "4",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  assert!(inverted_hard.is_invalid());
  assert_eq!(inverted_hard.cap(), None);
  assert_eq!(inverted_hard.admit(false), Verdict::InvalidCap);
  assert_eq!(inverted_hard.admit(true), Verdict::OutOfQuota);

  for bad in ["bad", "-1", "+1", "1.5", " 2", "4294967296"] {
    for (boost, target, hard, min_free) in
      [(bad, "4", "", ""), ("5", bad, "", ""), ("5", "4", bad, ""), ("5", "4", "", bad)]
    {
      let mut invalid = Budget::new(DynamicWipInput {
        raw_cap: "3",
        raw_boost_max_ready: boost,
        raw_target_mq_depth: target,
        raw_hard_max_ready: hard,
        mq_depth: 0,
        healthy_ready: 0,
        blocked_ready: 0,
        raw_max_queued: "",
        queued_heavy_runs: Some(0),
        raw_min_free_pr_runners: min_free,
        free_pr_runners: Some(4),
      });
      assert!(invalid.is_invalid(), "{boost}/{target}/{hard}/{min_free}");
      assert!(!invalid.needs_detail(false), "{boost}/{target}/{hard}/{min_free}");
      assert_eq!(invalid.admit(false), Verdict::InvalidCap, "{boost}/{target}/{hard}/{min_free}");
      assert!(invalid.needs_detail(true), "{boost}/{target}/{hard}/{min_free}");
      assert_eq!(invalid.admit(true), Verdict::OutOfQuota, "{boost}/{target}/{hard}/{min_free}");
    }
  }

  // Half-configured pull-boost holds safely at base_cap without error.
  let only_boost = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  assert!(!only_boost.is_invalid());
  assert_eq!(only_boost.cap(), Some(3));
  assert_eq!(only_boost.hard_max_ready(), Some(5 + DEFAULT_BLOCKED_ALLOWANCE));

  let only_target = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "",
    raw_target_mq_depth: "4",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  assert!(!only_target.is_invalid());
  assert_eq!(only_target.cap(), Some(3));
  assert_eq!(only_target.hard_max_ready(), Some(3 + DEFAULT_BLOCKED_ALLOWANCE));
}

#[test]
fn mq_depth_refresh_failure_defers_regular_and_preserves_exempt() {
  let mut unlimited = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "2",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  assert_eq!(unlimited.admit(false), Verdict::WithinCap);
  assert_eq!(unlimited.remaining(), 4);
  unlimited.refresh(None, None, None);
  assert_eq!(unlimited.cap(), Some(3));
  assert_eq!(unlimited.remaining(), 0);
  assert_eq!(unlimited.backpressure_limit(), BackpressureLimit::Unavailable);
  assert!(unlimited.is_backpressured());
  assert!(!unlimited.needs_detail(false));
  assert_eq!(unlimited.admit(false), Verdict::Backpressure);
  assert!(unlimited.needs_detail(true));
  assert_eq!(unlimited.admit(true), Verdict::OutOfQuota);

  let mut with_bp = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "2",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "5",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  assert_eq!(with_bp.admit(false), Verdict::WithinCap);
  with_bp.refresh(None, Some(1), None);
  assert_eq!(with_bp.backpressure_limit(), BackpressureLimit::Unavailable);
  assert_eq!(with_bp.remaining(), 0);
  assert!(!with_bp.needs_detail(false));
  assert_eq!(with_bp.admit(false), Verdict::Backpressure);
  assert_eq!(with_bp.admit(true), Verdict::OutOfQuota);

  let mut invalid_bp = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "2",
    raw_hard_max_ready: "",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 0,
    raw_max_queued: "bad",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  invalid_bp.refresh(None, None, None);
  assert_eq!(invalid_bp.backpressure_limit(), BackpressureLimit::Invalid);
  assert_eq!(invalid_bp.admit(false), Verdict::InvalidCap);
  assert_eq!(invalid_bp.admit(true), Verdict::OutOfQuota);
}

#[test]
fn blocked_ready_accounting_and_hard_max_ready_prevent_starvation_while_staying_bounded() {
  assert_eq!(default_hard_max_ready(5), 5 + DEFAULT_BLOCKED_ALLOWANCE);
  assert_eq!(default_hard_max_ready(u32::MAX), u32::MAX);

  // Classify Ready PR slots: queued/exempt always Exempt; conflicting/unresolved/failed are Blocked
  // even if checks look green; clean green is Exempt; clean in-progress is Healthy.
  assert_eq!(classify_ready_slot(true, false, false, true, true, true), ReadySlot::Exempt);
  assert_eq!(classify_ready_slot(false, true, false, true, true, true), ReadySlot::Exempt);
  assert_eq!(classify_ready_slot(false, false, true, true, false, false), ReadySlot::Blocked);
  assert_eq!(classify_ready_slot(false, false, true, false, true, false), ReadySlot::Blocked);
  assert_eq!(classify_ready_slot(false, false, false, false, false, true), ReadySlot::Blocked);
  assert_eq!(classify_ready_slot(false, false, true, false, false, false), ReadySlot::Exempt);
  assert_eq!(classify_ready_slot(false, false, false, false, false, false), ReadySlot::Healthy);

  // 3 blocked Ready PRs with base_cap=3, hard_max_ready=6: healthy_ready=0 < 3 and total=3 < 6,
  // so up to 3 clean Draft PRs can be promoted without starving the Merge Queue.
  let policy = PullBoostPolicy { base_cap: 3, boost_max_ready: 5, target_mq_depth: 4, hard_max_ready: 6 };
  assert_eq!(remaining_budget(policy, 4, 0, 3), 3);
  assert_eq!(remaining_budget(policy, 0, 0, 3), 3);
  assert_eq!(remaining_budget(policy, 0, 1, 3), 2);
  assert_eq!(remaining_budget(policy, 0, 0, 6), 0);
  assert_eq!(remaining_budget(policy, 0, 0, 10), 0);

  let mut non_starved = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "4",
    raw_hard_max_ready: "6",
    mq_depth: 0,
    healthy_ready: 1,
    blocked_ready: 3,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  assert_eq!(non_starved.cap(), Some(5));
  assert_eq!(non_starved.hard_max_ready(), Some(6));
  assert_eq!(non_starved.healthy_ready(), 1);
  assert_eq!(non_starved.blocked_ready(), 3);
  // healthy room = 5 - 1 = 4, total room = 6 - (1 + 3) = 2 -> remaining = 2.
  assert_eq!(non_starved.remaining(), 2);
  assert_eq!(non_starved.admit(false), Verdict::WithinCap);
  assert_eq!(non_starved.admit(false), Verdict::WithinCap);
  assert_eq!(non_starved.remaining(), 0);
  assert_eq!(non_starved.admit(false), Verdict::AtCapacity);
  assert_eq!(non_starved.admit(true), Verdict::OutOfQuota);

  // Mid-reconcile refresh preserves blocked_ready and shrinks budget when MQ recovers.
  let mut refresh_blocked = Budget::new(DynamicWipInput {
    raw_cap: "2",
    raw_boost_max_ready: "4",
    raw_target_mq_depth: "2",
    raw_hard_max_ready: "6",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 3,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  // healthy room = 4, total room = 6 - 3 = 3 -> remaining = 3.
  assert_eq!(refresh_blocked.remaining(), 3);
  assert_eq!(refresh_blocked.admit(false), Verdict::WithinCap);
  // After 1 regular admission: healthy_total=1, blocked=3. MQ recovers to 2 -> eff_cap=2 ->
  // healthy room = 2 - 1 = 1, total room = 6 - 4 = 2 -> remaining = 1.
  refresh_blocked.refresh(Some(2), None, None);
  assert_eq!(refresh_blocked.cap(), Some(2));
  assert_eq!(refresh_blocked.remaining(), 1);
  assert_eq!(refresh_blocked.admit(false), Verdict::WithinCap);
  assert_eq!(refresh_blocked.admit(false), Verdict::AtCapacity);

  // Runner headroom still blocks regular Drafts even when blocked Ready PRs leave capacity open.
  let mut headroom_guarded = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "4",
    raw_hard_max_ready: "8",
    mq_depth: 0,
    healthy_ready: 0,
    blocked_ready: 3,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "2",
    free_pr_runners: Some(2),
  });
  assert_eq!(headroom_guarded.remaining(), 5);
  assert!(headroom_guarded.is_backpressured());
  assert_eq!(headroom_guarded.admit(false), Verdict::Backpressure);
  assert_eq!(headroom_guarded.admit(true), Verdict::OutOfQuota);
}

#[test]
fn priority_prefers_exempt_then_non_overlapping_then_oldest() {
  let mut items = [
    Priority::new(false, true, "2026-01-01T00:00:00Z", 1),
    Priority::new(false, false, "2026-01-02T00:00:00Z", 2),
    Priority::new(false, false, "2026-01-01T12:00:00Z", 3),
    Priority::new(true, true, "2026-01-05T00:00:00Z", 4),
    Priority::new(true, false, "2026-01-06T00:00:00Z", 5),
    Priority::new(false, true, "2026-01-01T00:00:00Z", 0),
  ];
  items.sort_unstable();
  let order: Vec<u64> = items.iter().map(|p| p.number).collect();
  assert_eq!(order, vec![5, 4, 3, 2, 0, 1]);
  assert!(!items[2].overlaps_ready());
  assert!(items[4].overlaps_ready());
}
