// SPDX-License-Identifier: Apache-2.0

use draft_ready_domain::admission::{
  effective_ready_cap, free_pr_runners, BackpressureLimit, Budget, DynamicWipInput, PullBoostPolicy,
  RunnerHeadroomLimit, Verdict,
};

fn static_budget<'a>(raw_cap: &'a str, active: u32, raw_max_queued: &'a str, queued_heavy_runs: Option<u32>) -> Budget {
  Budget::new(DynamicWipInput {
    raw_cap,
    raw_boost_max_ready: "",
    raw_target_mq_depth: "",
    mq_depth: 0,
    active,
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
  let policy = PullBoostPolicy { base_cap: 3, boost_max_ready: 5, target_mq_depth: 4 };
  assert_eq!(effective_ready_cap(policy, 0), 5);
  assert_eq!(effective_ready_cap(policy, 1), 5);
  assert_eq!(effective_ready_cap(policy, 2), 5);
  assert_eq!(effective_ready_cap(policy, 3), 4);
  assert_eq!(effective_ready_cap(policy, 4), 3);
  assert_eq!(effective_ready_cap(policy, 10), 3);

  // Zero base_cap remains an unconditional kill switch for regular promotions.
  let kill_switch = PullBoostPolicy { base_cap: 0, boost_max_ready: 5, target_mq_depth: 4 };
  assert_eq!(effective_ready_cap(kill_switch, 0), 0);

  // Saturating arithmetic near u32::MAX stays bounded.
  let near_max = PullBoostPolicy { base_cap: u32::MAX - 1, boost_max_ready: u32::MAX, target_mq_depth: 10 };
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

  // Even when mq_depth == 0 boosts effective_cap from 3 to 5, insufficient free fraktor-pr
  // runners defers regular drafts while exempt drafts still promote.
  let mut congested = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "4",
    mq_depth: 0,
    active: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "2",
    free_pr_runners: Some(1),
  });
  assert_eq!(congested.cap(), Some(5));
  assert_eq!(congested.headroom_limit(), RunnerHeadroomLimit::MinFree(2));
  assert_eq!(congested.free_pr_runners(), Some(1));
  assert!(congested.is_backpressured());
  assert!(!congested.needs_detail(false));
  assert_eq!(congested.admit(false), Verdict::Backpressure);
  assert!(congested.needs_detail(true));
  assert_eq!(congested.admit(true), Verdict::OutOfQuota);
  assert_eq!(congested.free_pr_runners(), Some(1));

  // Uncongested with free == 3, min_free == 2: promotes 2 regular drafts (free 3 -> 2 -> 1),
  // then defers the 3rd with Backpressure without overshooting runner headroom.
  let mut paced = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "4",
    mq_depth: 0,
    active: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "2",
    free_pr_runners: Some(3),
  });
  assert_eq!(paced.cap(), Some(5));
  assert_eq!(paced.remaining(), 5);
  assert_eq!(paced.admit(false), Verdict::WithinCap);
  assert_eq!(paced.free_pr_runners(), Some(2));
  assert_eq!(paced.admit(false), Verdict::WithinCap);
  assert_eq!(paced.free_pr_runners(), Some(1));
  assert!(paced.is_backpressured());
  assert!(!paced.needs_detail(false));
  assert_eq!(paced.admit(false), Verdict::Backpressure);
  assert_eq!(paced.admit(true), Verdict::OutOfQuota);

  // Unavailable runner headroom fails closed to Backpressure for regular drafts, allows exempt.
  let mut unavailable = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "4",
    mq_depth: 0,
    active: 0,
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
    mq_depth: 0,
    active: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  assert!(inverted.is_invalid());
  assert_eq!(inverted.cap(), None);
  assert_eq!(inverted.admit(false), Verdict::InvalidCap);
  assert_eq!(inverted.admit(true), Verdict::OutOfQuota);

  for bad in ["bad", "-1", "+1", "1.5", " 2", "4294967296"] {
    for (boost, target, min_free) in [(bad, "4", ""), ("5", bad, ""), ("5", "4", bad)] {
      let mut invalid = Budget::new(DynamicWipInput {
        raw_cap: "3",
        raw_boost_max_ready: boost,
        raw_target_mq_depth: target,
        mq_depth: 0,
        active: 0,
        raw_max_queued: "",
        queued_heavy_runs: Some(0),
        raw_min_free_pr_runners: min_free,
        free_pr_runners: Some(4),
      });
      assert!(invalid.is_invalid(), "{boost}/{target}/{min_free}");
      assert!(!invalid.needs_detail(false), "{boost}/{target}/{min_free}");
      assert_eq!(invalid.admit(false), Verdict::InvalidCap, "{boost}/{target}/{min_free}");
      assert!(invalid.needs_detail(true), "{boost}/{target}/{min_free}");
      assert_eq!(invalid.admit(true), Verdict::OutOfQuota, "{boost}/{target}/{min_free}");
    }
  }

  // Half-configured pull-boost holds safely at base_cap without error.
  let only_boost = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "5",
    raw_target_mq_depth: "",
    mq_depth: 0,
    active: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  assert!(!only_boost.is_invalid());
  assert_eq!(only_boost.cap(), Some(3));

  let only_target = Budget::new(DynamicWipInput {
    raw_cap: "3",
    raw_boost_max_ready: "",
    raw_target_mq_depth: "4",
    mq_depth: 0,
    active: 0,
    raw_max_queued: "",
    queued_heavy_runs: Some(0),
    raw_min_free_pr_runners: "",
    free_pr_runners: None,
  });
  assert!(!only_target.is_invalid());
  assert_eq!(only_target.cap(), Some(3));
}
