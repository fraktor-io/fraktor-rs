// SPDX-License-Identifier: Apache-2.0

#[test]
fn budget_parsing_and_saturation() {
  use draft_ready_domain::admission::{BackpressureLimit, Budget, Verdict};
  assert_eq!(Budget::new("", 0, "", Some(0)).cap(), Some(10));
  assert_eq!(Budget::new("4294967295", 0, "", Some(0)).cap(), Some(u32::MAX));
  assert_eq!(Budget::new("1", 2, "", Some(0)).admit(false), Verdict::AtCapacity);
  assert_eq!(Budget::new("0", 0, "", Some(0)).admit(false), Verdict::AtCapacity);
  assert_eq!(Budget::new("4294967296", 0, "", Some(0)).admit(false), Verdict::InvalidCap);
  assert_eq!(Budget::new("", 0, "", Some(99)).backpressure_limit(), BackpressureLimit::Unlimited);
  assert_eq!(Budget::new("", 0, "4294967295", Some(0)).backpressure_limit(), BackpressureLimit::Max(u32::MAX));
  assert_eq!(Budget::new("", 0, "4294967296", Some(0)).backpressure_limit(), BackpressureLimit::Invalid);
}

#[test]
fn backpressure_gates_regular_drafts_and_preserves_exempt_priority() {
  use draft_ready_domain::admission::{BackpressureLimit, Budget, Verdict};
  let mut at_limit = Budget::new("2", 0, "3", Some(3));
  assert!(!at_limit.is_backpressured());
  assert!(at_limit.needs_detail(false));
  assert_eq!(at_limit.admit(false), Verdict::WithinCap);
  assert_eq!(at_limit.queued_heavy_runs(), Some(4));
  assert!(at_limit.is_backpressured());
  assert!(!at_limit.needs_detail(false));
  assert_eq!(at_limit.admit(false), Verdict::Backpressure);
  assert!(at_limit.needs_detail(true));
  assert_eq!(at_limit.admit(true), Verdict::OutOfQuota);

  let mut max_zero = Budget::new("5", 0, "0", Some(0));
  assert_eq!(max_zero.admit(true), Verdict::OutOfQuota);
  assert_eq!(max_zero.queued_heavy_runs(), Some(0));
  assert_eq!(max_zero.admit(false), Verdict::WithinCap);
  assert_eq!(max_zero.queued_heavy_runs(), Some(1));
  assert_eq!(max_zero.admit(false), Verdict::Backpressure);

  let mut headroom = Budget::new("3", 0, "2", Some(1));
  assert_eq!(headroom.admit(false), Verdict::WithinCap);
  assert_eq!(headroom.queued_heavy_runs(), Some(2));
  assert_eq!(headroom.admit(false), Verdict::WithinCap);
  assert_eq!(headroom.queued_heavy_runs(), Some(3));
  assert_eq!(headroom.admit(false), Verdict::Backpressure);

  let mut over_limit = Budget::new("2", 0, "3", Some(4));
  assert!(over_limit.is_backpressured());
  assert!(!over_limit.needs_detail(false));
  assert_eq!(over_limit.admit(false), Verdict::Backpressure);
  assert!(over_limit.needs_detail(true));
  assert_eq!(over_limit.admit(true), Verdict::OutOfQuota);

  let mut unavailable = Budget::new("2", 0, "1", None);
  assert_eq!(unavailable.backpressure_limit(), BackpressureLimit::Unavailable);
  assert!(!unavailable.is_invalid());
  assert!(unavailable.is_backpressured());
  assert_eq!(unavailable.queued_heavy_runs(), None);
  assert!(!unavailable.needs_detail(false));
  assert_eq!(unavailable.admit(false), Verdict::Backpressure);
  assert!(unavailable.needs_detail(true));
  assert_eq!(unavailable.admit(true), Verdict::OutOfQuota);

  for bad in ["bad", "-1", "+1", "1.5", " 1", "4294967296"] {
    let mut invalid = Budget::new("2", 0, bad, Some(0));
    assert!(invalid.is_invalid(), "{bad}");
    assert!(!invalid.needs_detail(false), "{bad}");
    assert_eq!(invalid.admit(false), Verdict::InvalidCap, "{bad}");
    assert!(invalid.needs_detail(true), "{bad}");
    assert_eq!(invalid.admit(true), Verdict::OutOfQuota, "{bad}");
  }
}
