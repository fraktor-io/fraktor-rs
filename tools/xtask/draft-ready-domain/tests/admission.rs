// SPDX-License-Identifier: Apache-2.0

#[test]
fn budget_parsing_and_saturation() {
  use draft_ready_domain::admission::{BackpressureLimit, Budget, Verdict};
  assert_eq!(Budget::new("", 0, "", 0).cap(), Some(10));
  assert_eq!(Budget::new("4294967295", 0, "", 0).cap(), Some(u32::MAX));
  assert_eq!(Budget::new("1", 2, "", 0).admit(false), Verdict::AtCapacity);
  assert_eq!(Budget::new("0", 0, "", 0).admit(false), Verdict::AtCapacity);
  assert_eq!(Budget::new("4294967296", 0, "", 0).admit(false), Verdict::InvalidCap);
  assert_eq!(Budget::new("", 0, "", 99).backpressure_limit(), BackpressureLimit::Unlimited);
  assert_eq!(Budget::new("", 0, "4294967295", 0).backpressure_limit(), BackpressureLimit::Max(u32::MAX));
  assert_eq!(Budget::new("", 0, "4294967296", 0).backpressure_limit(), BackpressureLimit::Invalid);
}

#[test]
fn backpressure_gates_regular_drafts_and_preserves_exempt_priority() {
  use draft_ready_domain::admission::{Budget, Verdict};
  let mut at_limit = Budget::new("2", 0, "3", 3);
  assert!(!at_limit.is_backpressured());
  assert!(at_limit.needs_detail(false));
  assert_eq!(at_limit.admit(false), Verdict::WithinCap);

  let mut over_limit = Budget::new("2", 0, "3", 4);
  assert!(over_limit.is_backpressured());
  assert!(!over_limit.needs_detail(false));
  assert_eq!(over_limit.admit(false), Verdict::Backpressure);
  assert!(over_limit.needs_detail(true));
  assert_eq!(over_limit.admit(true), Verdict::OutOfQuota);

  for bad in ["bad", "-1", "+1", "1.5", " 1", "4294967296"] {
    let mut invalid = Budget::new("2", 0, bad, 0);
    assert!(invalid.is_invalid(), "{bad}");
    assert!(!invalid.needs_detail(false), "{bad}");
    assert_eq!(invalid.admit(false), Verdict::InvalidCap, "{bad}");
    assert!(invalid.needs_detail(true), "{bad}");
    assert_eq!(invalid.admit(true), Verdict::OutOfQuota, "{bad}");
  }
}
