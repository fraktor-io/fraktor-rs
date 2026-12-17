// SPDX-License-Identifier: Apache-2.0
use check_domain::{
  cache_write_allowed, inventory_parity, release, CheckPlan, EventKind, InventoryComparison, LaneAssignment, Platform,
  Presence,
};

#[test]
fn rejects_lost_ignore() {
  assert_eq!(inventory_parity(Presence::Ignored, Presence::Selected), InventoryComparison::IgnoredMismatch);
}

#[test]
fn plan_is_an_exact_partition() {
  let mut all = 0;
  for lane in [LaneAssignment::Tests, LaneAssignment::Lints] {
    let steps: Vec<_> = CheckPlan::REQUIRED.into_iter().filter(|s| CheckPlan::lane(*s) == lane).collect();
    assert!(CheckPlan::complete(lane, &steps));
    all += steps.len();
    for i in 0..steps.len() {
      let mut v = steps.clone();
      v.remove(i);
      assert!(!CheckPlan::complete(lane, &v));
      v.push(v[0]);
      assert!(!CheckPlan::complete(lane, &v));
    }
  }
  assert_eq!(all, 24);
}
#[test]
fn unsupported_platform_has_no_download() {
  assert!(release(Platform::Unsupported).is_none());
  for p in [Platform::Darwin, Platform::LinuxArm64, Platform::LinuxX64] {
    assert_eq!(release(p).unwrap().sha256.len(), 64);
  }
}
#[test]
fn only_main_push_writes_cache() {
  for event in [EventKind::Dispatch, EventKind::MergeGroup, EventKind::Push, EventKind::PullRequest] {
    assert!(!cache_write_allowed(event, false));
    assert_eq!(cache_write_allowed(event, true), event == EventKind::Push);
  }
}
