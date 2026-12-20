// SPDX-License-Identifier: Apache-2.0
use check_domain::{
  bind, cache_write_allowed, inventory_parity, release, Attempt, CheckPlan, CommitSha, EventKind, InventoryComparison,
  LaneAssignment, Platform, Presence, Run, Status,
};

#[test]
fn rejects_lost_ignore() {
  assert_eq!(inventory_parity(Presence::Ignored, Presence::Selected), InventoryComparison::IgnoredMismatch);
}

#[test]
fn plan_is_an_exact_partition() {
  let mut all = 0;
  for lane in [LaneAssignment::Tests, LaneAssignment::Lints, LaneAssignment::Tools] {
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
fn only_main_push_or_schedule_writes_cache() {
  for event in
    [EventKind::Dispatch, EventKind::MergeGroup, EventKind::Push, EventKind::PullRequest, EventKind::Schedule]
  {
    assert!(!cache_write_allowed(event, false));
    assert_eq!(cache_write_allowed(event, true), matches!(event, EventKind::Push | EventKind::Schedule));
  }
}

#[test]
fn a_receipt_binds_only_to_a_run_of_its_own_event() {
  let run = |event| Run { event, attempt: Attempt(1), sha: CommitSha(7, 7), id: 321 };
  let events =
    [EventKind::Dispatch, EventKind::MergeGroup, EventKind::Push, EventKind::PullRequest, EventKind::Schedule];
  for expected in events {
    for actual in events {
      let bound = bind(run(expected), run(actual), Status::Pass);
      assert_eq!(bound, if expected == actual { Status::Pass } else { Status::Stale }, "{expected:?} {actual:?}");
    }
  }
}
