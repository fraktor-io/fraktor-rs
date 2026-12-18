// SPDX-License-Identifier: Apache-2.0
use cohesion_domain::{FIRST_BURN_DOWN, LAST_BURN_DOWN, Tracking, track};

fn judge(issue: Option<u32>, closed: bool) -> Tracking {
  track(issue, FIRST_BURN_DOWN, LAST_BURN_DOWN, closed)
}

#[test]
fn only_an_open_burn_down_issue_passes() {
  for id in FIRST_BURN_DOWN..=LAST_BURN_DOWN {
    assert_eq!(judge(Some(id), false), Tracking::Open);
    assert_eq!(judge(Some(id), true), Tracking::Closed);
  }
  for closed in [false, true] {
    assert_eq!(judge(None, closed), Tracking::Missing);
    for id in [0, 1078, FIRST_BURN_DOWN - 1, LAST_BURN_DOWN + 1, 1086, u32::MAX] {
      assert_eq!(judge(Some(id), closed), Tracking::Outside, "#{id}");
    }
  }
}
