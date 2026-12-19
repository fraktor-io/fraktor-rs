// SPDX-License-Identifier: Apache-2.0
use pr_readiness_domain::{merge_group_decide, MergeGroupOutcome};

#[test]
fn invalid_event_refuses_for_any_evidence() {
  for evidence_read in [false, true] {
    assert_eq!(merge_group_decide(false, evidence_read), MergeGroupOutcome::Refuse);
  }
}

#[test]
fn unreadable_evidence_publishes_error() {
  assert_eq!(merge_group_decide(true, false), MergeGroupOutcome::PublishError);
}

#[test]
fn publish_requires_valid_event_and_readable_evidence() {
  for event_valid in [false, true] {
    for evidence_read in [false, true] {
      assert_eq!(
        merge_group_decide(event_valid, evidence_read) == MergeGroupOutcome::Publish,
        event_valid && evidence_read,
        "event_valid={event_valid} evidence_read={evidence_read}"
      );
    }
  }
}
