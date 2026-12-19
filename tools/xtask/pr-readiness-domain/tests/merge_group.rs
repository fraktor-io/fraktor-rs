// SPDX-License-Identifier: Apache-2.0
use pr_readiness_domain::{
  merge_group_after_read, merge_group_decide, MergeGroupOutcome, MergeGroupRead, Verdict, MERGE_GROUP_READS,
};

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

#[test]
fn pending_reads_again_only_while_reads_remain() {
  for read in 1..=MERGE_GROUP_READS + 1 {
    let expected = if read < MERGE_GROUP_READS { MergeGroupRead::ReadAgain } else { MergeGroupRead::Fail };
    assert_eq!(merge_group_after_read(Verdict::Pending, read), expected, "read={read}");
  }
}

#[test]
fn settled_verdicts_never_read_again() {
  for read in 1..=MERGE_GROUP_READS {
    assert_eq!(merge_group_after_read(Verdict::Success, read), MergeGroupRead::Publish, "read={read}");
    assert_eq!(merge_group_after_read(Verdict::Failure, read), MergeGroupRead::Publish, "read={read}");
    assert_eq!(merge_group_after_read(Verdict::Error, read), MergeGroupRead::Fail, "read={read}");
  }
}
