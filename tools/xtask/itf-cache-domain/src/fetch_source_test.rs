// SPDX-License-Identifier: Apache-2.0
use super::{advance, source_verdict, SourceFacts, SourceVerdict};

#[test]
fn the_bucket_comes_before_the_mirror_and_offline_before_both() {
  let verdict = |already_local, offline, s3_available, mirror_available| {
    source_verdict(SourceFacts { already_local, offline, s3_available, mirror_available })
  };
  for (s3, mirror) in [(false, false), (false, true), (true, false), (true, true)] {
    assert_eq!(verdict(true, false, s3, mirror), SourceVerdict::NoOp);
    assert_eq!(verdict(true, true, s3, mirror), SourceVerdict::NoOp);
    assert_eq!(verdict(false, true, s3, mirror), SourceVerdict::FailMissing);
  }
  assert_eq!(verdict(false, false, true, true), SourceVerdict::FetchS3);
  assert_eq!(verdict(false, false, true, false), SourceVerdict::FetchS3);
  assert_eq!(verdict(false, false, false, true), SourceVerdict::FetchMirror);
  assert_eq!(verdict(false, false, false, false), SourceVerdict::FailMissing);
}

#[test]
fn an_incomplete_bucket_leads_to_the_mirror_and_then_to_a_failure() {
  let facts =
    SourceFacts { already_local: false, offline: false, s3_available: true, mirror_available: true };
  let after_s3 = advance(facts, source_verdict(facts), false);
  assert_eq!(after_s3, SourceFacts { s3_available: false, ..facts });
  let after_mirror = advance(after_s3, source_verdict(after_s3), false);
  assert_eq!(after_mirror, SourceFacts { s3_available: false, mirror_available: false, ..facts });
  assert_eq!(source_verdict(after_mirror), SourceVerdict::FailMissing);
  assert_eq!(source_verdict(advance(facts, SourceVerdict::FetchS3, true)), SourceVerdict::NoOp);
}
