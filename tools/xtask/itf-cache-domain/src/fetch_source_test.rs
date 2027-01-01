// SPDX-License-Identifier: Apache-2.0
use super::{source_verdict, SourceFacts, SourceVerdict};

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
