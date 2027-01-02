// SPDX-License-Identifier: Apache-2.0
use super::{advance, source_verdict, SourceFacts, SourceVerdict};

/// Every source is left, and two traces may be written by Quint.
const ALL: SourceFacts = SourceFacts {
  already_local:    false,
  offline:          false,
  s3_available:     true,
  mirror_available: true,
  seed_available:   true,
  may_generate:     true,
};

#[test]
fn a_gap_leads_through_every_source_in_order_and_then_to_a_failure() {
  let mut facts = ALL;
  for asked in [SourceVerdict::FetchS3, SourceVerdict::FetchMirror, SourceVerdict::SeedMirror, SourceVerdict::Generate]
  {
    assert_eq!(source_verdict(facts), asked);
    facts = advance(facts, asked, false);
  }
  assert_eq!(source_verdict(facts), SourceVerdict::FailMissing);
}

#[test]
fn offline_only_quint_is_left_and_only_with_consent() {
  let offline = SourceFacts { offline: true, ..ALL };
  assert_eq!(source_verdict(offline), SourceVerdict::Generate);
  assert_eq!(source_verdict(SourceFacts { may_generate: false, ..offline }), SourceVerdict::FailMissing);
  assert_eq!(source_verdict(advance(offline, SourceVerdict::Generate, false)), SourceVerdict::FailMissing);
}

#[test]
fn a_source_that_fills_the_gap_ends_the_fetch() {
  for asked in [SourceVerdict::FetchS3, SourceVerdict::FetchMirror, SourceVerdict::SeedMirror, SourceVerdict::Generate]
  {
    assert_eq!(source_verdict(advance(ALL, asked, true)), SourceVerdict::NoOp, "{asked:?}");
  }
}
