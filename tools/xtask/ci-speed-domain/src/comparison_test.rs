// SPDX-License-Identifier: Apache-2.0
use super::{judge, Evidence, MedianRise, PairCount, Reading, SampleCount, Verdict};

fn verdict(runs: (u8, u8), slower_pairs: u16, within_pairs: u16, median_rise: MedianRise) -> Verdict {
  judge(Reading::Read(Evidence {
    baseline: SampleCount::new(runs.0).unwrap(),
    latest: SampleCount::new(runs.1).unwrap(),
    slower_pairs: PairCount::new(slower_pairs).unwrap(),
    within_pairs: PairCount::new(within_pairs).unwrap(),
    median_rise,
  }))
}

#[test]
fn unreadable_records_stay_unreadable() {
  assert_eq!(judge(Reading::Unreadable), Verdict::Unreadable);
}

#[test]
fn both_sides_need_thirty_runs() {
  for runs in [(29, 30), (30, 29), (0, 0)] {
    assert_eq!(verdict(runs, 1800, 1800, MedianRise::AtLeastLimit), Verdict::Insufficient, "{runs:?}");
  }
}

#[test]
fn slower_needs_the_median_and_the_rank_test() {
  let full = (30, 30);
  assert_eq!(verdict(full, 1216, 0, MedianRise::AtLeastLimit), Verdict::Slower);
  assert_eq!(verdict(full, 1215, 0, MedianRise::AtLeastLimit), Verdict::Inconclusive);
  assert_eq!(verdict(full, 1800, 0, MedianRise::BelowLimit), Verdict::Inconclusive);
}

#[test]
fn slower_comes_before_within_margin() {
  let full = (30, 30);
  assert_eq!(verdict(full, 1216, 1216, MedianRise::AtLeastLimit), Verdict::Slower);
  assert_eq!(verdict(full, 1215, 1216, MedianRise::AtLeastLimit), Verdict::WithinMargin);
  assert_eq!(verdict(full, 1215, 1215, MedianRise::AtLeastLimit), Verdict::Inconclusive);
}

#[test]
fn counts_above_two_full_sides_are_rejected() {
  assert_eq!(SampleCount::new(31), None);
  assert_eq!(PairCount::new(1801), None);
}
