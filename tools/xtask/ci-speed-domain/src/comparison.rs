// SPDX-License-Identifier: Apache-2.0
//! Compares the latest runs of one metric with its baseline.

mod evidence;
mod median_rise;
mod pair_count;
mod reading;
mod sample_count;
#[cfg(test)]
#[path = "comparison_test.rs"]
mod tests;
mod verdict;

pub use evidence::Evidence;
pub use median_rise::MedianRise;
pub use pair_count::PairCount;
pub use reading::Reading;
pub use sample_count::SampleCount;
pub use verdict::Verdict;

/// Judges the latest runs against the baseline.
///
/// Both sides need all [`SampleCount::FULL`] runs. `Slower` needs the median rise and the rank test
/// together, and it takes precedence over `WithinMargin`.
pub const fn judge(reading: Reading) -> Verdict {
  let evidence = match reading {
    | Reading::Unreadable => return Verdict::Unreadable,
    | Reading::Read(evidence) => evidence,
  };
  if !evidence.baseline.is_full() || !evidence.latest.is_full() {
    return Verdict::Insufficient;
  }
  if evidence.median_rise.reaches_limit() && evidence.slower_pairs.is_significant() {
    return Verdict::Slower;
  }
  if evidence.within_pairs.is_significant() {
    return Verdict::WithinMargin;
  }
  Verdict::Inconclusive
}
