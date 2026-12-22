// SPDX-License-Identifier: Apache-2.0
use super::{MedianRise, PairCount, SampleCount};

/// What counting the baseline and the latest runs of one metric found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Evidence {
  /// Runs in the baseline.
  pub baseline: SampleCount,
  /// Runs in the latest window.
  pub latest: SampleCount,
  /// Pairs whose latest run took longer than the baseline run.
  pub slower_pairs: PairCount,
  /// Pairs whose latest run took less than 1.2 times the baseline run.
  pub within_pairs: PairCount,
  /// How far the median of the latest runs rose above the median of the baseline.
  pub median_rise: MedianRise,
}
