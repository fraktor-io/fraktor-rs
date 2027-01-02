// SPDX-License-Identifier: Apache-2.0
//! The distribution columns of every benchmark table. `benchmarks/actor-compare` compiles this file
//! into `resource_compare` as well, so that both reports use one definition of each figure.

/// The names of the figures [`distribution`] returns, in the order of the columns.
pub(super) const DISTRIBUTION: [&str; 9] = ["min", "p50", "p75", "p90", "p95", "p99", "max", "mean", "stddev"];

/// The percentile at `p`%, by linear interpolation between the closest ranks: the value at rank
/// `(N - 1) * p / 100` of the sorted samples, counted from 0. Criterion uses the same definition.
pub(super) fn percentile(sorted: &[f64], p: f64) -> f64 {
  let last = sorted.len() - 1;
  let rank = last as f64 * p / 100.0;
  let below = rank as usize;
  let above = (below + 1).min(last);
  sorted[below] + (sorted[above] - sorted[below]) * (rank - below as f64)
}

/// The figures named by [`DISTRIBUTION`]. `stddev` is the standard deviation of a sample, with the
/// divisor `N - 1`, so it needs two samples; without any sample there is no figure at all.
pub(super) fn distribution(samples: &[f64]) -> [Option<f64>; 9] {
  if samples.is_empty() {
    return [None; 9];
  }
  let mut sorted = samples.to_vec();
  sorted.sort_by(f64::total_cmp);
  let n = sorted.len() as f64;
  let mean = sorted.iter().sum::<f64>() / n;
  let squares: f64 = sorted.iter().map(|sample| (sample - mean).powi(2)).sum();
  let stddev = (sorted.len() > 1).then(|| (squares / (n - 1.0)).sqrt());
  let at = |p| Some(percentile(&sorted, p));
  [at(0.0), at(50.0), at(75.0), at(90.0), at(95.0), at(99.0), at(100.0), Some(mean), stddev]
}
