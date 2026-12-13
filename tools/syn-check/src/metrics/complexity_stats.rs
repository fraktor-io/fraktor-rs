// SPDX-License-Identifier: Apache-2.0

//! Distribution summary for one complexity dimension (cyclomatic or cognitive).

/// Distribution summary for one complexity dimension (cyclomatic or cognitive).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ComplexityStats {
  pub max: usize,
  pub p95: f64,
  pub p99: f64,
  pub mean: f64,
  pub sum: usize,
  pub over_15: usize,
  pub over_25: usize,
}
