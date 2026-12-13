// SPDX-License-Identifier: Apache-2.0

//! Aggregated metrics for one `(crate, scope)` bucket or an overall scope total.

use super::{complexity_stats::ComplexityStats, scope::Scope};

/// Aggregated metrics for one `(crate, scope)` bucket or an overall scope total.
#[derive(Debug, Clone, PartialEq)]
pub struct BucketSummary {
  pub crate_name: String,
  pub scope: Scope,
  pub function_count: usize,
  pub cyclomatic: ComplexityStats,
  pub cognitive: ComplexityStats,
  pub max_file_lines: usize,
  pub files_over_1000: usize,
  pub total_lines: usize,
  pub total_sloc: usize,
}
