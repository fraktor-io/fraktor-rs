// SPDX-License-Identifier: Apache-2.0

//! Full report produced by `syn-check metrics`.

use std::time::Duration;

use super::{bucket_summary::BucketSummary, function_metric::FunctionMetric};
use crate::parse_failure::ParseFailure;

/// Full report produced by `syn-check metrics`.
#[derive(Debug)]
pub struct MetricsReport {
  pub repo: String,
  pub files_analyzed: usize,
  pub parse_failures: Vec<ParseFailure>,
  pub summaries: Vec<BucketSummary>,
  pub prod_total: BucketSummary,
  pub test_total: BucketSummary,
  pub worst_functions: Vec<FunctionMetric>,
  pub elapsed: Duration,
}
