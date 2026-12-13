// SPDX-License-Identifier: Apache-2.0

//! Aggregation of function and file metrics by `(crate, scope)` and worst-function ranking.

use std::collections::BTreeMap;

use super::{
  bucket_summary::BucketSummary, complexity_stats::ComplexityStats, file_metric::FileMetric,
  function_metric::FunctionMetric, scope::Scope,
};

/// Computes `(crate, scope)` summaries and overall `prod` / `test` totals.
pub fn aggregate(
  files: &[FileMetric],
  functions: &[FunctionMetric],
) -> (Vec<BucketSummary>, BucketSummary, BucketSummary) {
  let mut file_buckets: BTreeMap<(String, Scope), Vec<&FileMetric>> = BTreeMap::new();
  let mut fn_buckets: BTreeMap<(String, Scope), Vec<&FunctionMetric>> = BTreeMap::new();

  for file in files {
    file_buckets.entry((file.crate_name.clone(), file.scope)).or_default().push(file);
  }
  for func in functions {
    let key = (func.crate_name.clone(), func.scope);
    file_buckets.entry(key.clone()).or_default();
    fn_buckets.entry(key).or_default().push(func);
  }

  let summaries = file_buckets
    .into_iter()
    .map(|((crate_name, scope), bucket_files)| {
      let bucket_fns = fn_buckets.get(&(crate_name.clone(), scope)).map(Vec::as_slice).unwrap_or(&[]);
      build_bucket(crate_name, scope, &bucket_files, bucket_fns)
    })
    .collect();

  let prod_files: Vec<&FileMetric> = files.iter().filter(|f| f.scope == Scope::Prod).collect();
  let prod_fns: Vec<&FunctionMetric> = functions.iter().filter(|f| f.scope == Scope::Prod).collect();
  let prod_total = build_bucket("all".to_string(), Scope::Prod, &prod_files, &prod_fns);

  let test_files: Vec<&FileMetric> = files.iter().filter(|f| f.scope == Scope::Test).collect();
  let test_fns: Vec<&FunctionMetric> = functions.iter().filter(|f| f.scope == Scope::Test).collect();
  let test_total = build_bucket("all".to_string(), Scope::Test, &test_files, &test_fns);

  (summaries, prod_total, test_total)
}

/// Returns up to `limit` worst functions ordered by cognitive desc, cyclomatic desc, lines desc.
pub fn worst_functions(functions: &[FunctionMetric], limit: usize) -> Vec<FunctionMetric> {
  let mut sorted = functions.to_vec();
  sorted.sort_by(|a, b| {
    b.cognitive
      .cmp(&a.cognitive)
      .then_with(|| b.cyclomatic.cmp(&a.cyclomatic))
      .then_with(|| b.lines.cmp(&a.lines))
      .then_with(|| a.file.cmp(&b.file))
      .then_with(|| a.line.cmp(&b.line))
      .then_with(|| a.function.cmp(&b.function))
  });
  sorted.truncate(limit);
  sorted
}

fn build_bucket(
  crate_name: String,
  scope: Scope,
  files: &[&FileMetric],
  functions: &[&FunctionMetric],
) -> BucketSummary {
  let mut cyc: Vec<usize> = functions.iter().map(|f| f.cyclomatic).collect();
  let mut cog: Vec<usize> = functions.iter().map(|f| f.cognitive).collect();
  let max_file_lines = files.iter().map(|f| f.lines).max().unwrap_or(0);
  let files_over_1000 = files.iter().filter(|f| f.lines > 1000).count();
  let total_lines = files.iter().map(|f| f.lines).sum();
  let total_sloc = files.iter().map(|f| f.sloc).sum();

  BucketSummary {
    crate_name,
    scope,
    function_count: functions.len(),
    cyclomatic: compute_stats(&mut cyc),
    cognitive: compute_stats(&mut cog),
    max_file_lines,
    files_over_1000,
    total_lines,
    total_sloc,
  }
}

fn compute_stats(values: &mut [usize]) -> ComplexityStats {
  if values.is_empty() {
    return ComplexityStats::default();
  }
  values.sort_unstable();
  let sum: usize = values.iter().sum();
  let max = *values.last().unwrap_or(&0);
  let mean = round_4(sum as f64 / values.len() as f64);
  let p95 = percentile(values, 0.95);
  let p99 = percentile(values, 0.99);
  let over_15 = values.iter().filter(|&&v| v > 15).count();
  let over_25 = values.iter().filter(|&&v| v > 25).count();
  ComplexityStats { max, p95, p99, mean, sum, over_15, over_25 }
}

fn percentile(sorted: &[usize], p: f64) -> f64 {
  if sorted.is_empty() {
    return 0.0;
  }
  let rank = (p * sorted.len() as f64).ceil() as usize;
  let index = rank.saturating_sub(1).min(sorted.len() - 1);
  sorted[index] as f64
}

fn round_4(value: f64) -> f64 {
  (value * 10_000.0).round() / 10_000.0
}
