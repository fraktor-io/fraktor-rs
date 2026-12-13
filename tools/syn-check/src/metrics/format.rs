// SPDX-License-Identifier: Apache-2.0

//! JSON and Prometheus Exposition Format renderers for complexity reports.

use serde_json::{Value, json};

use super::{
  bucket_summary::BucketSummary, complexity_stats::ComplexityStats, function_metric::FunctionMetric,
  metrics_report::MetricsReport,
};

impl MetricsReport {
  /// Serializes the report to structured JSON including per-bucket summaries and worst functions.
  pub fn to_json(&self) -> Value {
    json!({
      "tool": "syn-check",
      "command": "metrics",
      "version": env!("CARGO_PKG_VERSION"),
      "repo": self.repo,
      "elapsed_ms": u64::try_from(self.elapsed.as_millis()).unwrap_or(u64::MAX),
      "files_analyzed": self.files_analyzed,
      "parse_failures": self.parse_failures.iter().map(|f| json!({
        "path": f.path.to_string_lossy(),
        "message": f.message,
      })).collect::<Vec<_>>(),
      "summary": self.summaries.iter().map(bucket_to_json).collect::<Vec<_>>(),
      "totals": {
        "prod": bucket_to_json(&self.prod_total),
        "test": bucket_to_json(&self.test_total),
      },
      "worst_functions": self.worst_functions.iter().map(function_to_json).collect::<Vec<_>>(),
    })
  }

  /// Renders the report in Prometheus Exposition Format (`text/plain; version=0.0.4`).
  ///
  /// Labels are strictly bounded to `repo`, `crate`, and `scope` (`prod` or `test`)
  /// to prevent high-cardinality time series.
  pub fn to_prometheus(&self) -> String {
    let mut out = String::new();
    let repo = escape_label(&self.repo);

    write_metric(
      &mut out,
      "fraktor_code_cyclomatic_max",
      "Maximum cyclomatic complexity per crate and scope.",
      &self.summaries,
      &repo,
      |b| b.cyclomatic.max.to_string(),
    );
    write_metric(
      &mut out,
      "fraktor_code_cyclomatic_p95",
      "95th percentile cyclomatic complexity per crate and scope.",
      &self.summaries,
      &repo,
      |b| fmt_float(b.cyclomatic.p95),
    );
    write_metric(
      &mut out,
      "fraktor_code_cyclomatic_p99",
      "99th percentile cyclomatic complexity per crate and scope.",
      &self.summaries,
      &repo,
      |b| fmt_float(b.cyclomatic.p99),
    );
    write_metric(
      &mut out,
      "fraktor_code_cyclomatic_mean",
      "Mean cyclomatic complexity per crate and scope.",
      &self.summaries,
      &repo,
      |b| fmt_float(b.cyclomatic.mean),
    );
    write_metric(
      &mut out,
      "fraktor_code_cyclomatic_sum",
      "Sum of cyclomatic complexity per crate and scope.",
      &self.summaries,
      &repo,
      |b| b.cyclomatic.sum.to_string(),
    );
    write_metric(
      &mut out,
      "fraktor_code_cyclomatic_over_15",
      "Functions with cyclomatic complexity over 15.",
      &self.summaries,
      &repo,
      |b| b.cyclomatic.over_15.to_string(),
    );
    write_metric(
      &mut out,
      "fraktor_code_cyclomatic_over_25",
      "Functions with cyclomatic complexity over 25.",
      &self.summaries,
      &repo,
      |b| b.cyclomatic.over_25.to_string(),
    );

    write_metric(
      &mut out,
      "fraktor_code_cognitive_max",
      "Maximum cognitive complexity per crate and scope.",
      &self.summaries,
      &repo,
      |b| b.cognitive.max.to_string(),
    );
    write_metric(
      &mut out,
      "fraktor_code_cognitive_p95",
      "95th percentile cognitive complexity per crate and scope.",
      &self.summaries,
      &repo,
      |b| fmt_float(b.cognitive.p95),
    );
    write_metric(
      &mut out,
      "fraktor_code_cognitive_p99",
      "99th percentile cognitive complexity per crate and scope.",
      &self.summaries,
      &repo,
      |b| fmt_float(b.cognitive.p99),
    );
    write_metric(
      &mut out,
      "fraktor_code_cognitive_mean",
      "Mean cognitive complexity per crate and scope.",
      &self.summaries,
      &repo,
      |b| fmt_float(b.cognitive.mean),
    );
    write_metric(
      &mut out,
      "fraktor_code_cognitive_sum",
      "Sum of cognitive complexity per crate and scope.",
      &self.summaries,
      &repo,
      |b| b.cognitive.sum.to_string(),
    );
    write_metric(
      &mut out,
      "fraktor_code_cognitive_over_15",
      "Functions with cognitive complexity over 15.",
      &self.summaries,
      &repo,
      |b| b.cognitive.over_15.to_string(),
    );
    write_metric(
      &mut out,
      "fraktor_code_cognitive_over_25",
      "Functions with cognitive complexity over 25.",
      &self.summaries,
      &repo,
      |b| b.cognitive.over_25.to_string(),
    );

    write_metric(
      &mut out,
      "fraktor_code_functions_total",
      "Total analyzed functions per crate and scope.",
      &self.summaries,
      &repo,
      |b| b.function_count.to_string(),
    );
    write_metric(
      &mut out,
      "fraktor_code_file_lines_max",
      "Maximum file line count per crate and scope.",
      &self.summaries,
      &repo,
      |b| b.max_file_lines.to_string(),
    );
    write_metric(
      &mut out,
      "fraktor_code_files_over_1000",
      "Files exceeding 1000 lines per crate and scope.",
      &self.summaries,
      &repo,
      |b| b.files_over_1000.to_string(),
    );
    write_metric(
      &mut out,
      "fraktor_code_lines_total",
      "Total physical lines across analyzed files per crate and scope.",
      &self.summaries,
      &repo,
      |b| b.total_lines.to_string(),
    );
    write_metric(
      &mut out,
      "fraktor_code_sloc_total",
      "Total source lines of code (excluding blanks and comments) per crate and scope.",
      &self.summaries,
      &repo,
      |b| b.total_sloc.to_string(),
    );

    out
  }
}

fn bucket_to_json(bucket: &BucketSummary) -> Value {
  json!({
    "crate": bucket.crate_name,
    "scope": bucket.scope.as_str(),
    "function_count": bucket.function_count,
    "cyclomatic": stats_to_json(&bucket.cyclomatic),
    "cognitive": stats_to_json(&bucket.cognitive),
    "max_file_lines": bucket.max_file_lines,
    "files_over_1000": bucket.files_over_1000,
    "total_lines": bucket.total_lines,
    "total_sloc": bucket.total_sloc,
  })
}

fn stats_to_json(stats: &ComplexityStats) -> Value {
  json!({
    "max": stats.max,
    "p95": stats.p95,
    "p99": stats.p99,
    "mean": stats.mean,
    "sum": stats.sum,
    "over_15": stats.over_15,
    "over_25": stats.over_25,
  })
}

fn function_to_json(func: &FunctionMetric) -> Value {
  json!({
    "file": func.file.to_string_lossy().replace('\\', "/"),
    "line": func.line,
    "function": func.function,
    "crate": func.crate_name,
    "scope": func.scope.as_str(),
    "cyclomatic": func.cyclomatic,
    "cognitive": func.cognitive,
    "lines": func.lines,
  })
}

fn write_metric<F>(out: &mut String, name: &str, help: &str, summaries: &[BucketSummary], repo: &str, value_fn: F)
where
  F: Fn(&BucketSummary) -> String,
{
  out.push_str(&format!("# HELP {name} {help}\n# TYPE {name} gauge\n"));
  for bucket in summaries {
    let crate_label = escape_label(&bucket.crate_name);
    let scope_label = bucket.scope.as_str();
    let value = value_fn(bucket);
    out.push_str(&format!("{name}{{repo=\"{repo}\",crate=\"{crate_label}\",scope=\"{scope_label}\"}} {value}\n"));
  }
}

fn fmt_float(value: f64) -> String {
  if value.fract() == 0.0 {
    format!("{value:.0}")
  } else {
    let formatted = format!("{value:.4}");
    formatted.trim_end_matches('0').trim_end_matches('.').to_string()
  }
}

fn escape_label(raw: &str) -> String {
  raw.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}
