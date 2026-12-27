// SPDX-License-Identifier: Apache-2.0
//! The 14-column statistics table of the benchmark reports: five columns about the executions and
//! nine about the distribution of the samples, as in Gatling's STATISTICS table.

use serde_json::{json, Map, Value};

use super::sample_statistics::{distribution, DISTRIBUTION};

const HEADER: &str = "| Implementation | Total | OK | KO | % KO | Req/s | Min | p50 | p75 | p90 | p95 | p99 | Max \
                      | Mean | Std Dev |\n| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: \
                      | ---: | ---: | ---: | ---: | ---: |\n";

/// How the figures of the table are defined, below the tables.
pub(super) const FOOTNOTE: &str = "\
- **Total, OK, KO, % KO**: the samples taken, how many succeeded and failed, and `KO / Total * 100`. Only OK \
samples enter the other columns.
- **Req/s**: operations per second at the mean time per operation; `—` where the metric has no message, \
element or actor rate.
- **p50 to p99**: percentiles by linear interpolation between the closest ranks (rank `(N - 1) * p / 100` of the \
sorted samples, counted from 0), as Criterion computes them. p50 is the median.
- **Std Dev**: the sample standard deviation (divisor `N - 1`), not the population's.
";

/// One line of a table.
#[derive(Debug, PartialEq)]
pub(super) struct Row {
  pub implementation: String,
  pub total:          usize,
  pub ok:             usize,
  pub req_per_s:      Option<f64>,
  pub distribution:   [Option<f64>; 9],
}

fn figure(value: Option<f64>, decimals: usize) -> String {
  value.map_or_else(|| "—".into(), |value| format!("{value:.decimals$}"))
}

impl Row {
  /// The row of samples that all succeeded.
  pub fn complete(implementation: &str, samples: &[f64], req_per_s: f64) -> Self {
    Self {
      implementation: implementation.into(),
      total:          samples.len(),
      ok:             samples.len(),
      req_per_s:      Some(req_per_s),
      distribution:   distribution(samples),
    }
  }

  fn ko(&self) -> usize {
    self.total - self.ok
  }

  /// The failure rate; a run without any execution has none.
  fn ko_pct(&self) -> f64 {
    if self.total == 0 {
      0.0
    } else {
      self.ko() as f64 / self.total as f64 * 100.0
    }
  }

  fn markdown(&self) -> String {
    let distribution = self.distribution.map(|value| figure(value, 3)).join(" | ");
    format!(
      "| `{}` | {} | {} | {} | {:.1}% | {} | {distribution} |\n",
      self.implementation,
      self.total,
      self.ok,
      self.ko(),
      self.ko_pct(),
      figure(self.req_per_s, 0)
    )
  }

  /// The columns after the first, by name.
  pub fn json(&self) -> Map<String, Value> {
    let executions = [
      ("total", json!(self.total)),
      ("ok", json!(self.ok)),
      ("ko", json!(self.ko())),
      ("ko_pct", json!(self.ko_pct())),
      ("req_per_s", json!(self.req_per_s)),
    ];
    let figures = DISTRIBUTION.into_iter().zip(self.distribution.map(|value| json!(value)));
    executions.into_iter().chain(figures).map(|(name, value)| (name.to_owned(), value)).collect()
  }
}

pub(super) fn table<'a>(title: &str, rows: impl IntoIterator<Item = &'a Row>) -> String {
  let rows: String = rows.into_iter().map(Row::markdown).collect();
  format!("### {title}\n\n{HEADER}{rows}\n")
}

#[cfg(test)]
#[path = "statistics_table_test.rs"]
mod tests;
