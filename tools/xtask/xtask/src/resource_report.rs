// SPDX-License-Identifier: Apache-2.0
//! The memory and CPU tables of `xtask bench-report`, from the `resource-results.json` that
//! `resource_compare` of `benchmarks/actor-compare` writes (#3174).

use std::{fmt::Write as _, fs, path::Path};

use check_domain::bench_report::{judge_resource, ResourceEntry, ResourceVerdict, FIGURES};
use serde::Deserialize;
use serde_json::Value;

use super::statistics_table::{table, Row};

struct Metric {
  id:    &'static str,
  title: &'static str,
  unit:  &'static str,
  /// The metric belongs to a stream of messages, whose rate the row shows.
  rate:  bool,
}

const fn metric(id: &'static str, title: &'static str, unit: &'static str, rate: bool) -> Metric {
  Metric { id, title, unit, rate }
}

const MEMORY: [Metric; 9] = [
  metric("bytes_per_actor", "Resident heap", "bytes/actor", false),
  metric("allocs_per_actor", "Resident allocations", "allocs/actor", false),
  metric("ping_pong_allocs_per_msg", "Ping-Pong allocations", "allocs/msg", true),
  metric("ping_pong_bytes_per_msg", "Ping-Pong allocated bytes", "bytes/msg", true),
  metric("tell_throughput_allocs_per_msg", "Single Sender allocations", "allocs/msg", true),
  metric("tell_throughput_bytes_per_msg", "Single Sender allocated bytes", "bytes/msg", true),
  metric("peak_bytes", "Peak heap", "bytes", false),
  metric("post_stop_live_bytes", "Heap left after the stop", "bytes", false),
  metric("max_rss_kib", "Maximum resident set size", "KiB", false),
];

const CPU: [Metric; 10] = [
  metric("idle_cpu_pct", "Idle CPU", "%", false),
  metric("ping_pong_cpu_pct", "Ping-Pong CPU load", "%", true),
  metric("ping_pong_cpu_ms_per_1m_msg", "Ping-Pong CPU time", "ms/1M msg", true),
  metric("ping_pong_sys_ratio_pct", "Ping-Pong kernel share of CPU time", "%", true),
  metric("tell_throughput_cpu_pct", "Single Sender CPU load", "%", true),
  metric("tell_throughput_cpu_ms_per_1m_msg", "Single Sender CPU time", "ms/1M msg", true),
  metric("tell_throughput_sys_ratio_pct", "Single Sender kernel share of CPU time", "%", true),
  metric("mpsc_contention_cpu_pct", "4 Senders CPU load", "%", true),
  metric("mpsc_contention_cpu_ms_per_1m_msg", "4 Senders CPU time", "ms/1M msg", true),
  metric("mpsc_contention_sys_ratio_pct", "4 Senders kernel share of CPU time", "%", true),
];

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Document {
  settings: Settings,
  results:  Vec<Entry>,
  failures: Vec<Failure>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Settings {
  smoke:           bool,
  optimized:       bool,
  trials:          usize,
  actors:          usize,
  idle_ms:         u64,
  warm_up_batches: usize,
  memory_batches:  usize,
  cpu_batches:     usize,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
  implementation: String,
  metric:         String,
  unit:           String,
  total:          usize,
  ok:             usize,
  ko:             usize,
  ko_pct:         f64,
  req_per_s:      Option<f64>,
  min:            Option<f64>,
  p50:            Option<f64>,
  p75:            Option<f64>,
  p90:            Option<f64>,
  p95:            Option<f64>,
  p99:            Option<f64>,
  max:            Option<f64>,
  mean:           Option<f64>,
  stddev:         Option<f64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Failure {
  implementation: String,
  trial:          usize,
  reason:         String,
}

impl Entry {
  /// The table's row, or why the entry cannot be one.
  fn row(self, metric: &Metric, trials: usize) -> Result<Row, String> {
    let Self { total, ok, ko, min, p50, p75, p90, p95, p99, max, mean, stddev, .. } = self;
    let id = format!("{}/{}", self.metric, self.implementation);
    let figures: [Option<f64>; FIGURES] = [min, p50, p75, p90, p95, p99, max, mean];
    let verdict = judge_resource(ResourceEntry {
      trials,
      total,
      ok,
      ko,
      ko_share_agrees: (self.ko_pct - ko as f64 / total as f64 * 100.0).abs() <= 1e-6,
      rate_metric: metric.rate,
      has_rate: self.req_per_s.is_some(),
      unit_agrees: self.unit == metric.unit,
      figures: figures.iter().flatten().count(),
      has_deviation: stddev.is_some(),
    });
    let reason = match verdict {
      | ResourceVerdict::Usable => None,
      | ResourceVerdict::TrialCounts => Some(format!("{ok} OK and {ko} KO of {total}, for {trials} trials")),
      | ResourceVerdict::KoShare => Some(format!("ko_pct is {}", self.ko_pct)),
      | ResourceVerdict::Rate => Some(format!("req_per_s is {:?}", self.req_per_s)),
      | ResourceVerdict::Unit => Some(format!("the unit is {:?}, not {:?}", self.unit, metric.unit)),
      | ResourceVerdict::Figures => Some(format!("the figures do not match {ok} OK trials")),
    };
    if let Some(reason) = reason {
      return Err(format!("{id}: {reason}"));
    }
    Ok(Row {
      implementation: self.implementation,
      total,
      ok,
      req_per_s: self.req_per_s,
      distribution: [min, p50, p75, p90, p95, p99, max, mean, stddev],
    })
  }
}

fn section(
  text: &mut String,
  title: &str,
  metrics: &[Metric],
  implementations: &[&str],
  entries: &mut impl Iterator<Item = Entry>,
  trials: usize,
) -> Result<(), String> {
  write!(text, "## {title}\n\n").map_err(|e| e.to_string())?;
  for metric in metrics {
    let mut rows = Vec::new();
    for implementation in implementations {
      let id = format!("{}/{implementation}", metric.id);
      let entry = entries.next().ok_or_else(|| format!("{id}: missing"))?;
      if (entry.metric.as_str(), entry.implementation.as_str()) != (metric.id, implementation) {
        return Err(format!("{}/{}: found where {id} belongs", entry.metric, entry.implementation));
      }
      rows.push(entry.row(metric, trials)?);
    }
    text.push_str(&table(&format!("{} ({})", metric.title, metric.unit), &rows));
  }
  Ok(())
}

/// The Markdown of the document `data`, which must hold every metric of every implementation.
fn render(data: &Value, implementations: &[&str]) -> Result<String, String> {
  let Document { settings, results, failures } = Document::deserialize(data).map_err(|e| e.to_string())?;
  let mut entries = results.into_iter();
  let mut text = String::new();
  section(&mut text, "Memory Usage", &MEMORY, implementations, &mut entries, settings.trials)?;
  section(&mut text, "CPU Load & Efficiency", &CPU, implementations, &mut entries, settings.trials)?;
  if let Some(entry) = entries.next() {
    return Err(format!("{}/{}: not in the tables", entry.metric, entry.implementation));
  }
  let build = if settings.optimized { "optimized" } else { "**unoptimized**" };
  let mode =
    if settings.smoke { " This was a **smoke run**, whose figures only show that the measurement works." } else { "" };
  text.push_str(&format!(
    "Each sample is one process of an {build} build that starts the implementation, measures it and stops it: {} actors, \
     {} ms idle, and {} warm-up batches before {} (memory) or {} (CPU) measured batches of each workload.{mode} CPU \
     time covers every thread of the process, the senders included; 100% is one core. The rate of the rows about \
     allocations is the rate of the same workload in the CPU measurement, where allocations are not counted.\n\n",
    settings.actors, settings.idle_ms, settings.warm_up_batches, settings.memory_batches, settings.cpu_batches
  ));
  if !failures.is_empty() {
    text.push_str("Failed trials:\n\n");
    for Failure { implementation, trial, reason } in failures {
      text.push_str(&format!("- `{implementation}`, trial {trial}: {reason}\n"));
    }
    text.push('\n');
  }
  Ok(text)
}

/// Reads the file at `path` and returns its tables and its content.
pub(super) fn read(path: &Path, implementations: &[&str]) -> Result<(String, Value), String> {
  let name = path.display();
  let text = fs::read_to_string(path).map_err(|e| format!("{name}: {e}"))?;
  let data = serde_json::from_str(&text).map_err(|e| format!("{name}: {e}"))?;
  let tables = render(&data, implementations).map_err(|e| format!("{name}: {e}"))?;
  Ok((tables, data))
}

#[cfg(test)]
#[path = "resource_report_test.rs"]
mod tests;
