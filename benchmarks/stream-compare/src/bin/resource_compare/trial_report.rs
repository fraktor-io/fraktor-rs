// SPDX-License-Identifier: Apache-2.0

use std::{collections::BTreeMap, fmt::Write as _};

use serde_json::{from_str, json, Value};

use super::{
  measurement::{Measured, Plan, MEASURED},
  sample_statistics::{distribution, DISTRIBUTION},
};

/// The figures a trial printed, or why it failed.
pub(super) type Trial = Result<BTreeMap<String, f64>, String>;

struct Metric {
  id:   &'static str,
  unit: &'static str,
  /// The figure with the time per element of the workload the metric is about.
  pace: Option<&'static str>,
}

/// The reported metrics. `xtask bench-report` has a table for each, in this order.
fn metrics() -> Vec<Metric> {
  let single = |id, unit| Metric { id, unit, pace: None };
  let of = |measured: &Measured, id, unit| Metric { id, unit, pace: Some(measured.ns_per_elem) };
  let mut metrics = vec![single("bytes_per_stream", "bytes/stream"), single("allocs_per_stream", "allocs/stream")];
  metrics.extend(MEASURED.iter().flat_map(|m| [of(m, m.allocs, "allocs/elem"), of(m, m.bytes, "bytes/elem")]));
  metrics.extend([
    single("peak_bytes", "bytes"),
    single("post_completion_live_bytes", "bytes"),
    single("max_rss_kib", "KiB"),
    single("idle_cpu_pct", "%"),
  ]);
  metrics
    .extend(MEASURED.iter().flat_map(|m| [of(m, m.load, "%"), of(m, m.cost, "ms/1M elem"), of(m, m.sys_ratio, "%")]));
  metrics
}

/// The figures as a JSON object on one line. A figure that is not finite becomes `null`.
pub(super) fn write_trial(figures: &[(&str, f64)]) -> String {
  Value::Object(figures.iter().map(|(name, value)| ((*name).to_owned(), json!(value))).collect()).to_string()
}

/// Reads what [`write_trial`] wrote. The figures must be finite and complete.
pub(super) fn read_trial(printed: &str) -> Trial {
  let figures: BTreeMap<String, f64> =
    from_str(printed).map_err(|error| format!("the trial printed {printed:?}: {error}"))?;
  let needed = metrics().into_iter().flat_map(|metric| [Some(metric.id), metric.pace]).flatten();
  match needed.into_iter().find(|name| !figures.contains_key(*name)) {
    | Some(name) => Err(format!("the trial printed no {name}")),
    | None => Ok(figures),
  }
}

/// One metric of one implementation over all trials.
struct Row {
  total:        usize,
  ok:           usize,
  req_per_s:    Option<f64>,
  distribution: [Option<f64>; 9],
}

impl Row {
  fn new(metric: &Metric, trials: &[Trial]) -> Self {
    let samples = |name| trials.iter().flatten().map(|figures| figures[name]).collect::<Vec<_>>();
    let values = samples(metric.id);
    let ok = values.len();
    let req_per_s = metric.pace.filter(|_| ok > 0).map(|pace| 1e9 * ok as f64 / samples(pace).iter().sum::<f64>());
    Self { total: trials.len(), ok, req_per_s, distribution: distribution(&values) }
  }

  fn ko(&self) -> usize {
    self.total - self.ok
  }

  fn ko_pct(&self) -> f64 {
    self.ko() as f64 / self.total as f64 * 100.0
  }

  fn json(&self, implementation: &str, metric: &Metric) -> Value {
    let mut entry = json!({
      "implementation": implementation,
      "metric": metric.id,
      "unit": metric.unit,
      "total": self.total,
      "ok": self.ok,
      "ko": self.ko(),
      "ko_pct": self.ko_pct(),
      "req_per_s": self.req_per_s,
    });
    for (name, value) in DISTRIBUTION.into_iter().zip(self.distribution) {
      entry[name] = json!(value);
    }
    entry
  }
}

/// The content of `resource-results.json`.
pub(super) fn json(plan: &Plan, implementations: &[(&str, Vec<Trial>)]) -> String {
  let mut rows = Vec::new();
  for metric in &metrics() {
    rows.extend(implementations.iter().map(|(name, trials)| Row::new(metric, trials).json(name, metric)));
  }
  let mut failures = Vec::new();
  for (name, trials) in implementations {
    for (index, trial) in trials.iter().enumerate() {
      if let Err(reason) = trial {
        let reason = reason.split_whitespace().collect::<Vec<_>>().join(" ");
        failures.push(json!({"implementation": name, "trial": index + 1, "reason": reason}));
      }
    }
  }
  let settings = json!({
    "smoke": plan.smoke,
    "optimized": !cfg!(debug_assertions),
    "trials": plan.trials,
    "streams": plan.streams,
    "idle_ms": plan.idle.as_millis() as u64,
    "warm_up_batches": plan.warm_up,
    "memory_batches": plan.memory_batches,
    "cpu_batches": plan.cpu_batches,
  });
  format!("{:#}\n", json!({"settings": settings, "results": rows, "failures": failures}))
}

/// The same figures for a reader, with the columns of `xtask bench-report`.
pub(super) fn summary(implementations: &[(&str, Vec<Trial>)]) -> String {
  let number = |value: Option<f64>| value.map_or_else(|| "—".to_owned(), |value| format!("{value:.2}"));
  let mut text = String::new();
  for metric in &metrics() {
    write!(text, "\n{} ({})\n{:<22}", metric.id, metric.unit, "").expect("write to a string");
    for column in ["total", "ok", "ko", "ko %", "req/s"].into_iter().chain(DISTRIBUTION) {
      write!(text, " {column:>10}").expect("write to a string");
    }
    for (name, trials) in implementations {
      let row = Row::new(metric, trials);
      write!(text, "\n{name:<22} {:>10} {:>10} {:>10} {:>10.1}", row.total, row.ok, row.ko(), row.ko_pct())
        .expect("write to a string");
      let rate = row.req_per_s.map_or_else(|| "—".to_owned(), |rate| format!("{rate:.0}"));
      for value in [rate].into_iter().chain(row.distribution.map(number)) {
        write!(text, " {value:>10}").expect("write to a string");
      }
    }
    text.push('\n');
  }
  text
}
