// SPDX-License-Identifier: Apache-2.0

use std::{collections::BTreeMap, fmt::Write as _};

use super::{
  measurement::Plan,
  sample_statistics::{distribution, DISTRIBUTION},
};

/// The figures a trial printed, or why it failed.
pub(super) type Trial = Result<BTreeMap<String, f64>, String>;

struct Metric {
  id:   &'static str,
  unit: &'static str,
  /// The figure with the time per message of the workload the metric is about.
  pace: Option<&'static str>,
}

const fn metric(id: &'static str, unit: &'static str, pace: Option<&'static str>) -> Metric {
  Metric { id, unit, pace }
}

const PING_PONG: Option<&str> = Some("ping_pong_ns_per_msg");
const SINGLE_SENDER: Option<&str> = Some("tell_throughput_ns_per_msg");
const FOUR_SENDERS: Option<&str> = Some("mpsc_contention_ns_per_msg");

/// The reported metrics. `xtask bench-report` has a table for each, in this order.
const METRICS: [Metric; 19] = [
  metric("bytes_per_actor", "bytes/actor", None),
  metric("allocs_per_actor", "allocs/actor", None),
  metric("ping_pong_allocs_per_msg", "allocs/msg", PING_PONG),
  metric("ping_pong_bytes_per_msg", "bytes/msg", PING_PONG),
  metric("tell_throughput_allocs_per_msg", "allocs/msg", SINGLE_SENDER),
  metric("tell_throughput_bytes_per_msg", "bytes/msg", SINGLE_SENDER),
  metric("peak_bytes", "bytes", None),
  metric("post_stop_live_bytes", "bytes", None),
  metric("max_rss_kib", "KiB", None),
  metric("idle_cpu_pct", "%", None),
  metric("ping_pong_cpu_pct", "%", PING_PONG),
  metric("ping_pong_cpu_ms_per_1m_msg", "ms/1M msg", PING_PONG),
  metric("ping_pong_sys_ratio_pct", "%", PING_PONG),
  metric("tell_throughput_cpu_pct", "%", SINGLE_SENDER),
  metric("tell_throughput_cpu_ms_per_1m_msg", "ms/1M msg", SINGLE_SENDER),
  metric("tell_throughput_sys_ratio_pct", "%", SINGLE_SENDER),
  metric("mpsc_contention_cpu_pct", "%", FOUR_SENDERS),
  metric("mpsc_contention_cpu_ms_per_1m_msg", "ms/1M msg", FOUR_SENDERS),
  metric("mpsc_contention_sys_ratio_pct", "%", FOUR_SENDERS),
];

pub(super) fn write_trial(implementation: &str, figures: &[(&str, f64)]) -> String {
  let figures: Vec<_> = figures.iter().map(|(name, value)| format!("\"{name}\":{value}")).collect();
  format!("{{\"implementation\":\"{implementation}\",\"figures\":{{{}}}}}", figures.join(","))
}

/// Reads what [`write_trial`] wrote. The figures must be finite and complete.
pub(super) fn read_trial(implementation: &str, json: &str) -> Trial {
  let figures = json
    .trim()
    .strip_prefix(&format!("{{\"implementation\":\"{implementation}\",\"figures\":{{"))
    .and_then(|rest| rest.strip_suffix("}}"))
    .ok_or_else(|| format!("the trial printed {json:?}"))?;
  let figure = |entry: &str| {
    let (name, value) = entry.split_once(':')?;
    let value = value.parse().ok().filter(|value: &f64| value.is_finite())?;
    Some((name.trim_matches('"').to_owned(), value))
  };
  let figures = figures
    .split(',')
    .map(|entry| figure(entry).ok_or_else(|| format!("the trial printed the figure {entry}")))
    .collect::<Result<BTreeMap<_, _>, _>>()?;
  let needed = METRICS.iter().flat_map(|metric| [Some(metric.id), metric.pace]).flatten();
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

  fn json(&self) -> String {
    let number = |value: Option<f64>| value.map_or_else(|| "null".to_owned(), |value| value.to_string());
    let mut json = format!(
      "\"total\":{},\"ok\":{},\"ko\":{},\"ko_pct\":{},\"req_per_s\":{}",
      self.total,
      self.ok,
      self.ko(),
      self.ko_pct(),
      number(self.req_per_s)
    );
    for (name, value) in DISTRIBUTION.into_iter().zip(self.distribution) {
      write!(json, ",\"{name}\":{}", number(value)).expect("write to a string");
    }
    json
  }
}

fn settings(plan: &Plan) -> String {
  format!(
    "{{\"smoke\":{},\"optimized\":{},\"trials\":{},\"actors\":{},\"idle_ms\":{},\"warm_up_batches\":{},\
     \"memory_batches\":{},\"cpu_batches\":{}}}",
    plan.smoke,
    !cfg!(debug_assertions),
    plan.trials,
    plan.actors,
    plan.idle.as_millis(),
    plan.warm_up,
    plan.memory_batches,
    plan.cpu_batches
  )
}

/// A JSON string on one line. Control characters, line ends included, become spaces.
fn quoted(text: &str) -> String {
  let text: String = text.chars().map(|c| if c.is_control() { ' ' } else { c }).collect();
  format!("\"{}\"", text.trim().replace('\\', "\\\\").replace('"', "\\\""))
}

/// The content of `resource-results.json`.
pub(super) fn json(plan: &Plan, implementations: &[(&str, Vec<Trial>)]) -> String {
  let rows: Vec<_> = METRICS
    .iter()
    .flat_map(|metric| {
      implementations.iter().map(move |(name, trials)| {
        format!(
          "{{\"implementation\":\"{name}\",\"metric\":\"{}\",\"unit\":\"{}\",{}}}",
          metric.id,
          metric.unit,
          Row::new(metric, trials).json()
        )
      })
    })
    .collect();
  let failures: Vec<_> = implementations
    .iter()
    .flat_map(|(name, trials)| {
      trials.iter().enumerate().filter_map(move |(index, trial)| {
        let reason = quoted(trial.as_ref().err()?);
        Some(format!("{{\"implementation\":\"{name}\",\"trial\":{},\"reason\":{reason}}}", index + 1))
      })
    })
    .collect();
  format!(
    "{{\"settings\":{},\n\"results\":[\n{}\n],\n\"failures\":[{}]}}\n",
    settings(plan),
    rows.join(",\n"),
    failures.join(",\n")
  )
}

/// The same figures for a reader, with the columns of `xtask bench-report`.
pub(super) fn summary(implementations: &[(&str, Vec<Trial>)]) -> String {
  let number = |value: Option<f64>| value.map_or_else(|| "—".to_owned(), |value| format!("{value:.2}"));
  let mut text = String::new();
  for metric in &METRICS {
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
