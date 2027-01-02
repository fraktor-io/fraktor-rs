// SPDX-License-Identifier: Apache-2.0
//! The fields of `results.json` of `xtask bench-report` and of `resource-results.json` of
//! `benchmarks/actor-compare`.

use std::{env::var, fs, process::Command, thread::available_parallelism};

use serde_json::{json, Map, Value};

use super::{
  plan::{Plan, Scenario, Suite, RESOURCES},
  runner::Trial,
  sample_statistics::{distribution, percentile, DISTRIBUTION},
};

const CONFIDENCE_LEVEL: f64 = 0.95;

fn output_of(program: &str, args: &[&str]) -> Result<String, String> {
  let output = Command::new(program).args(args).output().map_err(|error| format!("{program}: {error}"))?;
  if !output.status.success() {
    return Err(format!("{program} {}: {}", args.join(" "), output.status));
  }
  Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}

/// What the figures are measured on and with.
pub(super) fn machine() -> Result<Value, String> {
  let model = fs::read_to_string("/proc/cpuinfo").ok().and_then(|text| {
    let line = text.lines().find(|line| line.starts_with("model name"))?;
    Some(line.split_once(':')?.1.trim().to_owned())
  });
  let model = model.or_else(|| output_of("sysctl", &["-n", "machdep.cpu.brand_string"]).ok());
  Ok(json!({
    "confidence_level": CONFIDENCE_LEVEL,
    "runner": var("BENCH_RUNNER").unwrap_or_else(|_| "local machine".into()),
    "cpu_model": model.unwrap_or_else(|| "unknown".into()),
    "cores": available_parallelism().map_err(|error| error.to_string())?.get(),
    "commit": var("GITHUB_SHA").or_else(|_| output_of("git", &["rev-parse", "HEAD"]))?,
    "rustc": output_of("rustc", &["--version"])?,
  }))
}

/// The columns of every table, for `total` attempts of which `values` succeeded.
fn row(total: usize, values: &[f64], req_per_s: Option<f64>) -> Map<String, Value> {
  let ko = total - values.len();
  let mut row = Map::new();
  let counts = [("total", json!(total)), ("ok", json!(values.len())), ("ko", json!(ko))];
  row.extend(counts.map(|(name, count)| (name.to_owned(), count)));
  row.insert("ko_pct".into(), json!(ko as f64 / total as f64 * 100.0));
  row.insert("req_per_s".into(), json!(req_per_s));
  row.extend(DISTRIBUTION.into_iter().zip(distribution(values)).map(|(name, value)| (name.to_owned(), json!(value))));
  row
}

/// The ranks, counted from 0, whose samples enclose the median with the confidence of
/// [`CONFIDENCE_LEVEL`]: the number of samples below the median is binomial with p = 1/2. Fewer than
/// 6 samples cannot reach that level, and the whole range is returned.
pub(super) fn median_ranks(samples: usize) -> (usize, usize) {
  let tail = (1.0 - CONFIDENCE_LEVEL) / 2.0;
  let mut probability = 0.5_f64.powi(samples as i32);
  let (mut cumulative, mut below) = (probability, 0);
  while cumulative <= tail && below < samples / 2 {
    probability *= (samples - below) as f64 / (below + 1) as f64;
    below += 1;
    cumulative += probability;
  }
  let low = below.saturating_sub(1);
  (low, samples - 1 - low)
}

fn scenario_row(plan: &Plan, trials: &[Trial], scenario: &Scenario, implementation: &str) -> Value {
  let trials: Vec<_> = trials.iter().filter(|t| (t.name, t.implementation) == (scenario.id, implementation)).collect();
  let times: Vec<f64> =
    trials.iter().flat_map(|trial| trial.samples()).map(|batch| batch / 1e3 / scenario.operations as f64).collect();
  let mut shown: Vec<f64> = times.iter().map(|time| scenario.unit.shown(*time)).collect();
  shown.sort_by(f64::total_cmp);
  let req_per_s = (!times.is_empty()).then(|| 1e6 * times.len() as f64 / times.iter().sum::<f64>());
  let mut row = row(trials.len() * plan.samples, &shown, req_per_s);
  let (low, high) = if shown.is_empty() { (0, 0) } else { median_ranks(shown.len()) };
  row.extend(
    [
      ("implementation", json!(implementation)),
      ("scenario", json!(scenario.id)),
      ("unit", json!(scenario.unit.name())),
      ("median", row["p50"].clone()),
      ("low", json!(shown.get(low))),
      ("high", json!(shown.get(high))),
      ("p999", json!((!shown.is_empty()).then(|| percentile(&shown, 99.9)))),
    ]
    .map(|(name, value)| (name.to_owned(), value)),
  );
  row.into()
}

/// The content of `results.json`: the time or the rate of every scenario.
pub(super) fn results(plan: &Plan, suites: &[Suite], trials: &[Trial], machine: &Value) -> Value {
  let mut document = machine.clone();
  document["results"] = suites
    .iter()
    .flat_map(|suite| suite.implementations().map(|name| (suite, name)))
    .flat_map(|(suite, name)| suite.scenarios().iter().map(move |scenario| scenario_row(plan, trials, scenario, name)))
    .collect();
  document
}

pub(super) fn failures(trials: &[Trial]) -> Vec<Value> {
  let failure = |trial: &Trial| {
    let reason = format!("{}: {}", trial.name, trial.outcome.as_ref().err()?);
    Some(json!({ "implementation": trial.implementation, "trial": trial.round, "reason": reason }))
  };
  trials.iter().filter_map(failure).collect()
}

/// A metric of `resource-results.json`, computed from one trial.
struct Metric {
  id: String,
  unit: &'static str,
  trial: &'static str,
  value: fn(&Trial, items: f64) -> Option<f64>,
  /// The messages or elements the trial measured, for a metric with a rate.
  items: Option<f64>,
}

fn cpu_ns(trial: &Trial) -> Option<f64> {
  Some(trial.figure("cpu_user_ns")? + trial.figure("cpu_system_ns")?)
}

/// The kernel's share of the CPU time, 0 when no CPU time was charged.
fn system_share(trial: &Trial) -> Option<f64> {
  let total = cpu_ns(trial)?;
  Some(if total > 0.0 { trial.figure("cpu_system_ns")? / total * 100.0 } else { 0.0 })
}

/// Those metrics of `benchmarks/actor-compare` and `benchmarks/stream-compare` that mean the same on
/// both sides. The others come from a counting Rust allocator.
fn metrics(plan: &Plan, suite: Suite) -> Vec<Metric> {
  let resource = |id: &str, unit, value| Metric { id: id.into(), unit, trial: RESOURCES, value, items: None };
  let mut metrics = vec![
    resource("max_rss_kib", "KiB", |trial, _| trial.figure("max_rss_kib")),
    resource("idle_cpu_pct", "%", |trial, _| trial.figure("idle_cpu_pct")),
  ];
  for scenario in suite.scenarios() {
    let Some(items) = scenario.items else { continue };
    let items = Some((items * plan.measured_batches()) as f64);
    let mut add = |suffix, unit, value| {
      metrics.push(Metric { id: format!("{}_{suffix}", scenario.id), unit, trial: scenario.id, value, items });
    };
    let (cost, cost_unit) = suite.cost();
    add("cpu_pct", "%", |trial, _| Some(cpu_ns(trial)? / trial.figure("wall_ns")? * 100.0));
    // Nanoseconds per message are milliseconds per million messages.
    add(cost, cost_unit, |trial, items| Some(cpu_ns(trial)? / items));
    add("sys_ratio_pct", "%", |trial, _| system_share(trial));
  }
  metrics
}

fn metric_row(trials: &[Trial], metric: &Metric, implementation: &str) -> Value {
  let trials: Vec<_> = trials.iter().filter(|t| (t.name, t.implementation) == (metric.trial, implementation)).collect();
  let items = metric.items.unwrap_or_default();
  let values: Vec<f64> = trials.iter().filter_map(|trial| (metric.value)(trial, items)).collect();
  let wall: f64 = trials.iter().filter_map(|trial| trial.figure("wall_ns")).sum();
  let rate = metric.items.filter(|_| wall > 0.0).map(|items| 1e9 * values.len() as f64 * items / wall);
  let mut row = row(trials.len(), &values, rate);
  row.insert("implementation".into(), json!(implementation));
  row.insert("metric".into(), json!(metric.id));
  row.insert("unit".into(), json!(metric.unit));
  row.into()
}

/// The content of `resource-results.json`: memory and CPU time.
pub(super) fn resource_results(plan: &Plan, suites: &[Suite], trials: &[Trial]) -> Value {
  let mut settings = json!({
    "smoke": plan.smoke,
    "optimized": !cfg!(debug_assertions),
    "trials": plan.trials,
    "idle_ms": plan.idle.as_millis() as u64,
    "warm_up_batches": plan.warm_up_batches,
    "memory_batches": plan.memory_batches,
    "cpu_batches": plan.measured_batches(),
  });
  let mut rows = Vec::new();
  for suite in suites {
    settings[suite.held()] = json!(plan.held);
    for metric in metrics(plan, *suite) {
      rows.extend(suite.implementations().map(|implementation| metric_row(trials, &metric, implementation)));
    }
  }
  json!({ "settings": settings, "results": rows, "failures": failures(trials) })
}

#[cfg(test)]
#[path = "report_test.rs"]
mod tests;
