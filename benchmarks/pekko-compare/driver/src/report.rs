// SPDX-License-Identifier: Apache-2.0
//! The fields of `results.json` of `xtask bench-report` and of `resource-results.json` of
//! `benchmarks/actor-compare`.

use std::{env::var, fs, process::Command, thread::available_parallelism};

use serde_json::{json, Map, Value};

use super::{
  plan::{Plan, Scenario, Suite, Unit, ARTIFACTS, COLD_START, DENSITY, RESOURCES},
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

/// The ends of the interval around the median of `sorted`. The latencies of a tail trial follow one another
/// too closely to count as independent, so there the medians of the processes take their place.
fn median_interval(suite: Suite, trials: &[&Trial], sorted: &[f64], unit: Unit) -> [Option<f64>; 2] {
  if sorted.is_empty() {
    return [None; 2];
  }
  let mut medians = Vec::new();
  if suite == Suite::Tail {
    let samples = trials.iter().map(|trial| trial.samples()).filter(|samples| !samples.is_empty());
    medians.extend(samples.map(|samples| unit.shown(percentile(&samples, 50.0) / 1e3)));
    medians.sort_by(f64::total_cmp);
  }
  let values = if medians.is_empty() { sorted } else { &medians };
  let (low, high) = median_ranks(values.len());
  [Some(values[low]), Some(values[high])]
}

fn scenario_row(plan: &Plan, suite: Suite, trials: &[Trial], scenario: &Scenario, implementation: &str) -> Value {
  let trials: Vec<_> = trials.iter().filter(|t| (t.name, t.implementation) == (scenario.id, implementation)).collect();
  let times: Vec<f64> =
    trials.iter().flat_map(|trial| trial.samples()).map(|batch| batch / 1e3 / scenario.operations as f64).collect();
  let mut shown: Vec<f64> = times.iter().map(|time| scenario.unit.shown(*time)).collect();
  shown.sort_by(f64::total_cmp);
  // Requests overlap, so their rate does not follow from their latency.
  let busy = if suite == Suite::Tail { wall_ns(&trials) / 1e3 } else { times.iter().sum() };
  let req_per_s = (!times.is_empty()).then(|| 1e6 * times.len() as f64 / busy);
  let mut row = row(trials.len() * suite.samples(plan), &shown, req_per_s);
  let [low, high] = median_interval(suite, &trials, &shown, scenario.unit);
  row.extend(
    [
      ("implementation", json!(implementation)),
      ("scenario", json!(scenario.id)),
      ("unit", json!(scenario.unit.name())),
      ("median", row["p50"].clone()),
      ("low", json!(low)),
      ("high", json!(high)),
      ("p999", json!((!shown.is_empty()).then(|| percentile(&shown, 99.9)))),
    ]
    .map(|(name, value)| (name.to_owned(), value)),
  );
  row.into()
}

fn wall_ns(trials: &[&Trial]) -> f64 {
  trials.iter().filter_map(|trial| trial.figure("wall_ns")).sum()
}

/// The median memory with each number of idle actors, and between which numbers the implementation with the
/// smaller one changes.
fn density(plan: &Plan, trials: &[Trial]) -> Value {
  let mut scales = Vec::new();
  for (name, actors) in DENSITY.iter().zip(plan.density) {
    let mut scale = json!({ "actors": actors, "rss_kib": {}, "smallest": null });
    let mut smallest: Option<(&str, f64)> = None;
    for implementation in Suite::Cold.implementations() {
      let found = trials.iter().filter(|t| (t.name, t.implementation) == (*name, implementation.name));
      let median = median(found.filter_map(|trial| trial.figure("rss_kib")).collect());
      scale["rss_kib"][implementation.name] = json!(median);
      // Without the figure of every implementation there is no smallest.
      smallest = match (median, smallest) {
        | (Some(median), Some((_, least))) if median >= least => smallest,
        | (Some(median), _) => Some((implementation.name, median)),
        | (None, _) => break,
      };
    }
    let complete = scale["rss_kib"].as_object().is_some_and(|sizes| !sizes.values().any(Value::is_null));
    scale["smallest"] = json!(smallest.filter(|_| complete).map(|(name, _)| name));
    scales.push(scale);
  }
  let changes = scales.windows(2).filter(|pair| {
    let [before, after] = [&pair[0]["smallest"], &pair[1]["smallest"]];
    !before.is_null() && !after.is_null() && before != after
  });
  let crossovers: Vec<_> = changes.map(|pair| json!([pair[0]["actors"], pair[1]["actors"]])).collect();
  json!({ "scales": scales, "crossovers": crossovers })
}

fn median(mut values: Vec<f64>) -> Option<f64> {
  values.sort_by(f64::total_cmp);
  (!values.is_empty()).then(|| percentile(&values, 50.0))
}

/// The content of `results.json`: the time or the rate of every scenario.
pub(super) fn results(plan: &Plan, suites: &[Suite], trials: &[Trial], machine: &Value) -> Value {
  let mut document = machine.clone();
  document["results"] = suites
    .iter()
    .flat_map(|suite| suite.implementations().iter().map(move |implementation| (*suite, implementation.name)))
    .flat_map(|(suite, name)| {
      suite.scenarios().iter().map(move |scenario| scenario_row(plan, suite, trials, scenario, name))
    })
    .collect();
  if suites.contains(&Suite::Tail) {
    document["tail"] = json!({ "requests_per_trial": plan.requests, "offered_req_per_s": plan.offered_per_s() });
  }
  if suites.contains(&Suite::Cold) {
    document["cold"] = json!({ "starts_per_round": plan.cold_starts, "density": density(plan, trials) });
  }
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

/// The CPU time of the process. That of the thread that only sends requests on time is left out.
fn cpu_ns(trial: &Trial) -> Option<f64> {
  let generator = trial.figure("generator_cpu_ns").unwrap_or_default();
  Some(trial.figure("cpu_user_ns")? + trial.figure("cpu_system_ns")? - generator)
}

fn latency_us(trial: &Trial, percent: f64) -> Option<f64> {
  let samples = trial.samples();
  (!samples.is_empty()).then(|| percentile(&samples, percent) / 1e3)
}

/// A figure of the garbage collector, which is 0 where there is none.
fn gc(trial: &Trial, name: &str) -> Option<f64> {
  let collects = trial.outcome.as_ref().ok()?.get("jvm").is_some();
  if collects {
    trial.figure(name)
  } else {
    Some(0.0)
  }
}

/// The growth of the memory from the start of the actor system, for each actor.
fn bytes_per_actor(trial: &Trial) -> Option<f64> {
  let grown = trial.figure("rss_kib")? - trial.figure("base_rss_kib")?;
  Some(grown * 1024.0 / trial.figure("held_actors")?)
}

/// The kernel's share of the CPU time, 0 when no CPU time was charged.
fn system_share(trial: &Trial) -> Option<f64> {
  let total = cpu_ns(trial)?;
  Some(if total > 0.0 { trial.figure("cpu_system_ns")? / total * 100.0 } else { 0.0 })
}

fn tail_metrics(plan: &Plan) -> Vec<Metric> {
  let mut metrics = Vec::new();
  for scenario in Suite::Tail.scenarios() {
    let items = scenario.items.map(|items| (items * plan.requests) as f64);
    let mut add = |suffix, unit, items, value| {
      metrics.push(Metric { id: format!("{}_{suffix}", scenario.id), unit, trial: scenario.id, value, items });
    };
    let (cost, cost_unit) = Suite::Tail.cost();
    add("p50_us", "us", None, |trial, _| latency_us(trial, 50.0));
    add("p99_us", "us", None, |trial, _| latency_us(trial, 99.0));
    add("p999_us", "us", None, |trial, _| latency_us(trial, 99.9));
    add("max_us", "us", None, |trial, _| latency_us(trial, 100.0));
    add("spike_ratio", "p99.9/p50", None, |trial, _| Some(latency_us(trial, 99.9)? / latency_us(trial, 50.0)?));
    add("gc_pause_count", "pauses", None, |trial, _| gc(trial, "gc_pause_count"));
    add("gc_pause_ms", "ms", None, |trial, _| gc(trial, "gc_pause_ms"));
    add("gc_pause_max_ms", "ms", None, |trial, _| gc(trial, "gc_pause_max_ms"));
    add("requests_in_gc_pct", "%", None, |trial, _| gc(trial, "requests_in_gc_pct"));
    add("slowest_in_gc_pct", "%", None, |trial, _| gc(trial, "slowest_in_gc_pct"));
    add("cpu_pct", "%", items, |trial, _| Some(cpu_ns(trial)? / trial.figure("wall_ns")? * 100.0));
    add(cost, cost_unit, items, |trial, items| Some(cpu_ns(trial)? / items));
  }
  metrics
}

fn cold_metrics() -> Vec<Metric> {
  let mut metrics = Vec::new();
  let mut add = |id: String, unit, trial, value| metrics.push(Metric { id, unit, trial, value, items: None });
  add("cold_rss_kib".into(), "KiB", COLD_START, |trial, _| trial.figure("rss_kib"));
  add("cold_max_rss_kib".into(), "KiB", COLD_START, |trial, _| trial.figure("max_rss_kib"));
  for density in DENSITY {
    add(format!("{density}_rss_kib"), "KiB", density, |trial, _| trial.figure("rss_kib"));
    add(format!("{density}_max_rss_kib"), "KiB", density, |trial, _| trial.figure("max_rss_kib"));
    add(format!("{density}_bytes_per_actor"), "bytes/actor", density, |trial, _| bytes_per_actor(trial));
  }
  add("artifact_size_kib".into(), "KiB", ARTIFACTS, |trial, _| trial.figure("artifact_size_kib"));
  add("runtime_size_kib".into(), "KiB", ARTIFACTS, |trial, _| trial.figure("runtime_size_kib"));
  metrics
}

/// Those metrics of `benchmarks/actor-compare` and `benchmarks/stream-compare` that mean the same on
/// both sides. The others come from a counting Rust allocator.
fn batch_metrics(plan: &Plan, suite: Suite) -> Vec<Metric> {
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

fn metrics(plan: &Plan, suite: Suite) -> Vec<Metric> {
  match suite {
    | Suite::Classic | Suite::Typed | Suite::Stream => batch_metrics(plan, suite),
    | Suite::Tail => tail_metrics(plan),
    | Suite::Cold => cold_metrics(),
  }
}

/// One value for each round: that of its trial, or the median of its processes if all of them succeeded.
fn metric_row(plan: &Plan, trials: &[Trial], metric: &Metric, implementation: &str) -> Value {
  let trials: Vec<_> = trials.iter().filter(|t| (t.name, t.implementation) == (metric.trial, implementation)).collect();
  let items = metric.items.unwrap_or_default();
  let round = |round| {
    let trials = trials.iter().filter(|trial| trial.round == round);
    median(trials.map(|trial| (metric.value)(trial, items)).collect::<Option<_>>()?)
  };
  let values: Vec<f64> = (1..=plan.trials).filter_map(round).collect();
  let wall = wall_ns(&trials);
  let rate = metric.items.filter(|_| wall > 0.0).map(|items| 1e9 * values.len() as f64 * items / wall);
  let mut row = row(plan.trials, &values, rate);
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
    if !suite.mixed().is_empty() {
      settings[suite.held()] = json!(plan.held);
    } else if settings.get(suite.held()).is_none() {
      settings[suite.held()] = json!(0);
    }
    for metric in metrics(plan, *suite) {
      let implementations = suite.implementations().iter();
      rows.extend(implementations.map(|implementation| metric_row(plan, trials, &metric, implementation.name)));
    }
  }
  json!({ "settings": settings, "results": rows, "failures": failures(trials) })
}

#[cfg(test)]
#[path = "report_test.rs"]
mod tests;
