// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;

use super::*;

const FRAKTOR: &str = "fraktor_classic_std";
const PEKKO: &str = "pekko_classic_jvm";
const CLASSIC: &[Suite] = &[Suite::Classic];
const STREAM: &[Suite] = &[Suite::Stream];
const COLUMNS: &str = "total ok ko ko_pct req_per_s min p50 p75 p90 p95 p99 max mean stddev";

/// Two rounds of every trial of `suite`, in which the second `ping_pong` of Pekko fails.
fn trials_of(suite: Suite) -> Vec<Trial> {
  let mut trials = Vec::new();
  for round in 1..=2 {
    for name in suite.trials() {
      for implementation in suite.implementations().iter().map(|implementation| implementation.name) {
        let output = json!({
          "samples_ns": [1e6, 2e6, 3e6],
          "figures": {
            "wall_ns": 6e6, "cpu_user_ns": 9e6, "cpu_system_ns": 3e6, "idle_cpu_pct": 0.5, "max_rss_kib": 1024,
          },
        });
        let failed = (round, name, implementation) == (2, "ping_pong", PEKKO);
        let outcome = if failed { Err("delivery: received too little".into()) } else { Ok(output) };
        trials.push(Trial { implementation, name, round, options: Vec::new(), outcome });
      }
    }
  }
  trials
}

fn trials() -> Vec<Trial> {
  trials_of(Suite::Classic)
}

fn keys(value: &Value) -> BTreeSet<&str> {
  value.as_object().expect("an object").keys().map(String::as_str).collect()
}

fn names(names: &str) -> BTreeSet<&str> {
  names.split(' ').collect()
}

fn find<'a>(document: &'a Value, key: &str, id: &str, implementation: &str) -> &'a Value {
  let rows = document["results"].as_array().expect("rows");
  rows.iter().find(|row| row[key] == id && row["implementation"] == implementation).expect("the row")
}

#[test]
fn results_have_the_fields_of_bench_report() {
  let machine = json!({ "cores": 4 });
  let document = results(&Plan::SMOKE, CLASSIC, &trials(), &machine);
  assert_eq!(keys(&document), names("cores results"));
  assert_eq!(document["results"].as_array().map(Vec::len), Some(8));
  let fields = format!("{COLUMNS} implementation scenario unit median low high p999");
  for row in document["results"].as_array().expect("rows") {
    assert_eq!(keys(row), names(&fields));
  }

  let times = find(&document, "scenario", "ping_pong", FRAKTOR);
  assert_eq!((&times["unit"], &times["ok"], &times["ko"]), (&json!("us/round-trip"), &json!(6), &json!(0)));
  assert_eq!((&times["min"], &times["median"], &times["max"]), (&json!(1.0), &json!(2.0), &json!(3.0)));
  assert_eq!(times["req_per_s"], json!(500_000.0));

  let rates = find(&document, "scenario", "tell_throughput", PEKKO);
  assert_eq!((&rates["min"], &rates["max"]), (&json!(1.0 / 0.3), &json!(10.0)));
}

#[test]
fn all_suites_together_have_the_rows_of_each() {
  let all = Suite::select("all").expect("the name of all suites");
  let (times, usage) =
    (results(&Plan::SMOKE, all, &trials(), &json!({})), resource_results(&Plan::SMOKE, all, &trials()));
  let settings = usage["settings"].as_object().expect("settings");
  assert!(settings.contains_key("actors") && settings.contains_key("streams"));
  for (document, key, sizes) in [(&times, "scenario", [4, 4, 6, 2, 1]), (&usage, "metric", [11, 11, 20, 24, 13])] {
    let rows = document["results"].as_array().expect("rows");
    let found: BTreeSet<_> = rows.iter().map(|row| (row["implementation"].to_string(), row[key].to_string())).collect();
    let expected: usize = all.iter().zip(sizes).map(|(suite, size)| suite.implementations().len() * size).sum();
    assert_eq!((found.len(), rows.len()), (expected, expected));
    // The classic implementations also have the rows of the cold suite, and that of fraktor those of the tail.
    for (implementation, suites) in [
      (FRAKTOR, &[0, 3, 4][..]),
      (PEKKO, &[0, 4]),
      ("fraktor_typed_std", &[1]),
      ("pekko_stream_jvm", &[2]),
      ("pekko_classic_jvm_zgc", &[3]),
    ] {
      let count = found.iter().filter(|(name, _)| *name == format!("{implementation:?}")).count();
      assert_eq!(count, suites.iter().map(|suite| sizes[*suite]).sum::<usize>(), "{implementation}");
    }
  }
}

#[test]
fn the_stream_suite_has_the_fields_of_stream_compare() {
  let trials = trials_of(Suite::Stream);
  let document = results(&Plan::SMOKE, STREAM, &trials, &json!({}));
  assert_eq!(document["results"].as_array().map(Vec::len), Some(2 * 6));
  let times = find(&document, "scenario", "map_async", "pekko_stream_jvm");
  assert_eq!((&times["unit"], &times["min"], &times["max"]), (&json!("ns/elem"), &json!(100.0), &json!(300.0)));
  assert_eq!(times["req_per_s"].as_f64().map(f64::round), Some(5_000_000.0));

  let document = resource_results(&Plan::SMOKE, STREAM, &trials);
  let settings = "smoke optimized trials streams idle_ms warm_up_batches memory_batches cpu_batches";
  assert_eq!(keys(&document["settings"]), names(settings));
  assert_eq!(document["results"].as_array().map(Vec::len), Some(2 * (2 + 6 * 3)));
  // 12 ms for 3 batches of 10,000 elements.
  let cost = find(&document, "metric", "conflate_cpu_ms_per_1m_elem", "fraktor_stream_std");
  assert_eq!((&cost["unit"], &cost["p50"]), (&json!("ms/1M elem"), &json!(400.0)));
}

#[test]
fn a_failed_trial_counts_as_ko_and_names_its_reason() {
  let document = results(&Plan::SMOKE, CLASSIC, &trials(), &json!({}));
  let times = find(&document, "scenario", "ping_pong", PEKKO);
  assert_eq!((&times["total"], &times["ok"], &times["ko"]), (&json!(6), &json!(3), &json!(3)));
  assert_eq!(times["ko_pct"], json!(50.0));

  let document = resource_results(&Plan::SMOKE, CLASSIC, &trials());
  let load = find(&document, "metric", "ping_pong_cpu_pct", PEKKO);
  assert_eq!((&load["total"], &load["ok"], &load["ko"]), (&json!(2), &json!(1), &json!(1)));
  let reason = "ping_pong: delivery: received too little";
  assert_eq!(document["failures"], json!([{ "implementation": PEKKO, "trial": 2, "reason": reason }]));
}

#[test]
fn a_scenario_without_any_sample_has_empty_figures() {
  let mut trials = trials();
  trials.iter_mut().for_each(|trial| trial.outcome = Err("no JVM".into()));
  let document = results(&Plan::SMOKE, CLASSIC, &trials, &json!({}));
  let row = find(&document, "scenario", "mpsc_contention", FRAKTOR);
  assert_eq!((&row["ok"], &row["ko_pct"]), (&json!(0), &json!(100.0)));
  for name in ["median", "low", "high", "p999", "p50", "stddev", "req_per_s"] {
    assert_eq!(row[name], Value::Null, "{name}");
  }
}

#[test]
fn resource_results_have_the_fields_of_actor_compare() {
  let document = resource_results(&Plan::SMOKE, CLASSIC, &trials());
  assert_eq!(keys(&document), names("settings results failures"));
  let settings = "smoke optimized trials actors idle_ms warm_up_batches memory_batches cpu_batches";
  assert_eq!(keys(&document["settings"]), names(settings));
  assert_eq!(document["results"].as_array().map(Vec::len), Some(2 * (2 + 3 * 3)));
  for row in document["results"].as_array().expect("rows") {
    assert_eq!(keys(row), names(&format!("{COLUMNS} implementation metric unit")));
  }

  let p50 = |metric| find(&document, "metric", metric, FRAKTOR)["p50"].as_f64();
  assert_eq!(p50("max_rss_kib"), Some(1024.0));
  assert_eq!(p50("ping_pong_cpu_pct"), Some(200.0));
  // 12 ms for 3 batches of 2,000 messages.
  assert_eq!(p50("ping_pong_cpu_ms_per_1m_msg"), Some(2_000.0));
  assert_eq!(p50("ping_pong_sys_ratio_pct"), Some(25.0));
  let rates =
    ["idle_cpu_pct", "ping_pong_cpu_pct"].map(|metric| &find(&document, "metric", metric, FRAKTOR)["req_per_s"]);
  assert_eq!(rates, [&Value::Null, &json!(1_000_000.0)]);
}

#[test]
fn the_interval_of_the_median_follows_the_binomial_table() {
  // Order statistics for a 95% interval of the median, counted from 1: none below 6 samples, then
  // 1 and 6, 4 and 12 of 15, 16 and 30 of 45.
  assert_eq!([3, 5, 6, 15, 45].map(median_ranks), [(0, 2), (0, 4), (0, 5), (3, 11), (15, 29)]);
}

const G1: &str = "pekko_classic_jvm_g1gc";

fn trial(implementation: &'static str, name: &'static str, round: usize, output: Value) -> Trial {
  Trial { implementation, name, round, options: Vec::new(), outcome: Ok(output) }
}

/// Two processes with 1,000 requests each, the slowest of which took 100 and 300 us.
fn tail_trials() -> Vec<Trial> {
  let output = |slowest: u64| {
    json!({
      "latency_ns": [[1_000, 500], [2_000, 499], [slowest, 1]],
      "samples_ns": [],
      "jvm": {},
      "figures": {
        "wall_ns": 2e7, "cpu_user_ns": 2.5e7, "cpu_system_ns": 5e6, "generator_cpu_ns": 2e7,
        "gc_pause_count": 3, "gc_pause_ms": 7, "gc_pause_max_ms": 4, "requests_in_gc_pct": 1, "slowest_in_gc_pct": 90,
      },
    })
  };
  vec![trial(G1, "tail_steady", 1, output(100_000)), trial(G1, "tail_steady", 2, output(300_000))]
}

#[test]
fn the_tail_suite_shows_the_latency_of_single_requests() {
  let plan = Plan { requests: 1_000, ..Plan::SMOKE };
  let document = results(&plan, &[Suite::Tail], &tail_trials(), &json!({}));
  assert_eq!(document["tail"], json!({ "requests_per_trial": 1_000, "offered_req_per_s": 50_000.0 }));
  let row = find(&document, "scenario", "tail_steady", G1);
  assert_eq!((&row["total"], &row["ok"], &row["unit"]), (&json!(2_000), &json!(2_000), &json!("us/request")));
  assert_eq!((&row["min"], &row["max"]), (&json!(1.0), &json!(300.0)));
  // Two processes cannot narrow the interval of the median down, whatever the number of their requests.
  assert_eq!((&row["low"], &row["median"], &row["high"]), (&json!(1.5), &json!(1.5), &json!(1.5)));
  // The rate of the requests, which overlap, and not the inverse of their latency.
  assert_eq!(row["req_per_s"], json!(50_000.0));
}

#[test]
fn the_tail_suite_relates_spikes_pauses_and_cpu_time() {
  let plan = Plan { requests: 1_000, ..Plan::SMOKE };
  let document = resource_results(&plan, &[Suite::Tail], &tail_trials());
  assert_eq!(document["settings"]["actors"], json!(0));
  let figure = |metric: &str, column: &str| {
    let row = find(&document, "metric", &format!("tail_steady_{metric}"), G1);
    row[column].as_f64().unwrap_or_else(|| panic!("{metric} has no {column}"))
  };
  assert_eq!((figure("max_us", "min"), figure("max_us", "max")), (100.0, 300.0));
  // The rank of p99.9 among 1,000 is 998.001.
  assert!((figure("p999_us", "min") - 2.098).abs() < 1e-9);
  assert!((figure("spike_ratio", "min") - 2.098 / 1.5).abs() < 1e-9);
  assert_eq!((figure("gc_pause_count", "p50"), figure("gc_pause_ms", "p50")), (3.0, 7.0));
  assert_eq!((figure("requests_in_gc_pct", "p50"), figure("slowest_in_gc_pct", "p50")), (1.0, 90.0));
  // 10 of the 30 ms belong to the actors, for 2,000 messages in 20 ms.
  assert_eq!(figure("cpu_pct", "p50"), 50.0);
  assert_eq!(figure("cpu_ms_per_1m_messages", "p50"), 5_000.0);
  assert_eq!(figure("cpu_ms_per_1m_messages", "req_per_s"), 100_000.0);
}

#[test]
fn an_implementation_without_a_collector_has_no_pauses() {
  let mut output = tail_trials().remove(0).outcome.expect("the output");
  output.as_object_mut().expect("an object").remove("jvm");
  let trials = [trial(FRAKTOR, "tail_steady", 1, output), trial(FRAKTOR, "tail_steady", 2, json!({ "jvm": {} }))];
  let document = resource_results(&Plan::SMOKE, &[Suite::Tail], &trials);
  let row = find(&document, "metric", "tail_steady_gc_pause_ms", FRAKTOR);
  // A JVM that reports none has failed to measure them.
  assert_eq!((&row["ok"], &row["ko"], &row["max"]), (&json!(1), &json!(1), &json!(0.0)));
}

fn cold_trials(pekko: [f64; 3]) -> Vec<Trial> {
  let mut trials = Vec::new();
  for (implementation, sizes) in [(FRAKTOR, [10.0, 100.0, 1_000.0]), (PEKKO, pekko)] {
    for (name, kib) in DENSITY.into_iter().zip(sizes) {
      for round in 1..=2 {
        let figures = json!({ "held_actors": 64, "base_rss_kib": 2.0, "rss_kib": kib, "max_rss_kib": 2e3 });
        trials.push(trial(implementation, name, round, json!({ "figures": figures })));
      }
    }
  }
  trials
}

#[test]
fn the_density_names_the_smallest_and_where_it_changes() {
  let density = |pekko| {
    let document = results(&Plan::FULL, &[Suite::Cold], &cold_trials(pekko), &json!({}));
    let density = document["cold"]["density"].clone();
    let smallest =
      density["scales"].as_array().expect("scales").iter().map(|scale| scale["smallest"].clone()).collect();
    (Value::Array(smallest), density["crossovers"].clone())
  };
  assert_eq!(density([200.0, 300.0, 1_100.0]), (json!([FRAKTOR, FRAKTOR, FRAKTOR]), json!([])));
  assert_eq!(density([200.0, 300.0, 600.0]), (json!([FRAKTOR, FRAKTOR, PEKKO]), json!([[10_000, 100_000]])));
  assert_eq!(density([5.0, 300.0, 600.0]).1, json!([[1_000, 10_000], [10_000, 100_000]]));
}

#[test]
fn a_number_of_actors_that_one_side_did_not_hold_has_no_smallest() {
  let mut trials = cold_trials([200.0, 300.0, 600.0]);
  trials.retain(|trial| (trial.implementation, trial.name) != (PEKKO, "density_100k"));
  let document = results(&Plan::FULL, &[Suite::Cold], &trials, &json!({}));
  let density = &document["cold"]["density"];
  assert_eq!(density["scales"][2]["rss_kib"], json!({ FRAKTOR: 1_000.0, PEKKO: null }));
  assert_eq!((&density["scales"][2]["smallest"], &density["crossovers"]), (&Value::Null, &json!([])));
}

#[test]
fn the_cold_suite_shows_starts_memory_and_files() {
  let mut trials = cold_trials([200.0, 300.0, 600.0]);
  for (round, start) in [(1, 20e6), (1, 40e6), (2, 30e6), (2, 50e6)] {
    let figures = json!({ "rss_kib": start / 1e6, "max_rss_kib": 90 });
    trials.push(trial(PEKKO, "cold_ttfm", round, json!({ "samples_ns": [start], "figures": figures })));
  }
  let document = results(&Plan::SMOKE, &[Suite::Cold], &trials, &json!({}));
  let starts = find(&document, "scenario", "cold_ttfm", PEKKO);
  assert_eq!((&starts["total"], &starts["ok"], &starts["unit"]), (&json!(4), &json!(4), &json!("ms")));
  assert_eq!((&starts["min"], &starts["median"], &starts["max"]), (&json!(20.0), &json!(35.0), &json!(50.0)));

  let document = resource_results(&Plan::SMOKE, &[Suite::Cold], &trials);
  // One value for each round, as in every other row.
  let memory = find(&document, "metric", "cold_rss_kib", PEKKO);
  assert_eq!((&memory["total"], &memory["min"], &memory["max"]), (&json!(2), &json!(30.0), &json!(40.0)));
  let actors = find(&document, "metric", "density_10k_bytes_per_actor", FRAKTOR);
  assert_eq!((&actors["unit"], &actors["p50"]), (&json!("bytes/actor"), &json!(98.0 * 1024.0 / 64.0)));
}
