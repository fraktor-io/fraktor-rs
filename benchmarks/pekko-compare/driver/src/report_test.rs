// SPDX-License-Identifier: Apache-2.0

use std::collections::BTreeSet;

use super::*;

const FRAKTOR: &str = "fraktor_classic_std";
const PEKKO: &str = "pekko_classic_jvm";
const CLASSIC: &[Suite] = &[Suite::Classic];
const COLUMNS: &str = "total ok ko ko_pct req_per_s min p50 p75 p90 p95 p99 max mean stddev";

/// Two rounds of every trial, in which the second `ping_pong` of Pekko fails.
fn trials() -> Vec<Trial> {
  let mut trials = Vec::new();
  for round in 1..=2 {
    for name in SCENARIOS.iter().map(|scenario| scenario.id).chain([RESOURCES]) {
      for implementation in [FRAKTOR, PEKKO] {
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
fn both_suites_together_have_the_rows_of_each() {
  let all = Suite::select("all").expect("the name of both suites");
  let (times, usage) =
    (results(&Plan::SMOKE, all, &trials(), &json!({})), resource_results(&Plan::SMOKE, all, &trials()));
  for (document, key, rows) in [(&times, "scenario", 4), (&usage, "metric", 2 + 3 * 3)] {
    let found: BTreeSet<_> = document["results"]
      .as_array()
      .expect("rows")
      .iter()
      .map(|row| (row["implementation"].to_string(), row[key].to_string()))
      .collect();
    assert_eq!(found.len(), 4 * rows);
    for implementation in ["fraktor_classic_std", "pekko_classic_jvm", "fraktor_typed_std", "pekko_typed_jvm"] {
      assert_eq!(found.iter().filter(|(name, _)| *name == format!("{implementation:?}")).count(), rows);
    }
  }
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
