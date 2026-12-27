// SPDX-License-Identifier: Apache-2.0
use check_domain::bench_report::Reading;
use serde_json::json;

use super::{
  super::bench_suite::{Unit, ACTOR_COMPARE, STREAM_COMPARE},
  cpu_model, picoseconds, samples, Case,
};

fn rounded(value: f64) -> String {
  format!("{value:.3}")
}

#[test]
fn converts_batch_times_to_the_units_of_the_readme() {
  // 1,000 round trips in 1.55 ms.
  assert_eq!(rounded(Unit::Micros("us").shown(1.55)), "1.550");
  assert_eq!(rounded(Unit::Nanos("ns").shown(1.55)), "1550.000");
  // The README's profiling section pairs 5.72 ms per 10,000 messages with 1.748M msg/s.
  assert_eq!(rounded(Unit::Millions("M/s").shown(0.572)), "1.748");
}

#[test]
fn a_rate_swaps_the_bounds_of_the_time() {
  let reading =
    Reading::Measured { batch: 10_000, lower: 2_000_000_000, median: 2_500_000_000, upper: 4_000_000_000 };
  let shown = |scenario| {
    let case = Case { implementation: "actix", scenario, reading, samples: Vec::new(), detail: String::new() };
    let cell = case.cell().unwrap();
    [cell.low, cell.median, cell.high].map(rounded)
  };
  assert_eq!(shown(&ACTOR_COMPARE.scenarios[1]), ["2.500", "4.000", "5.000"]);
  assert_eq!(shown(&ACTOR_COMPARE.scenarios[0]), ["0.200", "0.250", "0.400"]);
  assert_eq!(shown(&STREAM_COMPARE.scenarios[0]), ["200.000", "250.000", "400.000"]);
}

#[test]
fn rejects_times_that_are_not_whole_picoseconds_in_range() {
  assert_eq!(picoseconds(&json!(1.2346), "x"), Ok(1235));
  assert_eq!(picoseconds(&json!(-1.0), "x"), Err("estimates.json: median x -1 ns is out of range".into()));
  assert_eq!(picoseconds(&json!(1e300), "x").unwrap_err().split(" ns ").last(), Some("is out of range"));
  assert_eq!(picoseconds(&json!(null), "x"), Err("estimates.json: median x is not a number".into()));
}

#[test]
fn reads_the_first_cpu_model_of_proc_cpuinfo() {
  let text =
    "processor\t: 0\nvendor_id\t: AuthenticAMD\nmodel\t\t: 1\nmodel name\t: AMD EPYC 7763 64-Core Processor\n\n\
              processor\t: 1\nmodel name\t: other\n";
  assert_eq!(cpu_model(text), Some("AMD EPYC 7763 64-Core Processor"));
  assert_eq!(cpu_model("processor\t: 0\nBogoMIPS\t: 50.00\n"), None);
}

#[test]
fn computes_the_statistics_of_sample_json() {
  // 10, 20, 30, 40 and 100 us per iteration, in no order.
  let sample = json!({"iters": [1.0, 2.0, 1.0, 4.0, 1.0], "times": [40e3, 40e3, 100e3, 40e3, 30e3]});
  let reading = Reading::Measured { batch: 10, lower: 1, median: 1, upper: 1 };
  let row = |scenario| {
    let samples = samples(&sample).unwrap();
    let row = Case { implementation: "actix", scenario, reading, samples, detail: String::new() }.row().unwrap();
    assert_eq!((row.total, row.ok), (5, 5));
    (rounded(row.req_per_s.unwrap()), row.distribution.map(|figure| rounded(figure.unwrap())))
  };
  // Min, p50, p75, p90, p95, p99, max, mean and standard deviation of 1, 2, 3, 4 and 10 us per
  // element.
  let times = ["1.000", "3.000", "4.000", "7.600", "8.800", "9.760", "10.000", "4.000", "3.536"];
  assert_eq!(row(&ACTOR_COMPARE.scenarios[0]), ("250000.000".into(), times.map(String::from)));
  // The same for 0.1, 0.25, 1/3, 0.5 and 1 M elements per second. The rate stays that of the mean
  // time.
  let rates = ["0.100", "0.333", "0.500", "0.800", "0.900", "0.980", "1.000", "0.437", "0.346"];
  assert_eq!(row(&ACTOR_COMPARE.scenarios[1]), ("250000.000".into(), rates.map(String::from)));
}

#[test]
fn rejects_samples_without_a_time_per_iteration() {
  let reason = |sample| samples(&sample).unwrap_err();
  assert_eq!(reason(json!({"times": [1.0]})), "sample.json: no iters");
  assert_eq!(reason(json!({"iters": [], "times": []})), "sample.json: 0 iters and 0 times");
  assert_eq!(reason(json!({"iters": [1.0], "times": [1.0, 2.0]})), "sample.json: 1 iters and 2 times");
  assert_eq!(reason(json!({"iters": [0.0], "times": [1.0]})), "sample.json: 0.0 in iters is not a positive number");
}
