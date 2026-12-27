// SPDX-License-Identifier: Apache-2.0

use std::hint::black_box;

use serde_json::{from_str, json, Value};

use super::{
  counting_allocator::HeapCounters,
  measurement::Plan,
  parse,
  protocol::{Tally, Workload, ELEMENTS},
  trial_report::{json, read_trial, write_trial, Trial},
  Task,
};

fn parsed(args: &[&str]) -> Result<(bool, Task), String> {
  parse(args.iter().map(|arg| (*arg).to_owned()))
}

#[test]
fn reads_the_command_line() {
  assert_eq!(parsed(&[]), Ok((false, Task::All("resource-results.json".into()))));
  assert_eq!(parsed(&["--smoke", "--output", "x.json"]), Ok((true, Task::All("x.json".into()))));
  assert_eq!(parsed(&["--impl", "actix_stream_handler"]), Ok((false, Task::One("actix_stream_handler".into()))));
  for (args, reason) in [
    (&["--impl"][..], "--impl needs a value"),
    (&["--impl", "actix_stream_handler", "--output", "x"], "takes no --output"),
    (&["--fast"], "unknown argument \"--fast\""),
  ] {
    assert!(parsed(args).unwrap_err().contains(reason), "{args:?}");
  }
}

#[test]
fn the_allocator_of_this_program_counts() {
  const MIB: usize = 1024 * 1024;
  let before = HeapCounters::read();
  let block = black_box(vec![1_u8; 64 * MIB]);
  let held = HeapCounters::read();
  drop(block);
  assert!(held.live_bytes - before.live_bytes >= 63 * MIB as u64, "{before:?} {held:?}");
}

fn sum(items: u64) -> Tally {
  Tally { items, elements: ELEMENTS, checksum: ELEMENTS * (ELEMENTS - 1) / 2 }
}

#[test]
fn accepts_only_complete_runs() {
  Workload::MapAsyncUnordered.check()(Tally { checksum: 3 * sum(0).checksum, ..sum(ELEMENTS) });
  Workload::Batch.check()(sum(ELEMENTS.div_ceil(32)));
  Workload::Conflate.check()(sum(1));
}

#[test]
#[should_panic(expected = "Conflate")]
fn refuses_a_run_that_lost_an_element() {
  Workload::Conflate.check()(Tally { elements: ELEMENTS - 1, ..sum(1) });
}

#[test]
#[should_panic(expected = "Conflate: 10000 items")]
fn refuses_a_conflate_that_aggregated_nothing() {
  Workload::Conflate.check()(sum(ELEMENTS));
}

#[test]
#[should_panic(expected = "Batch: 312 items")]
fn refuses_a_batch_that_exceeded_its_limit() {
  Workload::Batch.check()(sum(312));
}

#[test]
#[should_panic(expected = "MapAsync")]
fn refuses_an_ordered_run_that_is_out_of_order() {
  let values = (0..ELEMENTS).rev().map(|value| 3 * value);
  Workload::MapAsync.check()(values.fold(Tally::default(), Tally::append));
}

/// Every figure of a trial, as the program prints them.
fn trial(value: f64) -> Trial {
  let mut names = ["bytes_per_stream", "allocs_per_stream", "peak_bytes", "post_completion_live_bytes"]
    .into_iter()
    .chain(["max_rss_kib", "idle_cpu_pct"])
    .map(str::to_owned)
    .collect::<Vec<_>>();
  for workload in ["linear_pipeline", "bounded_backpressure", "map_async", "map_async_unordered", "batch", "conflate"] {
    for figure in ["allocs_per_elem", "bytes_per_elem", "cpu_pct", "cpu_ms_per_1m_elem", "sys_ratio_pct", "ns_per_elem"]
    {
      names.push(format!("{workload}_{figure}"));
    }
  }
  read_trial(&write_trial(&names.iter().map(|name| (name.as_str(), value)).collect::<Vec<_>>()))
}

#[test]
fn a_trial_without_every_finite_figure_is_a_failure() {
  assert_eq!(trial(-0.25).unwrap()["post_completion_live_bytes"], -0.25);
  assert!(trial(f64::NAN).unwrap_err().contains("invalid type: null, expected f64"));
  let short = write_trial(&[("bytes_per_stream", 1.0)]);
  assert_eq!(read_trial(&short), Err("the trial printed no allocs_per_stream".into()));
}

#[test]
fn a_failed_trial_is_counted_and_named_but_not_measured() {
  let trials = vec![trial(100.0), Err("no \"reply\"\nafter 30s".into()), trial(300.0), trial(200.0)];
  let text = json(&Plan::smoke(), &[("a", trials), ("b", vec![Err("exit status: 1".into())])]);
  let data: Value = from_str(&text).unwrap();
  let results = data["results"].as_array().unwrap();
  assert_eq!(results.len(), 36 * 2);
  let entry = |metric: &str, implementation: &str| {
    results.iter().find(|entry| entry["metric"] == metric && entry["implementation"] == implementation).unwrap()
  };
  // 200 ns per element are 5 million elements per second.
  for (metric, unit, rate) in
    [("bytes_per_stream", "bytes/stream", Value::Null), ("map_async_cpu_ms_per_1m_elem", "ms/1M elem", json!(5e6))]
  {
    let expected = json!({
      "implementation": "a", "metric": metric, "unit": unit, "total": 4, "ok": 3, "ko": 1, "ko_pct": 25.0,
      "req_per_s": rate, "min": 100.0, "p50": 200.0, "p75": 250.0, "p90": 280.0, "p95": 290.0, "p99": 298.0,
      "max": 300.0, "mean": 200.0, "stddev": 100.0,
    });
    assert_eq!(*entry(metric, "a"), expected);
  }
  let failed = entry("peak_bytes", "b");
  assert_eq!((&failed["ok"], &failed["ko_pct"], &failed["min"]), (&json!(0), &json!(100.0), &Value::Null));
  assert_eq!(data["failures"][0], json!({"implementation": "a", "trial": 2, "reason": "no \"reply\" after 30s"}));
}
