// SPDX-License-Identifier: Apache-2.0
use serde_json::{json, Value};

use super::{
  super::bench_suite::{ACTOR_COMPARE, STREAM_COMPARE},
  render, Suite,
};

const IMPLEMENTATIONS: [&str; 2] = ["actix", "xtra"];
const ACTORS: Suite = Suite { implementations: &IMPLEMENTATIONS, ..ACTOR_COMPARE };

/// Two trials of every metric with the values 1 and 3.
fn document() -> Value {
  let results: Vec<_> = ACTORS
    .memory
    .iter()
    .chain(ACTORS.cpu)
    .flat_map(|metric| {
      IMPLEMENTATIONS.map(|implementation| {
        json!({
          "implementation": implementation, "metric": metric.id, "unit": metric.unit, "total": 2, "ok": 2, "ko": 0,
          "ko_pct": 0.0, "req_per_s": metric.rate.then_some(5e6), "min": 1.0, "p50": 2.0, "p75": 2.5, "p90": 2.8,
          "p95": 2.9, "p99": 2.98, "max": 3.0, "mean": 2.0, "stddev": 1.25,
        })
      })
    })
    .collect();
  json!({
    "settings": {"smoke": false, "optimized": true, "trials": 2, "actors": 1000, "idle_ms": 200,
                 "warm_up_batches": 3, "memory_batches": 4, "cpu_batches": 20},
    "results": results,
    "failures": [],
  })
}

#[test]
fn shows_a_table_for_every_metric() {
  let text = render(&document(), &ACTORS).unwrap();
  let (memory, cpu) = text.split_once("## CPU Load & Efficiency\n").unwrap();
  assert!(memory.starts_with("## Memory Usage\n"), "{memory}");
  assert_eq!([memory, cpu].map(|part| part.matches("\n### ").count()), [9, 10]);
  let distribution = "1.000 | 2.000 | 2.500 | 2.800 | 2.900 | 2.980 | 3.000 | 2.000 | 1.250 |";
  let table = |title: &str| text.split(&format!("### {title}\n")).nth(1).unwrap().lines().nth(3).unwrap().to_owned();
  assert_eq!(table("Resident heap (bytes/actor)"), format!("| `actix` | 2 | 2 | 0 | 0.0% | — | {distribution}"));
  assert_eq!(
    table("4 Senders kernel share of CPU time (%)"),
    format!("| `actix` | 2 | 2 | 0 | 0.0% | 5000000 | {distribution}")
  );
  assert!(text.contains(": 1000 actors, 200 ms idle, and 3 warm-up batches"), "{text}");
  assert!(text.contains("every thread of the process, the senders included;"), "{text}");
  assert!(!text.contains("smoke run") && !text.contains("unoptimized") && !text.contains("Failed trials"), "{text}");
}

#[test]
fn shows_failed_trials_and_says_what_a_smoke_run_is() {
  let mut data = document();
  data["settings"]["smoke"] = json!(true);
  data["settings"]["optimized"] = json!(false);
  let failed = &mut data["results"][1];
  for name in ["min", "p50", "p75", "p90", "p95", "p99", "max", "mean", "stddev"] {
    failed[name] = Value::Null;
  }
  failed["ok"] = json!(0);
  failed["ko"] = json!(2);
  failed["ko_pct"] = json!(100.0);
  data["failures"] = json!([{"implementation": "xtra", "trial": 1, "reason": "stop: timed out"}]);
  let text = render(&data, &ACTORS).unwrap();
  assert!(text.contains("| `xtra` | 2 | 0 | 2 | 100.0% | — |"), "{text}");
  for part in ["- `xtra`, trial 1: stop: timed out", "**smoke run**", "**unoptimized** build"] {
    assert!(text.contains(part), "missing {part}: {text}");
  }
}

/// The reason a document with one change is refused.
fn reason(change: impl Fn(&mut Value)) -> String {
  let mut data = document();
  change(&mut data);
  render(&data, &ACTORS).unwrap_err()
}

#[test]
fn refuses_a_document_that_does_not_fill_the_tables() {
  let results = |data: &mut Value, change: &dyn Fn(&mut Vec<Value>)| change(data["results"].as_array_mut().unwrap());
  assert_eq!(reason(|data| results(data, &|rows| drop(rows.pop()))), "mpsc_contention_sys_ratio_pct/xtra: missing");
  assert_eq!(
    reason(|data| results(data, &|rows| drop(rows.remove(0)))),
    "bytes_per_actor/xtra: found where bytes_per_actor/actix belongs"
  );
  assert_eq!(
    reason(|data| results(data, &|rows| rows.push(rows[0].clone()))),
    "bytes_per_actor/actix: not in the tables"
  );
  assert_eq!(
    reason(|data| data["results"][0]["ok"] = json!(1)),
    "bytes_per_actor/actix: 1 OK and 0 KO of 2, for 2 trials"
  );
  assert_eq!(reason(|data| data["results"][0]["ko_pct"] = json!(50.0)), "bytes_per_actor/actix: ko_pct is 50");
  assert_eq!(
    reason(|data| data["results"][0]["req_per_s"] = json!(5.0)),
    "bytes_per_actor/actix: req_per_s is Some(5.0)"
  );
  assert_eq!(
    reason(|data| data["results"][0]["p99"] = Value::Null),
    "bytes_per_actor/actix: the figures do not match 2 OK trials"
  );
  assert_eq!(
    reason(|data| data["results"][0]["unit"] = json!("KiB")),
    "bytes_per_actor/actix: the unit is \"KiB\", not \"bytes/actor\""
  );
  assert_eq!(reason(|data| data["unit"] = json!(1)).split('`').nth(1), Some("unit"));
  let of_actors = render(&document(), &STREAM_COMPARE).unwrap_err();
  assert_eq!(of_actors, "bytes_per_actor/actix: found where bytes_per_stream/fraktor_stream_std belongs");
}
