// SPDX-License-Identifier: Apache-2.0
use serde_json::json;

use super::{table, Row};

#[test]
fn shows_the_fourteen_columns_after_the_implementation() {
  let failed = Row {
    implementation: "xtra".into(),
    total:          4,
    ok:             1,
    req_per_s:      None,
    distribution:   [None; 9],
  };
  let shown = table("Ping-Pong (µs/rt)", &[Row::complete("actix", &[4.0, 1.0, 2.0, 3.0], 400_000.4), failed]);
  let lines: Vec<_> = shown.lines().collect();
  assert_eq!(lines[0], "### Ping-Pong (µs/rt)");
  assert_eq!(
    lines[2],
    "| Implementation | Total | OK | KO | % KO | Req/s | Min | p50 | p75 | p90 | p95 | p99 | Max | Mean | Std Dev |"
  );
  assert_eq!(lines[3].matches("---").count(), 15);
  assert_eq!(
    lines[4],
    "| `actix` | 4 | 4 | 0 | 0.0% | 400000 | 1.000 | 2.500 | 3.250 | 3.700 | 3.850 | 3.970 | 4.000 | 2.500 | 1.291 |"
  );
  assert_eq!(lines[5], "| `xtra` | 4 | 1 | 3 | 75.0% | — | — | — | — | — | — | — | — | — | — |");
}

#[test]
fn one_sample_has_no_standard_deviation() {
  let row = json!(Row::complete("actix", &[2.0], 0.5).json());
  let expected = json!({
    "total": 1, "ok": 1, "ko": 0, "ko_pct": 0.0, "req_per_s": 0.5, "min": 2.0, "p50": 2.0, "p75": 2.0, "p90": 2.0,
    "p95": 2.0, "p99": 2.0, "max": 2.0, "mean": 2.0, "stddev": null,
  });
  assert_eq!(row, expected);
}
