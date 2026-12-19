// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// contributor license agreements. See the NOTICE file distributed with
// this work for additional information regarding copyright ownership.
// The ASF licenses this file to You under the Apache License, Version 2.0
// (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
//    http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

// Ported from Pekko v2.0.0 (SHA 9fbd2283b1cf701c90a1223bf621942c191db61f):
// testkit/src/test/scala/org/apache/pekko/testkit/metrics/FileDescriptorMetricSetSpec.scala
//
// The original cancels where the JVM has no `UnixOperatingSystemMXBean`. The
// port's gauges read the operating system directly and fail with
// `ErrorKind::Unsupported` where the platform has no reading; the case ends
// there without checking, as the original's `cancel` does.

use std::io::ErrorKind;

use fraktor_testkit::metrics_kit::{
  file_descriptor::{FileDescriptorGauge, FileDescriptorMetricSet},
  FileDescriptorValue,
};
use serde::Deserialize;

#[test]
fn read_file_descriptor_counts_through_the_public_management_interface() {
  let gauges = FileDescriptorMetricSet::new().gauges();
  let gauge =
    |name: &str| gauges.iter().find(|(key, _)| *key == name).map(|(_, gauge)| gauge).expect("the gauge is in the set");

  let open = match gauge("file-descriptors.open").value() {
    | Ok(FileDescriptorValue::Open(count)) => count,
    | Err(error) if error.kind() == ErrorKind::Unsupported => return,
    | other => panic!("the open gauge reads a count, not {other:?}"),
  };
  let max = match gauge("file-descriptors.max").value() {
    | Ok(FileDescriptorValue::Max(limit)) => limit,
    | other => panic!("the max gauge reads a limit, not {other:?}"),
  };

  // The original also checks `open >= 0`, which an unsigned count always is.
  assert!(max >= open, "the limit {max} is at least the open count {open}");
}

#[derive(Deserialize)]
struct Trace {
  #[serde(rename = "publicGaugesTest")]
  steps: [Row; 5],
}

#[derive(Deserialize)]
struct Row {
  action: String,
  names: Vec<String>,
  unix: Vec<String>,
  unsupported: Vec<String>,
}

fn observe(gauge: &FileDescriptorGauge) -> &'static str {
  match gauge.value() {
    | Ok(FileDescriptorValue::Open(_)) => "Open",
    | Ok(FileDescriptorValue::Max(_)) => "Max",
    | Ok(FileDescriptorValue::Ratio(value)) if value.is_nan() && cfg!(not(unix)) => "NaN",
    | Ok(FileDescriptorValue::Ratio(value)) if value.is_nan() || value.is_finite() && value >= 0.0 => "Ratio",
    | Err(error) if error.kind() == ErrorKind::Unsupported => "Unsupported",
    | unexpected => panic!("unexpected file descriptor result: {unexpected:?}"),
  }
}

#[derive(Debug, PartialEq, Eq)]
struct Difference {
  step: usize,
  action: String,
  field: &'static str,
  expected: Vec<String>,
  actual: Vec<String>,
}

fn replay(json: &str) -> Result<(), Difference> {
  let trace: Trace = serde_json::from_str(json).expect("file descriptor trace");
  let set = FileDescriptorMetricSet::new();
  let mut gauges = Vec::new();
  for (step, row) in trace.steps.into_iter().enumerate() {
    assert_eq!(row.action, ["init", "gauges", "read", "gauges", "read"][step], "action at step {step}");
    let mut values = Vec::new();
    match row.action.as_str() {
      | "init" => gauges.clear(),
      | "gauges" => gauges = set.gauges().to_vec(),
      | "read" => values = gauges.iter().map(|(_, gauge)| observe(gauge).to_owned()).collect(),
      | other => panic!("unknown gauge action {other}"),
    }
    let names = gauges.iter().map(|(name, _)| (*name).to_owned()).collect::<Vec<_>>();
    if names != row.names {
      return Err(Difference { step, action: row.action, field: "names", expected: row.names, actual: names });
    }
    let expected = if cfg!(unix) { row.unix } else { row.unsupported };
    if values != expected {
      return Err(Difference { step, action: row.action, field: "values", expected, actual: values });
    }
  }
  Ok(())
}

#[test]
fn public_descriptor_gauges_follow_quint() {
  replay(include_str!("file_descriptor_traces.json")).expect("gauge names and public value variants");
}

#[test]
fn rejects_swapped_gauge_names() {
  let difference = replay(include_str!("file_descriptor_swapped_traces.json")).expect_err("swapped gauge names");
  assert_eq!(difference.step, 1);
  assert_eq!(difference.action, "gauges");
  assert_eq!(difference.field, "names");
  assert_eq!(difference.expected, ["file-descriptors.max", "file-descriptors.open", "file-descriptors.ratio"]);
  assert_eq!(difference.actual, ["file-descriptors.open", "file-descriptors.max", "file-descriptors.ratio"]);
}
