// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2009-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replay the four Pekko Timers.scala timeout error constructors.

extern crate fraktor_actor;

use std::{collections::BTreeMap, time::Duration};

use fraktor_stream_kernel::kernel::async_time::timers::{StreamTimeoutError, StreamTimeoutKind};
use serde::Deserialize;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Step {
  action: String,
  nanos: u64,
  kind: String,
  message: String,
}

fn replay(json: &str) -> Result<(), String> {
  let traces: BTreeMap<String, Vec<Step>> = serde_json::from_str(json).expect("timeout traces");
  let run = "timeoutErrorsTest";
  let steps = &traces[run];
  let cases = [
    ("initial", StreamTimeoutKind::Initial, Duration::from_secs(1)),
    ("completion", StreamTimeoutKind::Completion, Duration::from_secs(120)),
    ("idle", StreamTimeoutKind::Idle, Duration::from_millis(1500)),
    ("backpressure", StreamTimeoutKind::Backpressure, Duration::ZERO),
  ];
  if steps.len() != cases.len() {
    return Err(format!("{run} expected {} actions, got {}", cases.len(), steps.len()));
  }
  for (index, (step, (action, kind, timeout))) in steps.iter().zip(cases).enumerate() {
    if step.action != action {
      return Err(format!("{run} step {index} action: expected {action} | got {}", step.action));
    }
    let error = StreamTimeoutError::new(kind, timeout);
    for (field, expected, actual) in [
      ("nanos", step.nanos.to_string(), timeout.as_nanos().to_string()),
      ("kind", step.kind.clone(), format!("{:?}", error.kind())),
      ("message", step.message.clone(), error.message().to_owned()),
      ("display", step.message.clone(), error.to_string()),
    ] {
      if expected != actual {
        return Err(format!("{run} step {index} {} {field}: expected {expected} | got {actual}", step.action));
      }
    }
  }
  Ok(())
}

#[test]
fn replay_timeout_errors() {
  replay(include_str!("stream_timeout_error_traces.json")).unwrap();
}

#[test]
fn reject_wrong_unit() {
  let diff = replay(include_str!("stream_timeout_error_wrong_unit_traces.json")).unwrap_err();
  assert_eq!(
    diff,
    concat!(
      "timeoutErrorsTest step 2 idle message: expected No elements passed in the last 1500 seconds.",
      " | got No elements passed in the last 1500 milliseconds."
    )
  );
}

#[test]
fn reject_wrong_kind() {
  let diff = replay(include_str!("stream_timeout_error_wrong_kind_traces.json")).unwrap_err();
  assert_eq!(diff, "timeoutErrorsTest step 3 backpressure kind: expected Idle | got Backpressure");
}

#[test]
fn timeout_text_at_unit_boundaries() {
  let mut scale = 1_u64;
  for (factor, unit) in [
    (1, "nanosecond"),
    (1000, "microsecond"),
    (1000, "millisecond"),
    (1000, "second"),
    (60, "minute"),
    (60, "hour"),
    (24, "day"),
  ] {
    scale *= factor;
    // At 24 hours the next exact unit is a day.
    for count in 1..24 {
      let nanos = scale * count;
      let suffix = if count == 1 { "" } else { "s" };
      let error = StreamTimeoutError::new(StreamTimeoutKind::Idle, Duration::from_nanos(nanos));
      assert_eq!(error.message(), format!("No elements passed in the last {count} {unit}{suffix}."));
      if scale > 1 {
        for adjacent in [nanos - 1, nanos + 1] {
          let error = StreamTimeoutError::new(StreamTimeoutKind::Idle, Duration::from_nanos(adjacent));
          assert_eq!(error.message(), format!("No elements passed in the last {adjacent} nanoseconds."));
        }
      }
    }
  }
}
