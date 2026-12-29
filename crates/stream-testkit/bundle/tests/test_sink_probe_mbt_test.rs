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

//! 1:1 MBT replay of `crates/stream-testkit/bundle/specs/interface/test_sink_probe_contract.qnt` against the
//! assertions of [`TestSubscriber`] (`StreamTestKitSpec.scala`).

use std::{
  collections::BTreeMap,
  env,
  panic::{self, AssertUnwindSafe},
  time::Duration,
};

use fraktor_stream_kernel::kernel::{
  boundary::{Subscriber, Subscription},
  error::StreamError,
  sync::Arc,
};
use fraktor_stream_testkit::testkit::TestSubscriber;
use serde::Deserialize;

#[derive(Deserialize, Debug, Clone, PartialEq, Eq)]
struct TraceRow {
  action: String,
  verdict: String,
  failure: String,
  collected: Vec<i32>,
}

/// The verdict of the last assertion, in the units of the model.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Observed {
  verdict: String,
  failure: String,
  collected: Vec<i32>,
}

impl Observed {
  fn of(row: &TraceRow) -> Self {
    Self { verdict: row.verdict.clone(), failure: row.failure.clone(), collected: row.collected.clone() }
  }

  fn initial() -> Self {
    Self { verdict: String::from("none"), failure: String::new(), collected: Vec::new() }
  }
}

struct NoopSubscription;

impl Subscription for NoopSubscription {
  fn request(&self, _n: i64) -> Result<(), StreamError> {
    Ok(())
  }

  fn cancel(&self) -> Result<(), StreamError> {
    Ok(())
  }
}

struct Replay {
  probe: Arc<TestSubscriber<i32>>,
  error: StreamError,
  observed: Observed,
}

impl Replay {
  fn new() -> Self {
    let probe = TestSubscriber::<i32>::probe();
    probe.on_subscribe(Arc::new(NoopSubscription)).expect("on_subscribe");
    Self { probe, error: StreamError::from_message("boom"), observed: Observed::initial() }
  }

  fn apply(&mut self, action: &str) {
    let (name, argument) = match action.split_once('(') {
      | Some((name, rest)) => (name, rest.trim_end_matches(')')),
      | None => (action, ""),
    };
    let window = dilated(Duration::from_millis(20));
    match name {
      | "emitNext" => self.probe.on_next(value(argument)).expect("on_next"),
      | "emitError" => self.probe.on_error(self.error.clone()).expect("on_error"),
      | "emitComplete" => self.probe.on_complete().expect("on_complete"),
      | "expectNextOrError" => {
        let error = self.error.clone();
        self.check(|probe| {
          probe.expect_next_or_error(value(argument), &error);
        });
      },
      | "expectError" => self.check(|probe| {
        probe.expect_error();
      }),
      | "expectComplete" => self.check(|probe| {
        probe.expect_complete();
      }),
      | "expectNextPF" => self.check(|probe| probe.expect_next_pf(partial(value(argument)))),
      | "expectNextChainingPF" => self.check(|probe| {
        probe.expect_next_chaining_pf(partial(value(argument)));
      }),
      | "expectNextWithTimeoutPF" => {
        self.check(|probe| probe.expect_next_with_timeout_pf(window, partial(value(argument))));
      },
      | "expectNextChainingPFWithin" => self.check(|probe| {
        probe.expect_next_chaining_with_timeout_pf(window, partial(value(argument)));
      }),
      | "expectNextElements" => {
        let elements: Vec<i32> = serde_json::from_str(argument).expect("expectNextElements argument");
        self.check(|probe| {
          probe.expect_next_n_elements(elements);
        });
      },
      | "toStrict" => {
        let mut collected = Vec::new();
        self.check(|probe| collected = probe.to_strict(window));
        if self.observed.verdict == "pass" {
          self.observed.collected = collected;
        }
      },
      | other => panic!("unknown action {other}"),
    }
  }

  fn check(&mut self, check: impl FnOnce(&TestSubscriber<i32>)) {
    let probe = &self.probe;
    self.observed = match panic::catch_unwind(AssertUnwindSafe(|| check(probe))) {
      | Ok(()) => Observed { verdict: String::from("pass"), failure: String::new(), ..self.observed.clone() },
      | Err(payload) => {
        let message = payload
          .downcast_ref::<String>()
          .cloned()
          .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_owned()))
          .or_else(|| {
            payload.downcast_ref::<(String, StreamError)>().map(|(message, cause)| {
              assert!(cause.same_instance(&self.error));
              message.clone()
            })
          })
          .expect("expected a probe diagnostic");
        let (failure, collected) = classify(&message, &self.observed.collected);
        Observed { verdict: String::from("fail"), failure, collected }
      },
    };
  }
}

/// The model's failure kind of a probe assertion message, and what `toStrict` reports it collected.
fn classify(message: &str, collected: &[i32]) -> (String, Vec<i32>) {
  if let Some(rest) = message.strip_prefix("toStrict received OnError") {
    let (_, elements) = rest.split_once("Accumulated elements: ").expect("missing collected elements");
    let (list, _) = elements.split_once(", cause: ").expect("missing stream error");
    return (String::from("on-error"), serde_json::from_str(list).expect("collected elements in toStrict message"));
  }
  let failure =
    if message.starts_with("timeout (") && message.ends_with(") during expectMsg: message matching partial function") {
      "timeout"
    } else if message == "expected: message matching partial function but got unexpected message OnNext" {
      "no-match"
    } else if message.starts_with("expected OnComplete, got OnError(")
      || message == "expected OnComplete, got OnNext"
      || message == "expected OnError, got OnNext"
      || message.contains("expected OnNext(") && message.contains(", got OnNext(")
    {
      "mismatch"
    } else {
      panic!("unexpected probe assertion: {message}")
    };
  (String::from(failure), collected.to_vec())
}

fn value(argument: &str) -> i32 {
  argument.parse().expect("integer action argument")
}

fn partial(defined_at: i32) -> impl FnOnce(&i32) -> Option<()> {
  move |&n| (n == defined_at).then_some(())
}

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

/// Replays `rows` and returns the first step whose observed verdict departs from the row.
fn first_divergence(rows: &[TraceRow]) -> Option<(usize, Observed)> {
  let mut replay = Replay::new();
  for (step, row) in rows.iter().enumerate() {
    if row.action != "init" {
      replay.apply(&row.action);
    }
    if replay.observed != Observed::of(row) {
      return Some((step, replay.observed.clone()));
    }
  }
  None
}

fn traces(json: &str) -> BTreeMap<String, Vec<TraceRow>> {
  let traces: BTreeMap<String, Vec<TraceRow>> = serde_json::from_str(json).expect("decode traces");
  assert!(!traces.is_empty());
  traces
}

#[test]
fn test_sink_probe_runs_replay() {
  for (run_name, rows) in traces(include_str!("test_sink_probe_traces.json")) {
    if let Some((step, observed)) = first_divergence(&rows) {
      panic!("{run_name} step {step} ({}): expected {:?}, observed {observed:?}", rows[step].action, rows[step]);
    }
  }
}

#[test]
fn test_sink_probe_rejects_lenient_mutants() {
  // Mutant fixture negative control: the mutant passes expectComplete on OnError, reports a
  // timeout as a mismatch, and drops what toStrict collected. The probe must follow each run up to
  // the mutated assertion and part from it there.
  let mutants = traces(include_str!("test_sink_probe_lenient_traces.json"));
  assert_eq!(mutants.len(), 3);
  for (run_name, rows) in mutants {
    let (step, observed) =
      first_divergence(&rows).unwrap_or_else(|| panic!("{run_name}: the probe follows the mutant"));
    assert_eq!(step, rows.len() - 1, "{run_name}: the probe parts from the mutant at its last assertion");
    let (action, failure, collected) = match run_name.as_str() {
      | "expectCompleteRejectsErrorTest" => ("expectComplete", "mismatch", vec![]),
      | "expectNextWithTimeoutPFTimesOutTest" => ("expectNextWithTimeoutPF(1)", "timeout", vec![]),
      | "toStrictFailsOnErrorWithPrefixTest" => ("toStrict", "on-error", vec![1, 2]),
      | _ => panic!("unexpected mutant {run_name}"),
    };
    assert_eq!(rows[step].action, action, "{run_name}");
    let expected = Observed { verdict: String::from("fail"), failure: String::from(failure), collected };
    assert_eq!(observed, expected, "{run_name}");
  }
}
