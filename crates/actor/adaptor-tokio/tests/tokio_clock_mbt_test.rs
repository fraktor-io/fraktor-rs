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

//! Replays the named runs of `crates/actor/adaptor-tokio/specs/interface/tokio_clock_contract.qnt`
//! from `tokio_clock_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py tokio_clock`) on a real
//! [`TokioClock`] (#2176).
//!
//! The clock's own runtime and the other runtime are `current_thread`
//! runtimes whose clocks start paused, so every reading is exact and the
//! replay waits for no wall-clock time. `advance` moves the own runtime's
//! clock by hand; `sleepOnRuntime` sleeps in a task of the own runtime, which
//! the paused runtime ends by moving its time to the sleep's deadline, and
//! reads the clock in that task when it wakes; `readInOther` reads from
//! inside the other runtime's `block_on`; `dropRuntime` drops the own runtime
//! while the clock lives on. A read that panics is recorded as `Panicked`.
//!
//! After each step the replay compares the last read, field by field, with
//! the model. The negative controls replay the runs of the broken modes; each
//! must diverge from the real clock at the step and field that show the
//! mistake.

use std::{
  collections::BTreeMap,
  panic::{catch_unwind, AssertUnwindSafe},
  thread,
  time::Duration,
};

use fraktor_actor_adaptor_tokio::TokioClock;
use fraktor_actor_port::Clock;
use serde::Deserialize;
use tokio::{
  runtime::{Builder, Runtime},
  time::{advance, sleep},
};

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  outcome: String,
  elapsed_ms: Option<u64>,
}

#[derive(Debug, Deserialize)]
struct Row {
  action: String,
  s: Observed,
}

#[derive(Debug)]
struct Diverged {
  step: usize,
  action: String,
  field: &'static str,
  model: String,
  real: String,
}

fn paused_runtime() -> Runtime {
  Builder::new_current_thread().enable_time().start_paused(true).build().expect("a paused runtime builds")
}

fn seconds(argument: &str) -> Duration {
  Duration::from_secs(argument.parse().expect("a whole number of seconds"))
}

/// Reads `clock`, recording a panic as `Panicked`.
fn read(clock: &TokioClock) -> Observed {
  match catch_unwind(AssertUnwindSafe(|| clock.monotonic())) {
    | Ok(elapsed) => Observed {
      outcome: String::from("Elapsed"),
      elapsed_ms: Some(u64::try_from(elapsed.as_millis()).expect("the reading fits in u64")),
    },
    | Err(_) => Observed { outcome: String::from("Panicked"), elapsed_ms: None },
  }
}

struct Replay {
  own: Option<Runtime>,
  other: Runtime,
  clock: Option<TokioClock>,
  last: Observed,
}

impl Replay {
  fn new() -> Self {
    Self {
      own: Some(paused_runtime()),
      other: paused_runtime(),
      clock: None,
      last: Observed { outcome: String::from("Unread"), elapsed_ms: None },
    }
  }

  fn own(&self) -> &Runtime {
    self.own.as_ref().expect("the own runtime is alive")
  }

  fn clock(&self) -> &TokioClock {
    self.clock.as_ref().expect("the clock was created")
  }

  fn step(&mut self, action: &str) {
    let (name, argument) = match action.split_once('(') {
      | Some((name, rest)) => (name, rest.trim_end_matches(')')),
      | None => (action, ""),
    };
    match name {
      | "initWith" => {},
      | "createClock" => self.clock = Some(TokioClock::new(self.own().handle())),
      | "advance" => self.own().block_on(advance(seconds(argument))),
      | "advanceOther" => self.other.block_on(advance(seconds(argument))),
      | "sleepOnRuntime" => {
        let clock = self.clock();
        let duration = seconds(argument);
        self.last = self.own().block_on(async move {
          sleep(duration).await;
          read(clock)
        });
      },
      | "readOutside" => {
        let clock = self.clock();
        self.last = thread::scope(|scope| scope.spawn(|| read(clock)).join().expect("the reader thread ends"));
      },
      | "readInOther" => {
        let clock = self.clock();
        self.last = self.other.block_on(async move { read(clock) });
      },
      | "dropRuntime" => drop(self.own.take()),
      | other => panic!("unknown action in tokio_clock trace: {action} ({other})"),
    }
  }

  fn check(&self, step: usize, action: &str, expected: &Observed) -> Result<(), Diverged> {
    let diverged =
      |field, model: String, real: String| Diverged { step, action: action.to_owned(), field, model, real };
    if self.last.outcome != expected.outcome {
      return Err(diverged("outcome", expected.outcome.clone(), self.last.outcome.clone()));
    }
    if self.last.elapsed_ms != expected.elapsed_ms {
      return Err(diverged("elapsedMs", format!("{:?}", expected.elapsed_ms), format!("{:?}", self.last.elapsed_ms)));
    }
    Ok(())
  }
}

fn load_traces() -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(include_str!("tokio_clock_traces.json")).expect("tokio_clock fixture decodes")
}

fn replay(name: &str) -> Result<(), Diverged> {
  let traces = load_traces();
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut replay = Replay::new();
  for (index, row) in rows.iter().enumerate() {
    replay.step(&row.action);
    replay.check(index, &row.action, &row.s)?;
  }
  Ok(())
}

#[test]
fn tokio_clock_replays_positive_runs() {
  for run in [
    "pausedClockMovesOnlyWithAdvanceTest",
    "epochIsTheCreationInstantTest",
    "inFlightSleepMovesTheClockTest",
    "readableAfterRuntimeDropTest",
    "readInsideOtherRuntimeTest",
  ] {
    replay(run).unwrap_or_else(|error| {
      panic!(
        "{run} diverged at step {} ({}): {} model={} real={}",
        error.step, error.action, error.field, error.model, error.real
      )
    });
  }
}

#[test]
fn tokio_clock_rejects_negative_control_runs() {
  for (run, action, field, model, real) in [
    ("stdClockViolatesInvariantTest", "sleepOnRuntime(2)", "elapsedMs", "Some(0)", "Some(2000)"),
    ("needsLiveRuntimeViolatesInvariantTest", "readOutside", "outcome", "Panicked", "Elapsed"),
    ("ambientClockViolatesInvariantTest", "readInOther", "elapsedMs", "Some(3000)", "Some(1000)"),
  ] {
    let error = replay(run).expect_err(&format!("broken run {run} must diverge from the real clock"));
    assert_eq!(
      (error.action.as_str(), error.field, error.model.as_str(), error.real.as_str()),
      (action, field, model, real),
      "unexpected divergence for {run} at step {}",
      error.step
    );
  }
}
