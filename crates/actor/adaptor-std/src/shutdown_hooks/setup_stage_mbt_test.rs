// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Replays the named runs of
//! `crates/actor/adaptor-std/specs/impl/shutdown_handler_setup_impl.qnt` from
//! `shutdown_handler_setup_traces.json` on two real [`SetupStage`] values,
//! the `atexit` stage and the interrupt handler stage that
//! `StdShutdownHooks::add_hook` sets up (#553). `racingAddHook` reaches the
//! in-flight `atexit` stage again from inside its own registration.

use alloc::{boxed::Box, string::String, vec::Vec};
use core::{cell::Cell, panic::AssertUnwindSafe};
use std::{collections::BTreeMap, io, panic};

use serde::Deserialize;

use crate::shutdown_hooks::setup_stage::SetupStage;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct StageObserved {
  registered: bool,
  attempts: usize,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  atexit: StageObserved,
  interrupt: StageObserved,
  racer_registered: bool,
}

#[derive(Debug, Deserialize)]
struct Row {
  action: String,
  s: Observed,
}

#[derive(Debug, PartialEq, Eq)]
struct Diverged {
  step: usize,
  action: String,
  model: Observed,
  real: Observed,
}

#[derive(Clone, Copy)]
enum Outcome {
  Succeeds,
  Fails,
  Unwinds,
}

impl Outcome {
  fn parse(text: &str) -> Self {
    match text {
      | "Succeeds" => Self::Succeeds,
      | "Fails" => Self::Fails,
      | "Unwinds" => Self::Unwinds,
      | other => panic!("unknown registration outcome {other}"),
    }
  }

  fn register(self, attempts: &Cell<usize>) -> io::Result<()> {
    attempts.set(attempts.get() + 1);
    match self {
      | Self::Succeeds => Ok(()),
      | Self::Fails => Err(io::Error::other("registration rejected")),
      | Self::Unwinds => panic::resume_unwind(Box::new("registration unwound")),
    }
  }
}

/// One real stage, with the attempts its registrations made and whether the
/// last `ensure_registered` reported the stage as registered.
struct ReplayStage {
  stage: SetupStage,
  attempts: Cell<usize>,
  registered: bool,
}

impl ReplayStage {
  const fn new() -> Self {
    Self { stage: SetupStage::new(), attempts: Cell::new(0), registered: false }
  }

  fn record(&mut self, call: impl FnOnce(&SetupStage, &Cell<usize>) -> io::Result<()>) {
    let (stage, attempts) = (&self.stage, &self.attempts);
    let result = panic::catch_unwind(AssertUnwindSafe(|| call(stage, attempts)));
    self.registered = matches!(result, Ok(Ok(())));
  }

  fn add_hook(&mut self, outcome: Outcome) {
    self.record(|stage, attempts| stage.ensure_registered(|| outcome.register(attempts)));
  }

  /// Registers with `outcome` while a second caller reaches the in-flight
  /// stage with the same outcome; returns whether that caller was told that
  /// the stage is registered.
  fn racing_add_hook(&mut self, outcome: Outcome) -> bool {
    let racer_registered = Cell::new(false);
    self.record(|stage, attempts| {
      stage.ensure_registered(|| {
        racer_registered.set(stage.ensure_registered(|| outcome.register(attempts)).is_ok());
        outcome.register(attempts)
      })
    });
    racer_registered.get()
  }

  fn observed(&self) -> StageObserved {
    StageObserved { registered: self.registered, attempts: self.attempts.get() }
  }
}

struct Replay {
  atexit: ReplayStage,
  interrupt: ReplayStage,
  racer_registered: bool,
}

impl Replay {
  fn step(&mut self, action: &str) {
    if action.starts_with("initWith(") {
      return;
    }
    if let Some(outcome) = arguments(action, "racingAddHook(") {
      self.racer_registered = self.atexit.racing_add_hook(Outcome::parse(outcome));
      return;
    }
    let outcomes = arguments(action, "addHook(")
      .unwrap_or_else(|| panic!("unknown action in shutdown_handler_setup trace: {action}"));
    let (atexit, interrupt) = outcomes.split_once(", ").expect("addHook takes two outcomes");
    self.atexit.add_hook(Outcome::parse(atexit));
    self.interrupt.add_hook(Outcome::parse(interrupt));
  }

  fn observed(&self) -> Observed {
    Observed {
      atexit: self.atexit.observed(),
      interrupt: self.interrupt.observed(),
      racer_registered: self.racer_registered,
    }
  }
}

fn arguments<'a>(action: &'a str, prefix: &str) -> Option<&'a str> {
  action.strip_prefix(prefix).and_then(|rest| rest.strip_suffix(')'))
}

fn replay(run: &str) -> Option<Diverged> {
  let mut traces: BTreeMap<String, Vec<Row>> =
    serde_json::from_str(include_str!("../../tests/shutdown_handler_setup_traces.json"))
      .expect("shutdown_handler_setup fixture decodes");
  let rows = traces.remove(run).unwrap_or_else(|| panic!("missing trace {run}"));
  assert!(!rows.is_empty(), "trace {run} has rows");
  let mut replay = Replay { atexit: ReplayStage::new(), interrupt: ReplayStage::new(), racer_registered: false };
  for (step, row) in rows.into_iter().enumerate() {
    replay.step(&row.action);
    let real = replay.observed();
    if real != row.s {
      return Some(Diverged { step, action: row.action, model: row.s, real });
    }
  }
  None
}

const fn stage(registered: bool, attempts: usize) -> StageObserved {
  StageObserved { registered, attempts }
}

const fn observed(atexit: StageObserved, interrupt: StageObserved, racer_registered: bool) -> Observed {
  Observed { atexit, interrupt, racer_registered }
}

#[test]
fn shutdown_handler_setup_replays_positive_runs() {
  for run in [
    "retryFailedAtexitTest",
    "retryFailedInterruptTest",
    "racingCallerDoesNotRegisterTest",
    "retryUnwoundRegistrationTest",
  ] {
    assert_eq!(replay(run), None, "{run} must replay on the real SetupStage without diverging");
  }
}

#[test]
fn shutdown_handler_setup_rejects_negative_control_runs() {
  for (run, step, action, model, real) in [
    (
      "cacheFailureViolatesInvariantTest",
      2,
      "addHook(Succeeds, Succeeds)",
      observed(stage(true, 1), stage(true, 1), false),
      observed(stage(true, 2), stage(true, 1), false),
    ),
    (
      "repeatSuccessViolatesInvariantTest",
      2,
      "addHook(Succeeds, Succeeds)",
      observed(stage(true, 2), stage(true, 2), false),
      observed(stage(true, 1), stage(true, 1), false),
    ),
    (
      "racerRegistersViolatesInvariantTest",
      1,
      "racingAddHook(Succeeds)",
      observed(stage(true, 2), stage(false, 0), true),
      observed(stage(true, 1), stage(false, 0), false),
    ),
    (
      "unwindStaysInFlightViolatesInvariantTest",
      2,
      "addHook(Succeeds, Succeeds)",
      observed(stage(false, 1), stage(true, 1), false),
      observed(stage(true, 2), stage(true, 1), false),
    ),
  ] {
    assert_eq!(
      replay(run),
      Some(Diverged { step, action: String::from(action), model, real }),
      "broken run {run} must diverge from the real SetupStage"
    );
  }
}
