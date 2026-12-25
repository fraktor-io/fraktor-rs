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

//! Replays the named runs of `crates/actor/adaptor-std/specs/interface/std_condvar_factories_contract.qnt`
//! from `std_condvar_factories_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py std_condvar_factories`) on two signals
//! of a real [`CondvarSignalFactory`] and two conditions of a real
//! [`CondvarQueueConditionFactory`] (#1212).

use std::{collections::BTreeMap, time::Duration};

use fraktor_actor_adaptor_std::condvar::{CondvarQueueConditionFactory, CondvarSignalFactory};
use fraktor_actor_port::{ConditionTicket, QueueCondition, QueueConditionFactory, WakeSignal, WakeSignalFactory};
use serde::Deserialize;

mod test_support;
use test_support::dilated;

/// How long a wait the model expects to time out waits. A raise or a signal
/// made before the wait is already there, so a wait that should return does
/// so at once.
const WAIT: Duration = Duration::from_millis(50);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  waits: usize,
  woke: bool,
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
  model: Observed,
  real: Observed,
}

struct Replay {
  signals: [Box<dyn WakeSignal>; 2],
  conditions: [Box<dyn QueueCondition>; 2],
  tickets: [Option<ConditionTicket>; 2],
  waits: usize,
  woke: bool,
}

/// The instance an action such as `notifySignal(1)` names.
fn instance(action: &str) -> usize {
  let digit = action.trim_end_matches(')').rsplit('(').next().unwrap_or_default();
  digit.parse().expect("an instance number in the action")
}

impl Replay {
  fn new() -> Self {
    Self {
      signals: [CondvarSignalFactory.new_signal(), CondvarSignalFactory.new_signal()],
      conditions: [CondvarQueueConditionFactory.new_condition(), CondvarQueueConditionFactory.new_condition()],
      tickets: [None, None],
      waits: 0,
      woke: false,
    }
  }

  fn step(&mut self, action: &str) {
    match action.split('(').next().unwrap_or_default() {
      | "initWith" => {},
      | "notifySignal" => self.signals[instance(action)].notify(),
      | "waitSignal" => {
        self.waits += 1;
        self.woke = self.signals[instance(action)].wait(dilated(WAIT));
      },
      | "enroll" => {
        let i = instance(action);
        self.tickets[i] = Some(self.conditions[i].enroll());
      },
      | "signalCondition" => self.conditions[instance(action)].signal(),
      | "awaitCondition" => {
        let i = instance(action);
        let ticket = self.tickets[i].take().expect("the trace enrolls before it waits");
        self.waits += 1;
        self.woke = self.conditions[i].await_signal_for(ticket, dilated(WAIT)) > Duration::ZERO;
      },
      | other => panic!("unknown action in std_condvar_factories trace: {other}"),
    }
  }

  fn observed(&self) -> Observed {
    Observed { waits: self.waits, woke: self.woke }
  }
}

fn replay(name: &str) -> Result<(), Diverged> {
  let traces: BTreeMap<String, Vec<Row>> = serde_json::from_str(include_str!("std_condvar_factories_traces.json"))
    .expect("std_condvar_factories fixture decodes");
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut replay = Replay::new();
  for (step, row) in rows.iter().enumerate() {
    replay.step(&row.action);
    let real = replay.observed();
    if real != row.s {
      return Err(Diverged { step, action: row.action.clone(), model: row.s.clone(), real });
    }
  }
  Ok(())
}

#[test]
fn std_condvar_factories_replays_positive_runs() {
  for run in [
    "eachSignalIsItsOwnTest",
    "aNewSignalStartsLoweredTest",
    "eachConditionIsItsOwnTest",
    "aNewConditionHasNoWaiterTest",
  ] {
    replay(run).unwrap_or_else(|error| {
      panic!("{run} diverged at step {} ({}): model {:?}, real {:?}", error.step, error.action, error.model, error.real)
    });
  }
}

#[test]
fn std_condvar_factories_rejects_negative_control_runs() {
  // Each broken run must reach a wait that wakes in the model and times out
  // on the real instances: a raise or a signal made on the other instance, or
  // a signal that a new instance does not start with.
  for (run, step, action) in [
    ("sharedSignalWakesTheOtherTest", 2, "waitSignal(1)"),
    ("raisedSignalWakesAtOnceTest", 1, "waitSignal(0)"),
    ("sharedConditionReachesTheFirstTest", 4, "awaitCondition(0)"),
  ] {
    let error = replay(run).expect_err(&format!("broken run {run} must diverge from the real factories"));
    assert_eq!((error.step, error.action.as_str()), (step, action), "unexpected divergence for {run}: {error:?}");
    assert_eq!((error.model.woke, error.real.woke), (true, false), "{run}: {error:?}");
  }
}
