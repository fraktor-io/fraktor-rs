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

//! Each action has an observation at construction, poll, wake, wait or return.
//! The script supplies only stimuli. The worker records the observed frames.

use std::{
  future::Future,
  pin::Pin,
  sync::{Arc, Mutex},
  task::{Context, Poll, Wake, Waker},
};

use fraktor_persistence_kernel::drive;
use fraktor_persistence_port::PortFuture;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::mbt_support_test::{assert_rejects_mutants, pick, replay_mbt, Mutant};

const SPEC: &str = "specs/interface/persistence_port_future_contract.qnt";

#[derive(Clone, Debug, Default, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Frame {
  phase: String,
  polls: usize,
  waits: usize,
  notified: bool,
  terminal_count: usize,
}

struct Worker {
  actions: Vec<String>,
  observations: Mutex<Vec<Frame>>,
}

impl Worker {
  fn next(&self) -> Option<&str> {
    self.actions.get(self.observations.lock().unwrap().len()).map(String::as_str)
  }

  fn record(&self, action: &str, phase: &str) {
    let mut log = self.observations.lock().unwrap();
    let mut frame = log.last().cloned().unwrap_or_default();
    frame.phase = phase.into();
    match action {
      | "init" => {},
      | "pending" => frame.polls += 1,
      | "wait" => frame.waits += 1,
      | "resume" => frame.notified = false,
      | "ready" => {
        frame.polls += 1;
        frame.terminal_count += 1;
      },
      | "shutdown" | "timeout" => frame.terminal_count += 1,
      | other => panic!("unexpected driver action {other}"),
    }
    log.push(frame);
  }

  fn fire_wakes(&self, waker: &Waker) {
    let start = self.observations.lock().unwrap().len();
    for _ in self.actions[start..].iter().take_while(|action| *action == "wake") {
      waker.wake_by_ref();
    }
  }

  fn wait(&self, waker: &Waker) -> Result<(), &'static str> {
    match self.next() {
      | Some("wait") => self.record("wait", "waiting"),
      | None => return Err("stop"),
      | other => panic!("unexpected wait before {other:?}"),
    }
    self.fire_wakes(waker);
    match self.next() {
      | None => Err("stop"),
      | Some("shutdown") => Err("shutdown"),
      | Some("timeout") => Err("timeout"),
      | _ => {
        assert!(self.observations.lock().unwrap().last().unwrap().notified, "resume without a wake");
        self.record("resume", "pollable");
        Ok(())
      },
    }
  }

  fn run(&self, op: impl PortFuture<Output = ()>, waker: &Waker) {
    self.record("init", "pollable");
    let outcome = drive(op, waker, || self.wait(waker)).err().unwrap_or("ready");
    if self.next().is_some() {
      self.record(outcome, outcome);
      self.fire_wakes(waker);
    }
  }
}

impl Wake for Worker {
  fn wake(self: Arc<Self>) {
    let mut log = self.observations.lock().unwrap();
    let mut frame = log.last().unwrap().clone();
    frame.notified = true;
    log.push(frame);
  }
}

struct Operation<'a>(&'a Worker);

impl Future for Operation<'_> {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    match self.0.next() {
      | Some("pending") => {
        self.0.record("pending", "pending");
        self.0.fire_wakes(cx.waker());
        Poll::Pending
      },
      | Some("ready") | None => Poll::Ready(()),
      | other => panic!("unexpected poll before {other:?}"),
    }
  }
}

/// Runs the driver once over `actions` and gives the state after the last one. The operation and
/// the wait end the run without a record when no action is left.
fn observe(actions: &[String]) -> Frame {
  let worker = Arc::new(Worker { actions: actions.to_vec(), observations: Mutex::new(Vec::new()) });
  let waker = Waker::from(Arc::clone(&worker));
  worker.run(Operation(&worker), &waker);
  drop(waker);
  let mut log = Arc::into_inner(worker).unwrap().observations.into_inner().unwrap();
  assert_eq!(log.len(), actions.len(), "one record for each of {actions:?}");
  log.pop().unwrap()
}

/// `drive` returns only at the end of an operation, so each step runs it again from the start over
/// the actions so far.
#[derive(Default)]
struct Replayed {
  actions: Vec<String>,
  frame: Frame,
}

impl ReplayDriver for Replayed {
  type State = Frame;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &[], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    self.actions.push(match step.action_taken() {
      | "Interrupt" => pick(step, "reason"),
      | action => action.to_lowercase(),
    });
    self.frame = observe(&self.actions);
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    Ok(self.frame.clone())
  }
}

impl Driver for Replayed {
  type State = Frame;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<Replayed> for Frame {
  fn from_driver(driver: &Replayed) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn synchronous_driver_replays_all_runs() {
  let runs: [(&str, usize); 5] =
    [("immediateTest", 2), ("wakeBeforeWaitTest", 8), ("delayedWakeTest", 10), ("shutdownTest", 5), ("timeoutTest", 5)];
  replay_mbt(SPEC, &runs, Replayed::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn synchronous_driver_rejects_broken_traces() {
  let mutants: [Mutant<'_>; 3] = [
    Mutant {
      name: "BugWakeCompletes",
      run: "wakeBeforeWaitTest",
      edits: &[(
        "notified' = true, terminalCount' = terminalCount,",
        "notified' = true, terminalCount' = 1 + terminalCount,",
      )],
      violates: ("onlyTerminalCompletes", "wake"),
      diverges: "wakeBeforeWaitTest step 2 Wake.terminalCount: expected 1, got 0",
    },
    Mutant {
      name: "BugSkippedWait",
      run: "delayedWakeTest",
      edits: &[("waits' = waits + 1", "waits' = waits")],
      violates: ("oneWaitPerPending", "wait"),
      diverges: "delayedWakeTest step 2 Wait.waits: expected 0, got 1",
    },
    Mutant {
      name: "BugStickyWake",
      run: "wakeBeforeWaitTest",
      edits: &[(
        "notified' = false, terminalCount' = terminalCount,",
        "notified' = true, terminalCount' = terminalCount,",
      )],
      violates: ("resumeConsumesWake", "resume"),
      diverges: "wakeBeforeWaitTest step 5 Resume.notified: expected true, got false",
    },
  ];
  assert_rejects_mutants(SPEC, &mutants, Replayed::default);
}

#[test]
fn every_observed_field_is_compared() {
  let observed = serde_json::to_value(Frame::default()).expect("a state");
  assert_eq!(observed.as_object().expect("named fields").len(), 5);
}
