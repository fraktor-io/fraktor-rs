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

//! Replays the named runs of `crates/actor/adaptor-std/specs/interface/std_condvar_queue_contract.qnt`
//! from `std_condvar_queue_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py std_condvar_queue`) on a real
//! [`CondvarQueueCondition`] (#2176).
//!
//! `enroll` enrolls on the test thread. `awaitSignal(t)` starts a thread that
//! waits for ticket `t` with `await_signal`; `awaitFor(t)` waits on the test
//! thread with `await_signal_for` and a short timeout. After each step the
//! phase of every ticket is read from the real condition: a waiting thread
//! that has returned is `Woken`, one that stays blocked is `Waiting`.
//!
//! The negative controls replay the runs of the broken modes; each must
//! diverge from the real condition at the step that shows the mistake.

use std::collections::BTreeMap;
use std::mem::replace;
use std::sync::mpsc::{channel, Receiver};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use fraktor_actor_adaptor_std::condvar::CondvarQueueCondition;
use fraktor_actor_port::{ConditionTicket, QueueCondition};
use serde::Deserialize;

mod test_support;
use test_support::dilated;

/// The limit of a timed wait the model expects to run out.
const TIMED_WAIT: Duration = Duration::from_millis(200);
/// The limit of a timed wait the model expects a signal to end. The port lets
/// a woken wait return zero when its time ran out as the signal came, so the
/// limit is long enough that zero means the time ran out without a signal.
const SIGNALLED_WAIT: Duration = Duration::from_secs(5);
const WAKE_WAIT: Duration = Duration::from_secs(5);
const STILL_BLOCKED: Duration = Duration::from_millis(150);
/// The window the last step of a negative control gives the real side, so a
/// slow thread cannot hide the divergence.
const NEGATIVE_WINDOW: Duration = Duration::from_millis(1500);

#[derive(Debug, Deserialize)]
struct Expected {
  phases: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct Row {
  action: String,
  s: Expected,
}

#[derive(Debug)]
struct Diverged {
  step: usize,
  action: String,
  detail: String,
}

enum Slot {
  Idle,
  Enrolled(ConditionTicket),
  Waiting(Receiver<()>, JoinHandle<()>),
  Woken,
  TimedOut,
}

impl Slot {
  fn name(&self) -> &'static str {
    match self {
      | Slot::Idle => "Idle",
      | Slot::Enrolled(_) => "Enrolled",
      | Slot::Waiting(..) => "Waiting",
      | Slot::Woken => "Woken",
      | Slot::TimedOut => "TimedOut",
    }
  }
}

struct Replay {
  window: Duration,
  condition: Arc<CondvarQueueCondition>,
  slots: Vec<Slot>,
}

impl Replay {
  fn new() -> Self {
    Self {
      window: dilated(STILL_BLOCKED),
      condition: Arc::new(CondvarQueueCondition::new()),
      slots: vec![Slot::Idle, Slot::Idle, Slot::Idle],
    }
  }

  fn ticket(&self, index: usize) -> ConditionTicket {
    match &self.slots[index] {
      | Slot::Enrolled(ticket) => *ticket,
      | other => panic!("ticket {index} is {} rather than enrolled", other.name()),
    }
  }

  fn enroll(&mut self) {
    let index = self.slots.iter().position(|slot| matches!(slot, Slot::Idle)).expect("a free ticket slot");
    self.slots[index] = Slot::Enrolled(self.condition.enroll());
  }

  fn await_signal(&mut self, index: usize) {
    let ticket = self.ticket(index);
    let condition = Arc::clone(&self.condition);
    let (returned_tx, returned_rx) = channel();
    let handle = thread::spawn(move || {
      condition.await_signal(ticket);
      returned_tx.send(()).expect("the replay listens for the return");
    });
    self.slots[index] = Slot::Waiting(returned_rx, handle);
  }

  fn await_for(&mut self, index: usize, expected: &str) {
    let ticket = self.ticket(index);
    let limit = if expected == "Woken" { SIGNALLED_WAIT } else { TIMED_WAIT };
    let left = self.condition.await_signal_for(ticket, dilated(limit));
    self.slots[index] = if left.is_zero() { Slot::TimedOut } else { Slot::Woken };
  }

  fn step(&mut self, action: &str, expected: &[String]) {
    let (name, argument) = match action.split_once('(') {
      | Some((name, rest)) => (name, rest.trim_end_matches(')')),
      | None => (action, ""),
    };
    match name {
      | "initWith" => {},
      | "enroll" => self.enroll(),
      | "awaitSignal" => self.await_signal(argument.parse().expect("a ticket index")),
      | "awaitFor" => {
        let index: usize = argument.parse().expect("a ticket index");
        self.await_for(index, &expected[index]);
      },
      | "signal" => self.condition.signal(),
      | "signalAll" => self.condition.signal_all(),
      | other => panic!("unknown action in std_condvar_queue trace: {other}"),
    }
  }

  /// Reads the phase of every waiting thread. A thread expected to stay
  /// blocked is given a short while to return first; a thread expected to
  /// wake is then given a long one, unless the replay has already left the
  /// model.
  fn observe(&mut self, expected: &[String]) {
    let stays_blocked =
      expected.iter().zip(&self.slots).any(|(phase, slot)| phase != "Woken" && matches!(slot, Slot::Waiting(..)));
    if stays_blocked {
      thread::sleep(self.window);
    }
    for (index, phase) in expected.iter().enumerate() {
      if phase != "Woken" {
        self.collect(index, |returned| returned.try_recv().is_ok());
      }
    }
    if self.slots.iter().zip(expected).any(|(slot, phase)| slot.name() != phase && phase != "Woken") {
      return;
    }
    for (index, phase) in expected.iter().enumerate() {
      if phase == "Woken" {
        self.collect(index, |returned| returned.recv_timeout(dilated(WAKE_WAIT)).is_ok());
      }
    }
  }

  /// Marks the thread waiting on ticket `index` as woken when `returned`
  /// says it has returned, and joins it.
  fn collect(&mut self, index: usize, returned: impl FnOnce(&Receiver<()>) -> bool) {
    let Slot::Waiting(receiver, _) = &self.slots[index] else {
      return;
    };
    if !returned(receiver) {
      return;
    }
    if let Slot::Waiting(_, handle) = replace(&mut self.slots[index], Slot::Woken) {
      handle.join().expect("the waiting thread does not panic");
    }
  }

  fn check(&self, step: usize, action: &str, expected: &Expected) -> Result<(), Diverged> {
    let actual: Vec<&str> = self.slots.iter().map(Slot::name).collect();
    if actual != expected.phases {
      return Err(Diverged {
        step,
        action: action.to_owned(),
        detail: format!("phases: expected {:?}, got {actual:?}", expected.phases),
      });
    }
    Ok(())
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    // Release every thread still waiting: enroll-wait-signal never leaves a
    // real waiter outside the queue, so one broadcast reaches all of them.
    self.condition.signal_all();
    for slot in self.slots.drain(..) {
      if let Slot::Waiting(_, handle) = slot {
        drop(handle.join());
      }
    }
  }
}

fn load_traces() -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(include_str!("std_condvar_queue_traces.json")).expect("std_condvar_queue fixture decodes")
}

fn replay(name: &str, negative: bool) -> Result<(), Diverged> {
  let traces = load_traces();
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut replay = Replay::new();
  for (index, row) in rows.iter().enumerate() {
    if negative && index + 1 == rows.len() {
      replay.window = dilated(NEGATIVE_WINDOW);
    }
    replay.step(&row.action, &row.s.phases);
    replay.observe(&row.s.phases);
    replay.check(index, &row.action, &row.s)?;
  }
  Ok(())
}

#[test]
fn std_condvar_queue_replays_positive_runs() {
  for run in [
    "signalReachesEarliestWaiterTest",
    "signalBeforeWaitIsKeptTest",
    "signalledTimedWaitReturnsTest",
    "expiredWaiterLeavesQueueTest",
    "broadcastSkipsReEnrolledWaiterTest",
  ] {
    replay(run, false)
      .unwrap_or_else(|error| panic!("{run} diverged at step {} ({}): {}", error.step, error.action, error.detail));
  }
}

#[test]
fn std_condvar_queue_rejects_negative_control_runs() {
  for (run, expected_action) in [
    ("loseEarlySignalViolatesInvariantTest", "awaitSignal(0)"),
    ("wakeNewestFirstViolatesInvariantTest", "signal"),
    ("keepTimedOutTicketViolatesInvariantTest", "signal"),
    ("broadcastReachesReEnrollViolatesInvariantTest", "awaitFor(1)"),
  ] {
    let error = replay(run, true).expect_err(&format!("broken run {run} must diverge from the real condition"));
    assert_eq!(error.action, expected_action, "unexpected divergence for {run}: {}", error.detail);
  }
}
