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

//! Replays the named runs of `crates/actor/adaptor-std/specs/interface/std_deadline_timer_contract.qnt`
//! from `std_deadline_timer_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py std_deadline_timer`) on the real
//! deadline timer of [`StdExecutionHost`] (#2176).
//!
//! The timer and its delivery threads are shared by the whole process, so the
//! replay only reads what its own decisions record: that `decide` ran, and
//! that its delivery started and ended. `scheduleDue` schedules with no
//! delay; `scheduleSoon` with a delay `elapse` waits past. A
//! `BlockingDelivery` waits at a gate until `releaseDelivery`; a `Reschedules`
//! decision schedules the next decision from the timer thread. After each
//! step the replay waits until the real timer reaches the model's state or a
//! limit passes, then lets it settle.
//!
//! The negative controls replay the runs of the broken modes; each must
//! diverge from the real timer at the step that shows the mistake.

use std::collections::{BTreeMap, BTreeSet};
use std::mem::take;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor_adaptor_std::StdExecutionHost;
use fraktor_actor_port::{DeadlineDecision, DeadlineJob, DeadlineTimer};
use serde::Deserialize;

mod test_support;
use test_support::dilated;

const SOON: Duration = Duration::from_secs(1);
const PAST_SOON: Duration = Duration::from_millis(1500);
const CONVERGE: Duration = Duration::from_secs(3);
const SETTLE: Duration = Duration::from_millis(100);
/// The window the last step of a negative control gives the real side, so a
/// slow thread cannot hide the divergence.
const NEGATIVE_WINDOW: Duration = Duration::from_millis(1500);
const POLL: Duration = Duration::from_millis(5);
const DECISIONS: u32 = 4;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  phases: Vec<String>,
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
  detail: String,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
  NoDelivery,
  Delivers,
  BlockingDelivery,
  Reschedules,
}

/// What the decisions of this replay record.
#[derive(Default)]
struct Log {
  decided: BTreeSet<u32>,
  delivering: BTreeSet<u32>,
  delivered: BTreeSet<u32>,
}

type SharedLog = Arc<Mutex<Log>>;

fn lock(log: &SharedLog) -> MutexGuard<'_, Log> {
  log.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn decision(id: u32, kind: Kind, log: SharedLog, gate: Option<Receiver<()>>) -> DeadlineDecision {
  Box::new(move || {
    lock(&log).decided.insert(id);
    match kind {
      | Kind::NoDelivery => None,
      | Kind::Reschedules => {
        // Scheduled from the timer thread; its stop job is dropped, which
        // stops nothing.
        let next = decision(id + 1, Kind::NoDelivery, Arc::clone(&log), None);
        drop(StdExecutionHost.schedule_after(Duration::ZERO, next));
        None
      },
      | Kind::Delivers | Kind::BlockingDelivery => {
        let delivery: DeadlineJob = Box::new(move || {
          lock(&log).delivering.insert(id);
          if let Some(gate) = gate {
            // A closed gate (the replay ended) opens it too.
            gate.recv().unwrap_or(());
          }
          lock(&log).delivered.insert(id);
        });
        Some(delivery)
      },
    }
  })
}

struct Replay {
  window: Duration,
  log: SharedLog,
  kinds: BTreeMap<u32, Kind>,
  stops: BTreeMap<u32, DeadlineJob>,
  gates: Vec<Sender<()>>,
  next: u32,
}

impl Replay {
  fn new() -> Self {
    Self {
      window: dilated(SETTLE),
      log: SharedLog::default(),
      kinds: BTreeMap::new(),
      stops: BTreeMap::new(),
      gates: Vec::new(),
      next: 0,
    }
  }

  fn schedule(&mut self, kind: Kind, delay: Duration) {
    let id = self.next + 1;
    self.next = id;
    self.kinds.insert(id, kind);
    if kind == Kind::Reschedules {
      self.next = id + 1;
      self.kinds.insert(id + 1, Kind::NoDelivery);
    }
    let gate = (kind == Kind::BlockingDelivery).then(|| {
      let (open, gate) = channel();
      self.gates.push(open);
      gate
    });
    let stop = StdExecutionHost.schedule_after(delay, decision(id, kind, Arc::clone(&self.log), gate));
    self.stops.insert(id, stop);
  }

  fn step(&mut self, action: &str) {
    let (name, argument) = match action.split_once('(') {
      | Some((name, rest)) => (name, rest.trim_end_matches(')')),
      | None => (action, ""),
    };
    match (name, argument) {
      | ("initWith", _) => {},
      | ("scheduleDue", "NoDelivery") => self.schedule(Kind::NoDelivery, Duration::ZERO),
      | ("scheduleDue", "Delivers") => self.schedule(Kind::Delivers, Duration::ZERO),
      | ("scheduleDue", "BlockingDelivery") => self.schedule(Kind::BlockingDelivery, Duration::ZERO),
      | ("scheduleDue", "Reschedules") => self.schedule(Kind::Reschedules, Duration::ZERO),
      | ("scheduleSoon", "") => self.schedule(Kind::NoDelivery, dilated(SOON)),
      | ("cancel", id) => {
        let stop = self.stops.remove(&id.parse().expect("a decision id")).expect("the decision was scheduled");
        stop();
      },
      | ("dropHandle", id) => {
        let stop = self.stops.remove(&id.parse().expect("a decision id")).expect("the decision was scheduled");
        drop(stop);
      },
      | ("elapse", "") => thread::sleep(dilated(PAST_SOON)),
      | ("releaseDelivery", "") => self.gates.clear(),
      | (other, _) => panic!("unknown action in std_deadline_timer trace: {action} ({other})"),
    }
  }

  fn actual(&self) -> Observed {
    let log = lock(&self.log);
    let phase = |id: u32| {
      if log.delivered.contains(&id) {
        "Delivered"
      } else if log.delivering.contains(&id) {
        "Delivering"
      } else if !log.decided.contains(&id) {
        "NotRun"
      } else if matches!(self.kinds.get(&id), Some(Kind::Delivers | Kind::BlockingDelivery)) {
        "AwaitingDelivery"
      } else {
        "Decided"
      }
    };
    Observed { phases: (1..=DECISIONS).map(|id| String::from(phase(id))).collect() }
  }

  /// Waits until the real timer reaches `expected`, and stays there for a
  /// while, or until the limit passes.
  fn converge(&self, expected: &Observed) -> Observed {
    let limit = Instant::now() + dilated(CONVERGE);
    loop {
      let actual = self.actual();
      if &actual == expected {
        thread::sleep(self.window);
        let settled = self.actual();
        if &settled == expected || Instant::now() >= limit {
          return settled;
        }
      } else if Instant::now() >= limit {
        return actual;
      } else {
        thread::sleep(dilated(POLL));
      }
    }
  }

  fn check(&self, step: usize, action: &str, expected: &Observed) -> Result<(), Diverged> {
    let actual = self.converge(expected);
    if &actual != expected {
      return Err(Diverged {
        step,
        action: action.to_owned(),
        detail: format!("expected {expected:?}, got {actual:?}"),
      });
    }
    Ok(())
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    // Stop what has not run, and let every blocked delivery end.
    for (_, stop) in take(&mut self.stops) {
      stop();
    }
    self.gates.clear();
  }
}

fn load_traces() -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(include_str!("std_deadline_timer_traces.json")).expect("std_deadline_timer fixture decodes")
}

fn replay(name: &str, negative: bool) -> Result<(), Diverged> {
  let traces = load_traces();
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut replay = Replay::new();
  for (index, row) in rows.iter().enumerate() {
    if negative && index + 1 == rows.len() {
      replay.window = dilated(NEGATIVE_WINDOW);
    }
    replay.step(&row.action);
    replay.check(index, &row.action, &row.s)?;
  }
  Ok(())
}

#[test]
fn std_deadline_timer_replays_positive_runs() {
  // `spawnFailureStillDeliversTest` and `spawnFailStallsViolatesInvariantTest` are
  // replayed in an isolated subprocess with oversized `RUST_MIN_STACK` inside
  // `src/deadline_test.rs` because `std::thread` caches `RUST_MIN_STACK` on the
  // first spawn (`fraktor-ask-timer`) and production code carries no test hook.
  for run in [
    "dueDecisionDeliversTest",
    "stopBeforeDeadlineStopsTest",
    "stopAfterRunDoesNothingTest",
    "droppedStopJobStillRunsTest",
    "blockedDeliveryDoesNotDelayOthersTest",
    "decisionReschedulesFromTimerThreadTest",
  ] {
    replay(run, false)
      .unwrap_or_else(|error| panic!("{run} diverged at step {} ({}): {}", error.step, error.action, error.detail));
  }
}

#[test]
fn std_deadline_timer_rejects_negative_control_runs() {
  for (run, expected_action) in [
    ("cancelIgnoredViolatesInvariantTest", "elapse"),
    ("cancelOnDropViolatesInvariantTest", "elapse"),
    ("singleDeliveryThreadViolatesInvariantTest", "scheduleDue(Delivers)"),
    ("decideUnderLockViolatesInvariantTest", "scheduleDue(Reschedules)"),
  ] {
    let error = replay(run, true).expect_err(&format!("broken run {run} must diverge from the real timer"));
    assert_eq!(error.action, expected_action, "unexpected divergence for {run}: {}", error.detail);
  }
}
