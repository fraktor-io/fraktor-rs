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

//! Replays the named runs of `crates/actor/adaptor-std/specs/interface/std_boundary_contract.qnt`
//! from `std_boundary_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py std_boundary`) on a real
//! [`ChannelBoundary`] and the [`CondvarSignal`] it hands out (#2176).
//!
//! Each posted value records its own drop unless a taker consumed it, so the
//! replay sees which values the boundary dropped. `pollWithin` starts a thread
//! that waits for a value with `poll_within`; `sleep` starts a thread that
//! waits on the boundary's wake signal. `postReentrant` posts, from a thread,
//! a value whose `Drop` posts another value to the same closed boundary.
//!
//! The negative controls replay the runs of the broken modes; each must
//! diverge from the real boundary at the step that shows the mistake.

use std::collections::BTreeMap;
use std::mem::replace;
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use fraktor_actor_adaptor_std::ChannelBoundary;
use fraktor_actor_port::{Transport, WakeSignal};
use serde::Deserialize;

mod test_support;
use test_support::dilated;

/// The limit of a waiting thread's own wait. It is longer than `WAKE_WAIT`, so
/// a wait that returns only at its limit never passes for one a `post` or a
/// `notify` woke.
const THREAD_MAX: Duration = Duration::from_secs(10);
const WAKE_WAIT: Duration = Duration::from_secs(5);
const STILL_BLOCKED: Duration = Duration::from_millis(150);
/// The window the last step of a negative control gives the real side, so a
/// slow thread cannot hide the divergence.
const NEGATIVE_WINDOW: Duration = Duration::from_millis(1500);

#[derive(Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
struct Observed {
  has_pending: bool,
  poller: String,
  sleeper: String,
  wakes: u32,
  dropped: Vec<u32>,
  last_polled: u32,
  reentry: String,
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

/// A value carried through the boundary. It records its drop unless a taker
/// consumed it, and may post another value from its `Drop`.
struct Value {
  id: u32,
  consumed: bool,
  drops: Arc<Mutex<Vec<u32>>>,
  repost: Option<Arc<ChannelBoundary<Value>>>,
}

impl Value {
  fn consume(mut self) -> u32 {
    self.consumed = true;
    self.id
  }
}

impl Drop for Value {
  fn drop(&mut self) {
    if self.consumed {
      return;
    }
    self.drops.lock().expect("the drop log is not poisoned").push(self.id);
    if let Some(boundary) = self.repost.take() {
      boundary.post(Value { id: self.id + 1, consumed: false, drops: Arc::clone(&self.drops), repost: None });
    }
  }
}

/// A thread the replay started, and what it hands back when it returns.
enum Worker<T> {
  Idle,
  Running(Receiver<T>, JoinHandle<()>),
  Returned(T),
  /// The thread ended without handing back a result: it panicked.
  Panicked,
}

impl<T: Send + 'static> Worker<T> {
  fn start(body: impl FnOnce() -> T + Send + 'static) -> Self {
    let (returned_tx, returned_rx) = channel();
    let handle = thread::spawn(move || {
      returned_tx.send(body()).expect("the replay listens for the return");
    });
    Worker::Running(returned_rx, handle)
  }

  /// Collects the result if the thread returns within `wait`. A thread that
  /// ends without a result panicked; it is recorded, not raised again.
  fn collect(&mut self, wait: Duration) {
    let Worker::Running(returned, _) = self else {
      return;
    };
    let next = match returned.recv_timeout(wait) {
      | Ok(value) => Worker::Returned(value),
      | Err(RecvTimeoutError::Timeout) => return,
      | Err(RecvTimeoutError::Disconnected) => Worker::Panicked,
    };
    if let Worker::Running(_, handle) = replace(self, next) {
      if handle.join().is_err() {
        *self = Worker::Panicked;
      }
    }
  }

  fn is_running(&self) -> bool {
    matches!(self, Worker::Running(..))
  }
}

struct Replay {
  window: Duration,
  boundary: Arc<ChannelBoundary<Value>>,
  signal: Arc<dyn WakeSignal>,
  drops: Arc<Mutex<Vec<u32>>>,
  next: u32,
  last_polled: u32,
  poller: Worker<Option<u32>>,
  sleeper: Worker<bool>,
  earlier_wakes: u32,
  reentry: Worker<()>,
}

impl Replay {
  fn new() -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let signal = boundary.wake_signal();
    Self {
      window: dilated(STILL_BLOCKED),
      boundary,
      signal,
      drops: Arc::new(Mutex::new(Vec::new())),
      next: 0,
      last_polled: 0,
      poller: Worker::Idle,
      sleeper: Worker::Idle,
      earlier_wakes: 0,
      reentry: Worker::Idle,
    }
  }

  fn value(&mut self, repost: bool) -> Value {
    self.next += 1;
    let repost = repost.then(|| Arc::clone(&self.boundary));
    let id = self.next;
    if repost.is_some() {
      self.next += 1;
    }
    Value { id, consumed: false, drops: Arc::clone(&self.drops), repost }
  }

  fn step(&mut self, action: &str) {
    match action {
      | "initWith(Fixed)"
      | "initWith(CountClosedPost)"
      | "initWith(LoseEarlyNotify)"
      | "initWith(CloseDropsQueued)"
      | "initWith(DropInsideLock)" => {},
      | "post" => {
        let value = self.value(false);
        self.boundary.post(value);
      },
      | "postReentrant" => {
        let value = self.value(true);
        let boundary = Arc::clone(&self.boundary);
        self.reentry = Worker::start(move || boundary.post(value));
      },
      | "poll" => self.last_polled = self.boundary.poll().map_or(0, Value::consume),
      | "pollWithin" => {
        let boundary = Arc::clone(&self.boundary);
        self.poller = Worker::start(move || boundary.poll_within(dilated(THREAD_MAX)).map(Value::consume));
      },
      | "close" => self.boundary.close(),
      | "notify" => self.signal.notify(),
      | "sleep" => {
        if matches!(self.sleeper, Worker::Returned(true)) {
          self.earlier_wakes += 1;
        }
        let signal = Arc::clone(&self.signal);
        self.sleeper = Worker::start(move || signal.wait(dilated(THREAD_MAX)));
      },
      | other => panic!("unknown action in std_boundary trace: {other}"),
    }
  }

  /// Gives a thread expected to stay blocked a short while to return, and a
  /// thread expected to have returned a long one.
  fn observe(&mut self, expected: &Observed) {
    let poller_blocks = expected.poller == "PollWaiting";
    let sleeper_blocks = expected.sleeper == "SleepWaiting";
    let reentry_blocks = expected.reentry == "ReentryDeadlocked";
    let any_blocks = (poller_blocks && self.poller.is_running())
      || (sleeper_blocks && self.sleeper.is_running())
      || (reentry_blocks && self.reentry.is_running());
    if any_blocks {
      thread::sleep(self.window);
    }
    self.poller.collect(if poller_blocks { Duration::ZERO } else { dilated(WAKE_WAIT) });
    self.sleeper.collect(if sleeper_blocks { Duration::ZERO } else { dilated(WAKE_WAIT) });
    self.reentry.collect(if reentry_blocks { Duration::ZERO } else { dilated(WAKE_WAIT) });
  }

  fn actual(&self) -> Observed {
    let poller = match &self.poller {
      | Worker::Idle => String::from("PollIdle"),
      | Worker::Running(..) => String::from("PollWaiting"),
      | Worker::Returned(Some(id)) => format!("PollTook({id})"),
      | Worker::Returned(None) => String::from("PollTimedOut"),
      | Worker::Panicked => String::from("PollPanicked"),
    };
    let sleeper = match &self.sleeper {
      | Worker::Idle => "SleepIdle",
      | Worker::Running(..) => "SleepWaiting",
      | Worker::Returned(true) => "SleepWoke",
      | Worker::Returned(false) => "SleepTimedOut",
      | Worker::Panicked => "SleepPanicked",
    };
    let wakes = self.earlier_wakes + u32::from(matches!(self.sleeper, Worker::Returned(true)));
    let reentry = match &self.reentry {
      | Worker::Idle => "NoReentry",
      | Worker::Running(..) => "ReentryDeadlocked",
      | Worker::Returned(()) => "ReentryDone",
      | Worker::Panicked => "ReentryPanicked",
    };
    let mut dropped = self.drops.lock().expect("the drop log is not poisoned").clone();
    dropped.sort_unstable();
    Observed {
      has_pending: self.boundary.has_pending(),
      poller,
      sleeper: String::from(sleeper),
      wakes,
      dropped,
      last_polled: self.last_polled,
      reentry: String::from(reentry),
    }
  }

  fn check(&self, step: usize, action: &str, expected: &Observed) -> Result<(), Diverged> {
    let actual = self.actual();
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
    // Release the sleeper. A poller still waiting is left to end by its own
    // limit rather than joined.
    self.signal.notify();
    self.sleeper.collect(dilated(WAKE_WAIT));
    self.poller.collect(dilated(WAKE_WAIT));
    self.reentry.collect(dilated(WAKE_WAIT));
  }
}

fn load_traces() -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(include_str!("std_boundary_traces.json")).expect("std_boundary fixture decodes")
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
    replay.observe(&row.s);
    replay.check(index, &row.action, &row.s)?;
  }
  Ok(())
}

#[test]
fn std_boundary_replays_positive_runs() {
  for run in [
    "postThenPollKeepsOrderTest",
    "waitingPollerTakesPostTest",
    "notifyBeforeSleepIsKeptTest",
    "eachWaitTakesItsOwnNotifyTest",
    "postWakesSleeperTest",
    "closeKeepsQueuedValuesTest",
    "postToClosedEmptyBoundaryIsDroppedTest",
    "reentrantDropOnClosedPostTest",
  ] {
    replay(run, false)
      .unwrap_or_else(|error| panic!("{run} diverged at step {} ({}): {}", error.step, error.action, error.detail));
  }
}

#[test]
fn std_boundary_rejects_negative_control_runs() {
  for (run, expected_action) in [
    ("countClosedPostViolatesInvariantTest", "post"),
    ("loseEarlyNotifyViolatesInvariantTest", "sleep"),
    ("closeDropsQueuedViolatesInvariantTest", "close"),
    ("dropInsideLockViolatesInvariantTest", "postReentrant"),
  ] {
    let error = replay(run, true).expect_err(&format!("broken run {run} must diverge from the real boundary"));
    assert_eq!(error.action, expected_action, "unexpected divergence for {run}: {}", error.detail);
  }
}
