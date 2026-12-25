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

//! Replays the named runs of `crates/actor/adaptor-std/specs/impl/std_raw_lock_impl.qnt`
//! from `tests/std_raw_lock_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py std_raw_lock`) on the real lock
//! (#2325).
//!
//! Threads 1 and 2 of the model are two threads of the replay that call
//! `lock`; a section waits in itself until its thread `leave`s. The replay
//! reads the lock's own `state`, and it holds `sleepers` on a thread of its
//! own (the gate) to keep a waiter before `giveUp` and a releaser before
//! `armWake`. A waiter is seen asleep, without timing, when the replay saw the
//! state go from held to contended while the holder stays in its section and
//! then takes `sleepers`: a waiter holds `sleepers` from its swap until `wait`
//! lets it go.
//!
//! The lock runs from `giveUp` through `mark` into `sleep`, and from `armWake`
//! through `wakeOne`, without a place to stop, so a row in which a thread is
//! `Marking`, `PreSleep`, `WakeArmed` or `Woken` is not compared; the rows
//! after it are. The product code has no place to stop them, and gets none
//! for the tests (#958). Each run is replayed twice: the threads run every
//! section in `lock`, and then they take a free lock with `try_acquire` and
//! let it go with `release`, as the kernel does (#2379). The model has one step
//! for a take and one for a release, whichever way in was used, so both
//! replays compare the same rows. The rows of each run:
//!
//! | run | compared | run on to the next compared row | cannot happen on the real lock |
//! |---|---|---|---|
//! | `sleeperTakesTheLockOnReleaseTest` | 0-2, 5, 6, 10 | 3-4 (to 5), 7-9 (to 10) | |
//! | `uncontendedReleaseWakesNoOneTest` | 0-3 | | |
//! | `wakeWaitsForTheSleeperTest` | not replayed | 3-4 | 5 (`leave(1)` while 2 is `PreSleep`) |
//! | `releaseSkipsWakeViolatesInvariantTest` | 0-2, 5, 6 | 3-4 (to 5) | |
//! | `markWithoutSleepersViolatesInvariantTest` | 0-2, 8 | 3-7 (to 8) | |
//!
//! A releaser is `Waking` when its section has returned, the state it swapped
//! is free, and its `lock` has not returned while the gate holds `sleepers`.

use std::collections::BTreeMap;
use std::env;
use std::string::{String, ToString};
use std::sync::atomic::Ordering;
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, PoisonError};
use std::thread;
use std::time::{Duration, Instant};
use std::vec::Vec;
use std::{format, vec};

use fraktor_actor_port::sync::RawLock;
use serde::Deserialize;

use crate::std_lock_factory::{StdRawLock, CONTENDED, FREE, HELD};

const THREADS: [usize; 3] = [1, 2, 3];
/// The states the lock passes through without a place to stop.
const PASSING: [&str; 4] = ["Marking", "PreSleep", "WakeArmed", "Woken"];

fn dilated(duration: Duration) -> Duration {
  let factor = env::var("FRAKTOR_TEST_TIME_FACTOR")
    .ok()
    .and_then(|value| value.trim().parse::<f64>().ok())
    .filter(|factor| factor.is_finite() && *factor > 0.0)
    .map_or(1.0, |factor| factor.max(1.0));
  if duration.is_zero() {
    return Duration::ZERO;
  }
  Duration::try_from_secs_f64(duration.as_secs_f64() * factor).unwrap_or(Duration::MAX)
}

fn wait_bound() -> Duration {
  dilated(Duration::from_secs(5))
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Row {
  action: String,
  lock_state: u8,
  pc: BTreeMap<String, String>,
  sleepers_holder: u8,
  asleep: Vec<u8>,
}

impl Row {
  fn passing(&self) -> bool {
    self.pc.values().any(|pc| PASSING.contains(&pc.as_str()))
  }
}

/// A field where the real lock left the model: its name, the model's value
/// and the real one.
type FieldDiff = (String, String, String);

#[derive(Debug)]
struct Diverged {
  step: usize,
  action: String,
  fields: Vec<FieldDiff>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Status {
  Idle,
  InLock,
  InSection,
  Leaving,
}

enum Event {
  Entered(usize),
  Returned(usize),
}

type Command = Box<dyn FnOnce() + Send>;

/// How a thread of the replay runs a section.
#[derive(Clone, Copy, Debug)]
enum WayIn {
  ClosedSection,
  TwoCalls,
}

const EACH_WAY_IN: [WayIn; 2] = [WayIn::ClosedSection, WayIn::TwoCalls];

impl WayIn {
  fn run(self, lock: &StdRawLock, section: &mut dyn FnMut()) {
    if matches!(self, Self::ClosedSection) || lock.try_acquire().is_err() {
      return lock.lock(section);
    }
    section();
    // SAFETY: `try_acquire` took the lock on this thread for this call.
    unsafe { lock.release() };
  }
}

/// A thread that runs the commands it is sent, in order.
struct Worker {
  commands: Option<Sender<Command>>,
}

impl Worker {
  fn start() -> Self {
    let (commands, received) = channel::<Command>();
    drop(thread::spawn(move || {
      for command in received {
        command();
      }
    }));
    Self { commands: Some(commands) }
  }

  fn send(&self, command: Command) {
    self.commands.as_ref().expect("the worker runs").send(command).expect("the worker listens");
  }
}

/// Holds `sleepers` on a thread of its own while it is shut.
struct Gate {
  orders: Sender<bool>,
  done: Receiver<()>,
  shut: bool,
}

impl Gate {
  fn start(lock: Arc<StdRawLock>) -> Self {
    let (orders, received) = channel::<bool>();
    let (done_tx, done) = channel();
    drop(thread::spawn(move || {
      let mut guard = None;
      for shut in received {
        guard = None;
        if shut {
          guard = Some(lock.sleepers.lock().unwrap_or_else(PoisonError::into_inner));
        }
        done_tx.send(()).unwrap_or(());
      }
      drop(guard);
    }));
    Self { orders, done, shut: false }
  }

  fn set(&mut self, shut: bool) {
    if self.shut == shut {
      return;
    }
    self.orders.send(shut).expect("the gate listens");
    self.done.recv_timeout(wait_bound()).expect("the gate answers");
    self.shut = shut;
  }
}

struct Replay {
  way_in: WayIn,
  lock: Arc<StdRawLock>,
  gate: Gate,
  workers: Vec<Worker>,
  events: Receiver<Event>,
  events_tx: Sender<Event>,
  leave: BTreeMap<usize, Sender<()>>,
  status: BTreeMap<usize, Status>,
  asleep: BTreeMap<usize, bool>,
  /// The sleepers a release has woken that have not been seen to leave `wait`.
  notified: BTreeMap<usize, bool>,
}

impl Replay {
  fn new(way_in: WayIn) -> Self {
    let lock = Arc::new(StdRawLock::new());
    let (events_tx, events) = channel();
    Self {
      way_in,
      gate: Gate::start(Arc::clone(&lock)),
      lock,
      workers: THREADS.iter().map(|_| Worker::start()).collect(),
      events,
      events_tx,
      leave: BTreeMap::new(),
      status: THREADS.iter().map(|&t| (t, Status::Idle)).collect(),
      asleep: THREADS.iter().map(|&t| (t, false)).collect(),
      notified: THREADS.iter().map(|&t| (t, false)).collect(),
    }
  }

  fn state(&self) -> u8 {
    self.lock.state.load(Ordering::SeqCst)
  }

  fn drain(&mut self) {
    while let Ok(event) = self.events.try_recv() {
      match event {
        | Event::Entered(t) => {
          self.status.insert(t, Status::InSection);
          self.asleep.insert(t, false);
          self.notified.insert(t, false);
        },
        | Event::Returned(t) => {
          self.status.insert(t, Status::Idle);
        },
      }
    }
  }

  /// Waits at most the dilated bound for `done`, reading the events.
  fn wait_for(&mut self, mut done: impl FnMut(&mut Self) -> bool) {
    let deadline = Instant::now() + wait_bound();
    loop {
      self.drain();
      if done(self) || Instant::now() >= deadline {
        return;
      }
      thread::yield_now();
    }
  }

  fn request(&mut self, t: usize) {
    let free = self.state() == FREE;
    if !free {
      self.gate.set(true);
    }
    let (leave_tx, leave) = channel::<()>();
    self.leave.insert(t, leave_tx);
    let way_in = self.way_in;
    let lock = Arc::clone(&self.lock);
    let events = self.events_tx.clone();
    self.status.insert(t, Status::InLock);
    self.workers[t - 1].send(Box::new(move || {
      way_in.run(&lock, &mut || {
        events.send(Event::Entered(t)).unwrap_or(());
        leave.recv().unwrap_or(());
      });
      events.send(Event::Returned(t)).unwrap_or(());
    }));
    if free {
      self.wait_for(|replay| replay.status[&t] == Status::InSection);
    }
  }

  /// Lets a waiter past the gate and waits until it holds the lock or sleeps.
  fn give_up(&mut self, t: usize) {
    let before = self.state();
    self.gate.set(false);
    self.wait_for(|replay| replay.status[&t] == Status::InSection || replay.seen_asleep(t, before));
  }

  fn seen_asleep(&mut self, t: usize, before: u8) -> bool {
    let holder_inside = self.status.iter().any(|(&other, &status)| other != t && status == Status::InSection);
    if before != HELD || self.state() != CONTENDED || !holder_inside {
      return false;
    }
    let taken = self.lock.sleepers.try_lock().is_ok();
    if taken {
      self.asleep.insert(t, true);
    }
    taken
  }

  fn leave(&mut self, t: usize) {
    let contended = self.state() == CONTENDED;
    if contended {
      self.gate.set(true);
    }
    self.status.insert(t, Status::Leaving);
    drop(self.leave.remove(&t));
    if contended {
      self.wait_for(|replay| replay.state() == FREE);
    } else {
      self.wait_for(|replay| replay.status[&t] == Status::Idle);
    }
  }

  fn arm_wake(&mut self) {
    for (t, &asleep) in &self.asleep {
      self.notified.insert(*t, asleep);
    }
    self.gate.set(false);
  }

  fn wake_one(&mut self, t: usize) {
    self.wait_for(|replay| replay.status[&t] == Status::Idle);
  }

  fn step(&mut self, action: &str) {
    let thread = |name: &str| -> usize {
      action[name.len() + 1..action.len() - 1].parse().unwrap_or_else(|_| panic!("a thread in {action}"))
    };
    match action.split('(').next().unwrap_or_default() {
      | "initWith" => {},
      | "request" => self.request(thread("request")),
      | "giveUp" => self.give_up(thread("giveUp")),
      | "mark" | "sleep" => {},
      | "leave" => self.leave(thread("leave")),
      | "armWake" => self.arm_wake(),
      | "wakeOne" => self.wake_one(thread("wakeOne")),
      | other => panic!("unknown action in std_raw_lock trace: {other}"),
    }
  }

  fn observe(&mut self) -> Row {
    // A woken sleeper takes the lock unless something else holds it; one that
    // has not taken it by the bound is still asleep.
    for t in THREADS {
      if self.notified[&t] {
        self.wait_for(|replay| replay.status[&t] == Status::InSection);
      }
    }
    // A sleeper woken spuriously holds `sleepers` until it waits again, so
    // `sleepers` counts as held only when it stays taken up to the bound. A
    // thread that holds it at a compared row has no name in the model; 9
    // stands for it.
    let mut free = self.gate.shut;
    self.wait_for(|replay| {
      free = free || replay.lock.sleepers.try_lock().is_ok();
      free
    });
    let sleepers_holder = if free { 0 } else { 9 };
    self.drain();
    let pc = THREADS
      .iter()
      .map(|&t| {
        let pc = match self.status[&t] {
          | Status::Idle => "Idle",
          | Status::InSection => "InSection",
          | Status::Leaving => "Waking",
          | Status::InLock if self.asleep[&t] => "Asleep",
          | Status::InLock => "Spinning",
        };
        (t.to_string(), String::from(pc))
      })
      .collect();
    let asleep = THREADS.iter().filter(|t| self.asleep[t]).map(|&t| t as u8).collect();
    Row { action: String::new(), lock_state: self.state(), pc, sleepers_holder, asleep }
  }

  fn check(&mut self, step: usize, expected: &Row) -> Result<(), Diverged> {
    let actual = self.observe();
    let mut fields: Vec<FieldDiff> = Vec::new();
    let mut compare = |name: String, model: String, real: String| {
      if model != real {
        fields.push((name, model, real));
      }
    };
    compare(String::from("lockState"), expected.lock_state.to_string(), actual.lock_state.to_string());
    for t in THREADS {
      let key = t.to_string();
      compare(format!("pc({t})"), expected.pc[&key].clone(), actual.pc[&key].clone());
    }
    compare(String::from("sleepersHolder"), expected.sleepers_holder.to_string(), actual.sleepers_holder.to_string());
    compare(String::from("asleep"), format!("{:?}", expected.asleep), format!("{:?}", actual.asleep));
    if fields.is_empty() {
      return Ok(());
    }
    Err(Diverged { step, action: expected.action.clone(), fields })
  }
}

impl Drop for Replay {
  fn drop(&mut self) {
    self.gate.set(false);
    self.leave.clear();
    for worker in &mut self.workers {
      drop(worker.commands.take());
    }
  }
}

fn load_traces() -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(include_str!("../tests/std_raw_lock_traces.json")).expect("std_raw_lock fixture decodes")
}

/// Replays `name`, comparing each row in which no thread is passing through.
fn replay(name: &str, way_in: WayIn) -> Result<Vec<usize>, Diverged> {
  let traces = load_traces();
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut replay = Replay::new(way_in);
  let mut compared = Vec::new();
  for (index, row) in rows.iter().enumerate() {
    replay.step(&row.action);
    if !row.passing() {
      replay.check(index, row)?;
      compared.push(index);
    }
  }
  Ok(compared)
}

// `wakeWaitsForTheSleeperTest` is not replayed: it ends with thread 1
// `Waking` while thread 2 is still `PreSleep` (its swap done, its `wait` not
// yet entered), and the real lock runs from the swap into `wait` with no place
// to stop. `quint test` checks the run and Apalache the invariant
// (`quint-verify/std_raw_lock_impl.json`).
#[test]
fn std_raw_lock_replays_positive_runs() {
  for way_in in EACH_WAY_IN {
    for (run, compared) in [
      ("sleeperTakesTheLockOnReleaseTest", vec![0, 1, 2, 5, 6, 10]),
      ("uncontendedReleaseWakesNoOneTest", vec![0, 1, 2, 3]),
    ] {
      let rows = replay(run, way_in).unwrap_or_else(|error| {
        panic!("{run} by {way_in:?} diverged at step {} ({}): {:?}", error.step, error.action, error.fields)
      });
      assert_eq!(rows, compared, "{run} by {way_in:?} compares these rows on the real lock");
    }
  }
}

#[test]
fn std_raw_lock_rejects_negative_control_runs() {
  // Each broken run must leave the real lock at the first row the replay
  // compares after the mistake, on the field that shows it, with the model's
  // value and the real one.
  for way_in in EACH_WAY_IN {
    for (run, step, action, field, model, real) in [
      ("releaseSkipsWakeViolatesInvariantTest", 6, "leave(1)", "pc(1)", "Idle", "Waking"),
      ("markWithoutSleepersViolatesInvariantTest", 8, "sleep(2)", "pc(2)", "Asleep", "InSection"),
    ] {
      let error = replay(run, way_in).expect_err(&format!("broken run {run} must diverge from the real lock"));
      assert_eq!(
        (error.step, error.action.as_str()),
        (step, action),
        "unexpected divergence for {run} by {way_in:?}: {:?}",
        error.fields
      );
      let expected = (String::from(field), String::from(model), String::from(real));
      assert!(error.fields.contains(&expected), "{run} must differ on {expected:?}, got {:?}", error.fields);
    }
  }
}
