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

//! Replays the named runs of `crates/actor/adaptor-std/specs/interface/std_scheduler_driver_contract.qnt`
//! from `std_scheduler_driver_traces.json` (written by
//! `python3 scripts/quint_run_fixtures.py std_scheduler_driver`) on a real
//! [`RevolverSchedulerDriver`] (#2176).
//!
//! The wheel is a tick that the replay steers: each `next_tick` of an open
//! wheel waits for the replay's command and answers `Advanced` or a long
//! `Sleep`; a closed wheel answers `Stopped`. `dropInTick` hands the replay's
//! handle of the driver to the tick, which drops it on the driver thread.
//! `closeDriver` closes from a thread of its own, so a close that waits for a
//! tick in flight does not stop the replay. After each step the replay waits
//! until the real driver reaches the model's state or a limit passes.
//!
//! The negative controls replay the runs of the broken modes; each must
//! diverge from the real driver at the step that shows the mistake.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{channel, Receiver, Sender};
use std::sync::{Arc, Mutex, MutexGuard, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use fraktor_actor_adaptor_std::RevolverSchedulerDriver;
use fraktor_actor_port::scheduler::{SchedulerCloseError, SchedulerTick, TickOutcome};
use serde::Deserialize;

mod test_support;
use test_support::dilated;

const LONG_SLEEP: Duration = Duration::from_secs(10);
const CONVERGE: Duration = Duration::from_secs(3);
const SETTLE: Duration = Duration::from_millis(100);
/// The window the last step of a negative control gives the real side, so a
/// slow thread cannot hide the divergence.
const NEGATIVE_WINDOW: Duration = Duration::from_millis(1500);
/// Upper bound on negative-control convergence wait, strictly below
/// `RevolverSchedulerDriver`'s fixed 5 s shutdown timeout (#2654) so a high
/// `FRAKTOR_TEST_TIME_FACTOR` does not let a healthy `close` time out and
/// match the `CloseSkipsJoin` broken model.
const NEGATIVE_CONVERGE_CAP: Duration = Duration::from_secs(3);
const POLL: Duration = Duration::from_millis(5);

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
struct Observed {
  phase: String,
  ticks: usize,
  closes: usize,
  closer: String,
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

enum Command {
  Advance,
  Sleep,
  DropDriver,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
  mutex.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// A wheel whose every open tick waits for the replay's command.
struct SteeredTick {
  commands: Mutex<Receiver<Command>>,
  handoff: Mutex<Option<Arc<RevolverSchedulerDriver>>>,
  closed: AtomicBool,
  inside: AtomicBool,
  ticks: AtomicUsize,
  closes: AtomicUsize,
  /// The tick started to drop the driver, and that drop returned normally.
  drop_started: AtomicBool,
  drop_returned: AtomicBool,
}

impl SchedulerTick for SteeredTick {
  fn next_tick(&self) -> TickOutcome {
    if self.closed.load(Ordering::SeqCst) {
      return TickOutcome::Stopped;
    }
    self.ticks.fetch_add(1, Ordering::SeqCst);
    self.inside.store(true, Ordering::SeqCst);
    let command = lock(&self.commands).recv();
    let outcome = if self.closed.load(Ordering::SeqCst) {
      TickOutcome::Stopped
    } else {
      match command {
        | Ok(Command::Advance) => TickOutcome::Advanced,
        | Ok(Command::Sleep) => TickOutcome::Sleep(dilated(LONG_SLEEP)),
        | Ok(Command::DropDriver) => {
          let driver = lock(&self.handoff).take();
          self.drop_started.store(true, Ordering::SeqCst);
          drop(driver);
          self.drop_returned.store(true, Ordering::SeqCst);
          TickOutcome::Sleep(dilated(LONG_SLEEP))
        },
        | Err(_) => TickOutcome::Stopped,
      }
    };
    self.inside.store(false, Ordering::SeqCst);
    outcome
  }

  fn close(&self) -> Result<(), SchedulerCloseError> {
    self.closes.fetch_add(1, Ordering::SeqCst);
    self.closed.store(true, Ordering::SeqCst);
    Ok(())
  }

  fn is_closed(&self) -> bool {
    self.closed.load(Ordering::SeqCst)
  }
}

struct Replay {
  window: Duration,
  converge_limit: Duration,
  tick: Arc<SteeredTick>,
  commands: Option<Sender<Command>>,
  driver: Option<Arc<RevolverSchedulerDriver>>,
  watch: Weak<RevolverSchedulerDriver>,
  closer: Option<JoinHandle<()>>,
  closer_returned: Arc<AtomicBool>,
}

impl Replay {
  fn new() -> Self {
    let (commands, steering) = channel();
    let tick = Arc::new(SteeredTick {
      commands: Mutex::new(steering),
      handoff: Mutex::new(None),
      closed: AtomicBool::new(false),
      inside: AtomicBool::new(false),
      ticks: AtomicUsize::new(0),
      closes: AtomicUsize::new(0),
      drop_started: AtomicBool::new(false),
      drop_returned: AtomicBool::new(false),
    });
    let driver = Arc::new(RevolverSchedulerDriver::start(Arc::clone(&tick)));
    let watch = Arc::downgrade(&driver);
    Self {
      window: dilated(SETTLE),
      converge_limit: dilated(CONVERGE),
      tick,
      commands: Some(commands),
      driver: Some(driver),
      watch,
      closer: None,
      closer_returned: Arc::new(AtomicBool::new(false)),
    }
  }

  fn command(&self, command: Command) {
    self.commands.as_ref().expect("the replay steers the tick").send(command).expect("the driver thread listens");
  }

  fn step(&mut self, action: &str) {
    match action {
      | "tickAdvanced" => self.command(Command::Advance),
      | "tickSleep" => self.command(Command::Sleep),
      | "closeDriver" => {
        let driver = Arc::clone(self.driver.as_ref().expect("the replay holds the driver"));
        let returned = Arc::clone(&self.closer_returned);
        self.closer = Some(thread::spawn(move || {
          driver.close();
          returned.store(true, Ordering::SeqCst);
        }));
      },
      | "closeAgain" => self.driver.as_ref().expect("the replay holds the driver").close(),
      | "dropInTick" => {
        *lock(&self.tick.handoff) = self.driver.take();
        self.command(Command::DropDriver);
      },
      | other if other.starts_with("initWith(") => {},
      | other => panic!("unknown action in std_scheduler_driver trace: {other}"),
    }
  }

  fn actual(&self) -> Observed {
    let driver_holders = usize::from(self.watch.strong_count() > 0);
    // The replay's handle, the driver's, and the driver thread's.
    let thread_alive = Arc::strong_count(&self.tick) > 1 + driver_holders;
    let drop_failed = self.tick.drop_started.load(Ordering::SeqCst) && !self.tick.drop_returned.load(Ordering::SeqCst);
    let phase = if !thread_alive && drop_failed {
      // The driver thread ended inside the drop: the drop panicked.
      "DropPanicked"
    } else if !thread_alive {
      "Exited"
    } else if self.tick.inside.load(Ordering::SeqCst) {
      "Ticking"
    } else {
      "Sleeping"
    };
    let closer = if self.closer.is_none() {
      "NoCloser"
    } else if self.closer_returned.load(Ordering::SeqCst) {
      "CloserReturned"
    } else {
      "CloserWaiting"
    };
    Observed {
      phase: String::from(phase),
      ticks: self.tick.ticks.load(Ordering::SeqCst),
      closes: self.tick.closes.load(Ordering::SeqCst),
      closer: String::from(closer),
    }
  }

  /// Waits until the real driver reaches `expected`, and stays there for a
  /// while, or until the limit passes.
  fn converge(&self, expected: &Observed) -> Observed {
    let limit = Instant::now() + self.converge_limit;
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
    // A closed wheel stops the tick in flight; then the driver can end.
    self.tick.closed.store(true, Ordering::SeqCst);
    drop(self.commands.take());
    if let Some(closer) = self.closer.take() {
      drop(closer.join());
    }
    drop(self.driver.take());
  }
}

fn load_traces() -> BTreeMap<String, Vec<Row>> {
  serde_json::from_str(include_str!("std_scheduler_driver_traces.json")).expect("std_scheduler_driver fixture decodes")
}

fn replay(name: &str, negative: bool) -> Result<(), Diverged> {
  let traces = load_traces();
  let rows = traces.get(name).unwrap_or_else(|| panic!("missing trace {name}"));
  let mut replay = Replay::new();
  for (index, row) in rows.iter().enumerate() {
    if negative && index + 1 == rows.len() {
      replay.window = dilated(NEGATIVE_WINDOW);
      replay.converge_limit = dilated(CONVERGE).min(NEGATIVE_CONVERGE_CAP);
    }
    replay.step(&row.action);
    replay.check(index, &row.action, &row.s)?;
  }
  Ok(())
}

#[test]
fn std_scheduler_driver_replays_positive_runs() {
  for run in [
    "advancedTicksAgainTest",
    "closeWakesSleepingDriverTest",
    "closeWaitsForTickInFlightTest",
    "dropOnDriverThreadEndsTest",
  ] {
    replay(run, false)
      .unwrap_or_else(|error| panic!("{run} diverged at step {} ({}): {}", error.step, error.action, error.detail));
  }
}

#[test]
fn std_scheduler_driver_rejects_negative_control_runs() {
  for (run, expected_action) in [
    ("closeSkipsJoinViolatesInvariantTest", "closeDriver"),
    ("missedWakeOnCloseViolatesInvariantTest", "closeDriver"),
    ("joinSelfOnDropViolatesInvariantTest", "dropInTick"),
  ] {
    let error = replay(run, true).expect_err(&format!("broken run {run} must diverge from the real driver"));
    assert_eq!(error.action, expected_action, "unexpected divergence for {run}: {}", error.detail);
  }
}
