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

//! Model-based tests that replay `specs/lock_owner.qnt` traces against a
//! real [`LockCell`] and a real [`ReentrantCell`], the monitor of the model,
//! via `quint-connect` (#1294).
//!
//! Each of the model's two contexts is a worker thread, which the execution
//! host names apart. A worker runs every section the model opens in the
//! closure of the section around it, so a nested step takes the lock again
//! from inside, and a take by the other worker waits on the real lock. The
//! driver keeps each worker's stack of sections and whether it waits from
//! what the workers acknowledge. It reads the cell's owner record itself, and
//! asks the monitor whom it lets in while it is held.

use crate::kernel::tests::dilated;
use alloc::{
  boxed::Box,
  collections::BTreeMap,
  format,
  string::{String, ToString},
  vec::Vec,
};
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread;

use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::LockCell;
use crate::kernel::{
  sync::{Arc, OwnerRecord, ReentrantCell, SpinLockFactory},
  tests::{assert_rejects_mutants, pick_value, run_mbt, StdLockFactory, TraceMutant},
};

use core::any::Any;
use std::io;
const SPEC: &str = "../../crates/actor/kernel/specs/impl/lock_owner_impl.qnt";
const SEED: &str = "0x1294";
const SAMPLES: usize = 60;
const STEPS: usize = 14;
const CELL_NAME: &str = "LockOwner::cell";
const MONITOR_NAME: &str = "LockOwner::monitor";
const CONTEXTS: [&str; 2] = ["A", "B"];
const CELL: &str = "cell";
const MONITOR: &str = "monitor";

/// How long an acknowledgement that must come may take.
const PATIENCE: Duration = Duration::from_secs(10);
/// How long a take that must wait is watched before it counts as waiting.
const WINDOW: Duration = Duration::from_millis(100);

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct LockOwnerState {
  stacks: BTreeMap<String, Vec<String>>,
  waits: BTreeMap<String, String>,
  #[serde(rename = "cellHolder")]
  cell_holder: String,
  #[serde(rename = "cellRecord")]
  cell_record: String,
  #[serde(rename = "monitorHolder")]
  monitor_holder: String,
  #[serde(rename = "monitorDepth")]
  monitor_depth: i64,
  #[serde(rename = "monitorRecord")]
  monitor_record: String,
  #[serde(rename = "reentryPanics")]
  reentry_panics: i64,
}

type NewLock = fn() -> Box<dyn RawLock>;

/// The lock of the cell, and the one inside the monitor: one that is taken and
/// released in two calls, and one that only runs closed sections (#2379).
const EACH_LOCK: [NewLock; 2] = [|| SpinLockFactory.new_lock(), || StdLockFactory.new_lock()];

struct Locks {
  cell: LockCell<()>,
  monitor: ReentrantCell<()>,
}

enum Cmd {
  EnterCell,
  Reenter,
  Return,
  Unwind,
  EnterMonitor,
  Leave,
}

enum Ack {
  Entered,
  Panicked(Option<String>),
  Left,
}

enum Exit {
  Return,
  Unwind,
  Leave,
  Closed,
}

/// The payload of the unwind a step asks for. It is raised with
/// `resume_unwind`, which skips the panic hook.
struct Unwinding;

fn panic_text(payload: &(dyn Any + Send)) -> String {
  payload
    .downcast_ref::<String>()
    .cloned()
    .or_else(|| payload.downcast_ref::<&str>().map(|text| (*text).to_string()))
    .unwrap_or_default()
}

// Runs commands until the innermost section ends, opening a nested section
// for every command that takes a lock.
fn serve(locks: &Locks, cmds: &Receiver<Cmd>, acks: &Sender<Ack>) -> Exit {
  loop {
    match cmds.recv() {
      | Err(_) => return Exit::Closed,
      | Ok(Cmd::Return) => return Exit::Return,
      | Ok(Cmd::Unwind) => return Exit::Unwind,
      | Ok(Cmd::Leave) => return Exit::Leave,
      | Ok(Cmd::Reenter) => {
        let taken = panic::catch_unwind(AssertUnwindSafe(|| locks.cell.with(|_| ())));
        drop(acks.send(Ack::Panicked(taken.err().map(|payload| panic_text(payload.as_ref())))));
      },
      | Ok(Cmd::EnterCell) => {
        let mut closed = false;
        let ran = panic::catch_unwind(AssertUnwindSafe(|| {
          locks.cell.with(|_| {
            drop(acks.send(Ack::Entered));
            match serve(locks, cmds, acks) {
              | Exit::Return => {},
              | Exit::Unwind => panic::resume_unwind(Box::new(Unwinding)),
              | Exit::Leave => panic!("a section of the monitor ended inside a section of the cell"),
              | Exit::Closed => closed = true,
            }
          })
        }));
        if let Err(payload) = ran {
          if !payload.is::<Unwinding>() {
            panic::resume_unwind(payload);
          }
        }
        if closed {
          return Exit::Closed;
        }
        drop(acks.send(Ack::Left));
      },
      | Ok(Cmd::EnterMonitor) => {
        let entered = locks.monitor.enter();
        drop(acks.send(Ack::Entered));
        let exit = serve(locks, cmds, acks);
        drop(entered);
        match exit {
          | Exit::Leave => acks.send(Ack::Left).ok(),
          | Exit::Closed => return Exit::Closed,
          | Exit::Return | Exit::Unwind => panic!("a section of the cell ended inside a section of the monitor"),
        };
      },
    }
  }
}

struct Worker {
  cmds: Sender<Cmd>,
  acks: Receiver<Ack>,
  context: Option<usize>,
}

impl Worker {
  // The thread is left behind, not joined: closing its command channel
  // ends it once every lock it waits for is free.
  fn spawn(locks: Arc<Locks>) -> Self {
    let (cmd_tx, cmd_rx) = mpsc::channel::<Cmd>();
    let (ack_tx, ack_rx) = mpsc::channel::<Ack>();
    let (context_tx, context_rx) = mpsc::channel();
    thread::spawn(move || {
      match context_tx.send(OwnerRecord::caller()) {
        | Ok(()) | Err(_) => {},
      }
      serve(&locks, &cmd_rx, &ack_tx);
    });
    let context = context_rx.recv_timeout(dilated(PATIENCE)).expect("the worker names its context");
    Self { cmds: cmd_tx, acks: ack_rx, context }
  }
}

fn mismatch(message: String) -> io::Error {
  io::Error::other(message)
}

// How often a replay took the steps the owner record is for: a re-entry of
// the cell, a take that waited for the other context, and an entry of the
// monitor by its holder.
#[derive(Default)]
struct Reached {
  reentries: AtomicUsize,
  waits: AtomicUsize,
  nested_monitor: AtomicUsize,
}

struct LockOwnerDriver {
  new_lock: NewLock,
  reached: Arc<Reached>,
  locks: Arc<Locks>,
  workers: BTreeMap<String, Worker>,
  stacks: BTreeMap<String, Vec<String>>,
  waits: BTreeMap<String, String>,
  reentry_panics: i64,
}

impl LockOwnerDriver {
  fn new(new_lock: NewLock) -> Self {
    let locks = Arc::new(Locks {
      cell: LockCell::new(new_lock(), CELL_NAME, ()),
      monitor: ReentrantCell::by_name(new_lock(), MONITOR_NAME, ()),
    });
    let workers = CONTEXTS.iter().map(|t| ((*t).to_string(), Worker::spawn(Arc::clone(&locks)))).collect();
    let stacks = CONTEXTS.iter().map(|t| ((*t).to_string(), Vec::new())).collect();
    let waits = CONTEXTS.iter().map(|t| ((*t).to_string(), String::new())).collect();
    Self { new_lock, reached: Arc::new(Reached::default()), locks, workers, stacks, waits, reentry_panics: 0 }
  }

  fn other(t: &str) -> String {
    if t == CONTEXTS[0] { CONTEXTS[1] } else { CONTEXTS[0] }.to_string()
  }

  fn holder(&self, lock: &str) -> String {
    self
      .stacks
      .iter()
      .find(|(_, stack)| stack.iter().any(|held| held == lock))
      .map(|(t, _)| t.clone())
      .unwrap_or_default()
  }

  fn worker(&self, t: &str) -> Result<&Worker> {
    Ok(self.workers.get(t).ok_or_else(|| mismatch(format!("unknown context {t}")))?)
  }

  fn send(&self, t: &str, cmd: Cmd) -> Result {
    self.worker(t)?.cmds.send(cmd).map_err(|_| mismatch(format!("the worker of {t} is gone")))?;
    Ok(())
  }

  fn ack(&self, t: &str, within: Duration) -> Result<Option<Ack>> {
    match self.worker(t)?.acks.recv_timeout(dilated(within)) {
      | Ok(ack) => Ok(Some(ack)),
      | Err(RecvTimeoutError::Timeout) => Ok(None),
      | Err(RecvTimeoutError::Disconnected) => Err(mismatch(format!("the worker of {t} ended")).into()),
    }
  }

  fn push(&mut self, t: &str, lock: &str) {
    self.stacks.entry(t.to_string()).or_default().push(lock.to_string());
  }

  // A take that must wait when the other context holds the lock, and enter
  // otherwise.
  fn enter(&mut self, t: &str, lock: &str, cmd: Cmd) -> Result {
    let held_by_other = self.holder(lock) == Self::other(t);
    self.send(t, cmd)?;
    match self.ack(t, if held_by_other { WINDOW } else { PATIENCE })? {
      | Some(Ack::Entered) => {
        if self.holder(lock) == t {
          self.reached.nested_monitor.fetch_add(1, Ordering::Relaxed);
        }
        self.push(t, lock);
      },
      | Some(_) => return Err(mismatch(format!("{t} answered a take of the {lock} with something else")).into()),
      | None if held_by_other => {
        self.reached.waits.fetch_add(1, Ordering::Relaxed);
        self.waits.insert(t.to_string(), lock.to_string());
      },
      | None => return Err(mismatch(format!("{t} did not take the free {lock}")).into()),
    }
    Ok(())
  }

  // Ends the innermost section of `t`, and lets the other context in when it
  // waits for a lock `t` no longer holds.
  fn leave(&mut self, t: &str, lock: &str, cmd: Cmd) -> Result {
    if self.stacks.get(t).and_then(|stack| stack.last()).map(String::as_str) != Some(lock) {
      return Err(mismatch(format!("the innermost section of {t} is not the {lock}")).into());
    }
    self.send(t, cmd)?;
    match self.ack(t, PATIENCE)? {
      | Some(Ack::Left) => {},
      | _ => return Err(mismatch(format!("{t} did not leave the {lock}")).into()),
    }
    if let Some(stack) = self.stacks.get_mut(t) {
      stack.pop();
    }
    let other = Self::other(t);
    if self.holder(lock).is_empty() && self.waits.get(&other).map(String::as_str) == Some(lock) {
      match self.ack(&other, PATIENCE)? {
        | Some(Ack::Entered) => {
          self.waits.insert(other.clone(), String::new());
          self.push(&other, lock);
        },
        | _ => return Err(mismatch(format!("{other} did not take the {lock} it waited for")).into()),
      }
    }
    Ok(())
  }

  fn reenter(&mut self, t: &str) -> Result {
    self.send(t, Cmd::Reenter)?;
    match self.ack(t, PATIENCE)? {
      | Some(Ack::Panicked(Some(message))) if message.contains(&format!("lock `{CELL_NAME}` taken again")) => {
        self.reentry_panics += 1;
        self.reached.reentries.fetch_add(1, Ordering::Relaxed);
        Ok(())
      },
      | Some(Ack::Panicked(other)) => Err(mismatch(format!("the re-entry of {t} answered {other:?}")).into()),
      | _ => Err(mismatch(format!("the re-entry of {t} did not return")).into()),
    }
  }

  fn recorded(&self, is_holder: impl Fn(Option<usize>) -> bool) -> String {
    self.workers.iter().find(|(_, worker)| is_holder(worker.context)).map(|(t, _)| t.clone()).unwrap_or_default()
  }
}

impl State<LockOwnerDriver> for LockOwnerState {
  fn from_driver(driver: &LockOwnerDriver) -> Result<Self> {
    let monitor = &driver.locks.monitor;
    let monitor_holder = if monitor.is_held() { driver.holder(MONITOR) } else { String::new() };
    let monitor_depth =
      driver.stacks.get(&monitor_holder).map_or(0, |stack| stack.iter().filter(|held| *held == MONITOR).count() as i64);
    Ok(Self {
      stacks: driver.stacks.clone(),
      waits: driver.waits.clone(),
      cell_holder: driver.holder(CELL),
      cell_record: driver.recorded(|context| driver.locks.cell.lock.owner.is_held_by(context)),
      monitor_record: driver.recorded(|context| monitor.is_held() && monitor.try_enter_as(context).is_some()),
      monitor_holder,
      monitor_depth,
      reentry_panics: driver.reentry_panics,
    })
  }
}

impl ReplayDriver for LockOwnerDriver {
  type State = LockOwnerState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let t = || pick_value::<String>(step, "t");
    match step.action_taken() {
      | "init" => {
        let reached = Arc::clone(&self.reached);
        *self = Self { reached, ..Self::new(self.new_lock) };
      },
      | "enterCell" => self.enter(&t()?, CELL, Cmd::EnterCell)?,
      | "reenterCell" => self.reenter(&t()?)?,
      | "returnFromCell" => self.leave(&t()?, CELL, Cmd::Return)?,
      | "unwindFromCell" => self.leave(&t()?, CELL, Cmd::Unwind)?,
      | "enterMonitor" => self.enter(&t()?, MONITOR, Cmd::EnterMonitor)?,
      | "leaveMonitor" => self.leave(&t()?, MONITOR, Cmd::Leave)?,
      | action => return Err(mismatch(format!("unexpected action `{action}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for LockOwnerDriver {
  type State = LockOwnerState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

// Replays on both locks side by side, because most of a replay's time is spent
// watching takes that must wait.
fn on_each_lock(replay: impl Fn(NewLock) + Sync) {
  thread::scope(|scope| {
    for new_lock in EACH_LOCK {
      let replay = &replay;
      scope.spawn(move || replay(new_lock));
    }
  });
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lock_owner_mbt() {
  on_each_lock(|new_lock| {
    let driver = LockOwnerDriver::new(new_lock);
    let reached = Arc::clone(&driver.reached);
    run_mbt("lock_owner_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);
    // The traces are random; the replay counts only when it took the steps
    // the record decides.
    assert!(reached.reentries.load(Ordering::Relaxed) > 0, "no trace took the cell again");
    assert!(reached.waits.load(Ordering::Relaxed) > 0, "no trace made a context wait");
    assert!(reached.nested_monitor.load(Ordering::Relaxed) > 0, "no trace entered the monitor again");
  });
}

type Mutant = TraceMutant<'static, LockOwnerState>;

// Negative controls: each mutant is a way the owner record could go wrong,
// and the real cell and monitor reject its traces at the first state that
// differs.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lock_owner_mbt_rejects_each_mutant() {
  let mutants = [
    // A section that unwinds leaves its context in the record, so the
    // next take by that context would panic as a false re-entry.
    Mutant {
      name: "unwind-keeps-the-record",
      from: "action unwindFromCell(t: Tid): bool = leaveCell(t, NoOne)",
      to: "action unwindFromCell(t: Tid): bool = leaveCell(t, t)",
      differs: |model, rust| model.cell_record != rust.cell_record,
    },
    // A take of the free cell leaves the record alone (#2324): the holder's
    // next take would find no holder and wait for itself instead of
    // panicking.
    Mutant {
      name: "take-skips-the-record",
      from: "      cellHolder' = t,\n      cellRecord' = t,",
      to: "      cellHolder' = t,\n      cellRecord' = cellRecord,",
      differs: |model, rust| model.cell_record != rust.cell_record,
    },
    // A context that waits for the cell writes its name over the holder's.
    Mutant {
      name: "waiter-overwrites-the-record",
      from: "      waits' = waits.set(t, Cell),\n      stacks' = stacks,\n      cellHolder' = cellHolder,\n      cellRecord' = cellRecord,",
      to: "      waits' = waits.set(t, Cell),\n      stacks' = stacks,\n      cellHolder' = cellHolder,\n      cellRecord' = t,",
      differs: |model, rust| model.cell_record != rust.cell_record,
    },
    // The holder's last exit frees the monitor but leaves its name in the
    // record.
    Mutant {
      name: "monitor-exit-keeps-the-record",
      from: "      monitorDepth' = 0,\n      monitorRecord' = NoOne,",
      to: "      monitorDepth' = 0,\n      monitorRecord' = t,",
      differs: |model, rust| model.monitor_record != rust.monitor_record,
    },
    // The monitor does not count the holder's depth: an inner section that
    // ends frees the monitor the outer one still holds.
    Mutant {
      name: "monitor-without-depth",
      from: "val depth = monitorDepth - 1",
      to: "val depth = 0",
      differs: |model, rust| model.monitor_holder != rust.monitor_holder || model.stacks != rust.stacks,
    },
  ];
  on_each_lock(|new_lock| {
    let driver = || LockOwnerDriver::new(new_lock);
    assert_rejects_mutants("lock_owner_mbt", SPEC, None, (SEED, SAMPLES, STEPS), &mutants, driver);
  });
}
