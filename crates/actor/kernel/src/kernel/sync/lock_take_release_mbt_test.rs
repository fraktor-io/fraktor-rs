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

//! Model-based tests that replay `specs/lock_take_release.qnt` traces against a
//! real [`LockCell`] via `quint-connect` (#2379).
//!
//! Each of the model's two contexts is a worker thread, and the cell's lock is
//! the kernel's spin lock behind gates. A worker stops at a gate and tells the
//! driver where it is, so the driver also sees the two stages that no caller of
//! the cell can see. No step waits for time to pass.
//!
//! | model | real cell |
//! |---|---|
//! | `offers` | `calls` for [`GatedLock`], which writes `try_acquire` and `release`, and `sections` for [`SectionsOnly`], which keeps the port's defaults |
//! | `taken` | stopped in `try_acquire` once it took the lock, or in the closed section before the cell's part of it |
//! | `inside` | the closure of `with` or `try_with` runs |
//! | `cleared` | stopped at the start of `release`, or in the closed section after the cell's part of it |
//! | `waiting` | stopped at the start of `lock` |
//! | `way` | the call of the lock in which the context stopped once it was let in |
//! | `foundHeld` | the driver's own `try_lock` on the spin lock failed when the context stopped at the start of `lock` |
//! | `holder` | the driver's own `try_lock` on the spin lock fails, and the context that took it last |
//! | `record` | the cell's `OwnerRecord`, asked about each worker |

use crate::kernel::tests::dilated;
use alloc::{
  boxed::Box,
  collections::{BTreeMap, BTreeSet},
  format,
  rc::Rc,
  string::{String, ToString},
  vec::Vec,
};
use core::cell::RefCell;
use core::mem::ManuallyDrop;
use core::panic::Location;
use core::result;
use core::time::Duration;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread;
use std::thread_local;

use fraktor_actor_port::sync::{AcquireRefusal, LockFactory, RawLock};
use fraktor_testkit_itf::replay::{ReplayDriver, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::super::{LockCell, LockStorage};
use super::panic_text;
use crate::kernel::{
  sync::{Arc, OwnerRecord, SpinLockFactory},
  tests::{
    assert_all_rejected, assert_rejects_mutants_at, pick_value, rejected_as_named, replay_mbt, run_mbt, TraceMutant,
  },
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/lock_take_release_impl.qnt";
const SEED: &str = "0x2379";
const SAMPLES: usize = 60;
const STEPS: usize = 24;
const CELL_NAME: &str = "LockTakeRelease::cell";
const CONTEXTS: [&str; 2] = ["A", "B"];

const CALLS: &str = "calls";
const SECTIONS: &str = "sections";

const TRY_ACQUIRE: &str = "try_acquire";
const TRY_LOCK: &str = "try_lock";
const LOCK: &str = "lock";
const NO_WAY: &str = "";

const TRY_WITH: &str = "try_with";

const IDLE: &str = "idle";
const WAITING: &str = "waiting";
const TAKEN: &str = "taken";
const INSIDE: &str = "inside";
const CLEARED: &str = "cleared";

/// How long a report that must come may take.
const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct TakeReleaseState {
  offers: String,
  stage: BTreeMap<String, String>,
  way: BTreeMap<String, String>,
  #[serde(rename = "foundHeld")]
  found_held: BTreeMap<String, bool>,
  holder: String,
  record: String,
  #[serde(rename = "reentryPanics")]
  reentry_panics: i64,
}

/// A place in the lock at which a worker stops.
#[derive(Clone, Copy, Debug)]
enum Gate {
  Waits,
  Taken(&'static str),
  Cleared(&'static str),
}

enum Order {
  With,
  TryWith,
  Reenter,
  Return,
  Unwind,
  /// Leaves the gate.
  Go,
}

#[derive(Debug)]
enum Report {
  At(Gate),
  Inside,
  /// `try_with` ran nothing.
  Refused,
  /// The call of `with` from inside the section ended in this panic.
  Reentered(Option<String>),
  Returned,
  Unwound,
}

/// The payload of the unwind a step asks for. It is raised with
/// `resume_unwind`, which skips the panic hook.
struct Unwinding;

/// A worker's end of the channels to the driver.
struct Side {
  orders: Receiver<Order>,
  reports: Sender<Report>,
}

impl Side {
  fn report(&self, report: Report) {
    drop(self.reports.send(report));
  }
}

thread_local! {
  /// Set on the workers only, so the driver passes the gates.
  static SIDE: RefCell<Option<Rc<Side>>> = const { RefCell::new(None) };
}

// Holds this worker at `gate` until the driver lets it go on. A driver that is
// gone opens every gate, so that the workers end; one that would wait ends
// here, because a broken cell never lets the lock go.
fn stop_at(gate: Gate) {
  let Some(side) = SIDE.with_borrow(Option::clone) else {
    return;
  };
  side.report(Report::At(gate));
  if side.orders.recv().is_err() && matches!(gate, Gate::Waits) {
    panic::resume_unwind(Box::new(Unwinding));
  }
}

/// The kernel's spin lock with a gate at each stage of a take.
struct GatedLock(Arc<dyn RawLock>);

fn between_gates(call: &'static str, section: &mut dyn FnMut()) {
  struct StopOnDrop(&'static str);

  impl Drop for StopOnDrop {
    fn drop(&mut self) {
      stop_at(Gate::Cleared(self.0));
    }
  }

  stop_at(Gate::Taken(call));
  let _cleared = StopOnDrop(call);
  section();
}

// SAFETY: every call goes to the spin lock, which keeps the contract. A gate
// only holds its caller up.
unsafe impl RawLock for GatedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    stop_at(Gate::Waits);
    self.0.lock(&mut || between_gates(LOCK, section));
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.0.try_lock(&mut || between_gates(TRY_LOCK, section))
  }

  fn try_acquire(&self) -> result::Result<(), AcquireRefusal> {
    self.0.try_acquire()?;
    stop_at(Gate::Taken(TRY_ACQUIRE));
    Ok(())
  }

  unsafe fn release(&self) {
    stop_at(Gate::Cleared(TRY_ACQUIRE));
    // SAFETY: the caller's promise, passed on.
    unsafe { self.0.release() };
  }
}

/// A [`GatedLock`] that keeps the port's defaults for the two calls.
struct SectionsOnly(GatedLock);

// SAFETY: as for `GatedLock`.
unsafe impl RawLock for SectionsOnly {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.0.lock(section);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.0.try_lock(section)
  }
}

/// How a worker calls `with`. The broken cells below replace it.
type With = fn(&LockCell<()>, &dyn Fn());

fn real_with(cell: &LockCell<()>, code: &dyn Fn()) {
  cell.with(|_| code());
}

// The code of a section: it obeys the driver until it is told how to end.
fn run_inside(cell: &LockCell<()>, side: &Side) {
  side.report(Report::Inside);
  loop {
    match side.orders.recv() {
      | Err(_) | Ok(Order::Return) => return,
      | Ok(Order::Unwind) => panic::resume_unwind(Box::new(Unwinding)),
      | Ok(Order::Reenter) => {
        let again = panic::catch_unwind(AssertUnwindSafe(|| cell.with(|_| ())));
        side.report(Report::Reentered(again.err().map(|payload| panic_text(payload.as_ref()))));
      },
      | Ok(Order::TryWith) => side.report(match cell.try_with(|_| ()) {
        | None => Report::Refused,
        | Some(()) => Report::Returned,
      }),
      | Ok(Order::With | Order::Go) => panic!("no gate is shut inside a section"),
    }
  }
}

fn serve(cell: &LockCell<()>, with: With, side: &Side) {
  while let Ok(order) = side.orders.recv() {
    let ran = panic::catch_unwind(AssertUnwindSafe(|| match order {
      | Order::With => {
        with(cell, &|| run_inside(cell, side));
        Some(())
      },
      | Order::TryWith => cell.try_with(|_| run_inside(cell, side)),
      | _ => panic!("a worker outside of a section only takes the cell"),
    }));
    side.report(match ran {
      | Ok(Some(())) => Report::Returned,
      | Ok(None) => Report::Refused,
      | Err(payload) if payload.is::<Unwinding>() => Report::Unwound,
      | Err(payload) => panic::resume_unwind(payload),
    });
  }
}

struct Worker {
  orders: Sender<Order>,
  reports: Receiver<Report>,
  context: Option<usize>,
}

impl Worker {
  // The thread is left behind, not joined: closing its channel of orders ends
  // it.
  fn spawn(cell: Arc<LockCell<()>>, with: With) -> Self {
    let (orders, received) = mpsc::channel();
    let (report_tx, reports) = mpsc::channel();
    let (context_tx, context_rx) = mpsc::channel();
    thread::spawn(move || {
      let side = Rc::new(Side { orders: received, reports: report_tx });
      SIDE.set(Some(Rc::clone(&side)));
      match context_tx.send(OwnerRecord::caller()) {
        | Ok(()) | Err(_) => {},
      }
      serve(&cell, with, &side);
    });
    let context = context_rx.recv_timeout(dilated(PATIENCE)).expect("the worker names its context");
    Self { orders, reports, context }
  }
}

fn mismatch(message: String) -> io::Error {
  io::Error::other(message)
}

/// The steps that a replay took: the action, with the method of the cell when
/// the action takes a free lock, what the lock offers, and the way in that the
/// context used.
type Reached = Rc<RefCell<BTreeSet<(String, String, String)>>>;

struct TakeReleaseDriver {
  reached: Reached,
  with: With,
  offers: String,
  /// The spin lock behind the gates.
  raw: Arc<dyn RawLock>,
  cell: Arc<LockCell<()>>,
  workers: BTreeMap<String, Worker>,
  stage: BTreeMap<String, String>,
  way: BTreeMap<String, String>,
  found_held: BTreeMap<String, bool>,
  last_taker: String,
  unwinds: bool,
  reentry_panics: i64,
}

impl TakeReleaseDriver {
  fn new(with: With, reached: Reached) -> Self {
    Self::offering(CALLS, with, reached)
  }

  fn offering(offers: &str, with: With, reached: Reached) -> Self {
    let raw: Arc<dyn RawLock> = Arc::from(SpinLockFactory.new_lock());
    let gated = GatedLock(Arc::clone(&raw));
    let lock: Box<dyn RawLock> = if offers == CALLS { Box::new(gated) } else { Box::new(SectionsOnly(gated)) };
    let cell = Arc::new(LockCell::new(lock, CELL_NAME, ()));
    let each = |value: &str| CONTEXTS.iter().map(|t| ((*t).to_string(), value.to_string())).collect();
    Self {
      reached,
      with,
      offers: offers.to_string(),
      raw,
      workers: CONTEXTS.iter().map(|t| ((*t).to_string(), Worker::spawn(Arc::clone(&cell), with))).collect(),
      cell,
      stage: each(IDLE),
      way: each(NO_WAY),
      found_held: CONTEXTS.iter().map(|t| ((*t).to_string(), false)).collect(),
      last_taker: String::new(),
      unwinds: false,
      reentry_panics: 0,
    }
  }

  // Every worker stands still between two steps, so this does not get in the
  // way of one that is about to take the lock.
  fn is_free(&self) -> bool {
    self.raw.try_lock(&mut || {})
  }

  fn ask(&self, t: &str, order: Order) -> Result<Report> {
    let worker = self.workers.get(t).ok_or_else(|| mismatch(format!("unknown context {t}")))?;
    worker.orders.send(order).map_err(|_| mismatch(format!("the worker of {t} is gone")))?;
    let report = worker.reports.recv_timeout(dilated(PATIENCE));
    Ok(report.map_err(|error| mismatch(format!("the worker of {t} does not answer: {error}")))?)
  }

  fn put(&mut self, t: &str, stage: &str, way: &str) {
    self.stage.insert(t.to_string(), stage.to_string());
    self.way.insert(t.to_string(), way.to_string());
  }

  // Sends `order` and takes over where the worker says it is.
  fn advance(&mut self, t: &str, order: Order) -> Result {
    match self.ask(t, order)? {
      | Report::At(Gate::Waits) => {
        self.put(t, WAITING, NO_WAY);
        self.found_held.insert(t.to_string(), !self.is_free());
      },
      | Report::At(Gate::Taken(way)) => {
        self.last_taker = t.to_string();
        self.put(t, TAKEN, way);
      },
      | Report::Inside => {
        self.stage.insert(t.to_string(), INSIDE.to_string());
      },
      | Report::At(Gate::Cleared(way)) => self.put(t, CLEARED, way),
      | Report::Refused => {},
      | Report::Returned if !self.unwinds => self.leave(t),
      | Report::Unwound if self.unwinds => self.leave(t),
      | report => return Err(mismatch(format!("{t} answered {report:?}")).into()),
    }
    Ok(())
  }

  fn leave(&mut self, t: &str) {
    self.put(t, IDLE, NO_WAY);
    self.found_held.insert(t.to_string(), false);
  }

  fn open_section(&mut self, t: &str) -> Result {
    if self.stage[t] == WAITING && self.is_free() {
      self.advance(t, Order::Go)?;
    }
    Ok(())
  }

  fn end(&mut self, t: &str, order: Order, unwinds: bool) -> Result {
    self.unwinds = unwinds;
    self.advance(t, order)
  }

  fn reenter(&mut self, t: &str) -> Result {
    match self.ask(t, Order::Reenter)? {
      | Report::Reentered(Some(text)) if text.contains(&format!("lock `{CELL_NAME}` taken again")) => {
        self.reentry_panics += 1;
        Ok(())
      },
      | report => Err(mismatch(format!("the re-entry of {t} answered {report:?}")).into()),
    }
  }
}

impl State<TakeReleaseDriver> for TakeReleaseState {
  fn from_driver(driver: &TakeReleaseDriver) -> Result<Self> {
    let recorded = driver.workers.iter().find(|(_, worker)| driver.cell.lock.owner.is_held_by(worker.context));
    Ok(Self {
      offers: driver.offers.clone(),
      stage: driver.stage.clone(),
      way: driver.way.clone(),
      found_held: driver.found_held.clone(),
      holder: if driver.is_free() { String::new() } else { driver.last_taker.clone() },
      record: recorded.map(|(t, _)| t.clone()).unwrap_or_default(),
      reentry_panics: driver.reentry_panics,
    })
  }
}

impl ReplayDriver for TakeReleaseDriver {
  type State = TakeReleaseState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action == "init" {
      let offered = pick_value::<String>(step, "offered")?;
      *self = Self::offering(&offered, self.with, Rc::clone(&self.reached));
      return Ok(());
    }
    let t = pick_value::<String>(step, "t")?;
    let method = pick_value::<String>(step, "method")?;
    let before = self.way[&t].clone();
    match action {
      | "takeFree" if method == TRY_WITH => self.advance(&t, Order::TryWith)?,
      | "takeFree" | "findHeld" => self.advance(&t, Order::With)?,
      | "openSection" => self.open_section(&t)?,
      | "recordHolder" => self.advance(&t, Order::Go)?,
      | "reenter" => self.reenter(&t)?,
      | "refuse" => self.advance(&t, Order::TryWith)?,
      | "returnFrom" => self.end(&t, Order::Return, false)?,
      | "unwindFrom" => self.end(&t, Order::Unwind, true)?,
      | "letGo" => self.advance(&t, Order::Go)?,
      | _ => return Err(mismatch(format!("unexpected action `{action}`")).into()),
    }
    let taken = if action == "takeFree" { format!("{action} by {method}") } else { action.to_string() };
    let way = if before.is_empty() { self.way[&t].clone() } else { before };
    self.reached.borrow_mut().insert((taken, self.offers.clone(), way));
    Ok(())
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for TakeReleaseDriver {
  type State = TakeReleaseState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lock_take_release_mbt() {
  let reached = Reached::default();
  let driver = TakeReleaseDriver::new(real_with, Rc::clone(&reached));
  run_mbt("lock_take_release_mbt", SPEC, None, SEED, SAMPLES, STEPS, driver);

  // The traces are random; the replay counts only when it took every step on
  // both kinds of lock, and on each way out of a lock that offers both ways in.
  let mut wanted = BTreeSet::new();
  let mut want = |action: &str, offers: &str, way: &str| {
    wanted.insert((action.to_string(), offers.to_string(), way.to_string()));
  };
  for (offers, way) in [(CALLS, TRY_ACQUIRE), (CALLS, LOCK), (SECTIONS, TRY_LOCK), (SECTIONS, LOCK)] {
    for action in ["recordHolder", "reenter", "refuse", "returnFrom", "unwindFrom", "letGo"] {
      want(action, offers, way);
    }
  }
  for (offers, asking) in [(CALLS, TRY_ACQUIRE), (SECTIONS, TRY_LOCK)] {
    want("takeFree by with", offers, asking);
    want("takeFree by try_with", offers, asking);
    want("openSection", offers, LOCK);
    want("findHeld", offers, NO_WAY);
    want("refuse", offers, NO_WAY);
  }
  let reached = reached.borrow();
  let missing: Vec<_> = wanted.difference(&reached).collect();
  assert!(missing.is_empty(), "no trace took these steps: {missing:?}");
}

type Mutant = TraceMutant<'static, TakeReleaseState>;

// Negative controls: each mutant is a way in which taking and letting go could
// go wrong, and the real cell leaves its traces at the named step.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lock_take_release_mbt_rejects_each_mutant() {
  assert_rejects_mutants_at(
    "lock_take_release_mbt",
    SPEC,
    None,
    (SEED, SAMPLES, STEPS),
    &[
      // The code unwinds, and the call ends with the raw lock still held.
      (
        Mutant {
          name: "unwind-keeps-the-lock",
          from: "action unwindFrom(t: Tid): bool = endCode(t)",
          to: "action unwindFrom(t: Tid): bool = unwindFromBugKeepsTheLock(t)",
          differs: |model, rust| model.holder == rust.holder && model.stage != rust.stage,
        },
        "unwindFrom",
      ),
      // The raw lock goes while the record still names the holder.
      (
        Mutant {
          name: "lock-goes-before-the-record",
          from: "action returnFrom(t: Tid): bool = endCode(t)",
          to: "action returnFrom(t: Tid): bool = letGoBugBeforeTheRecord(t)",
          differs: |model, rust| model.holder != rust.holder && model.record != rust.record,
        },
        "returnFrom",
      ),
      // The code runs, and the record names no one.
      (
        Mutant {
          name: "code-runs-without-a-record",
          from: "    record' = t,",
          to: "    record' = record,",
          differs: |model, rust| model.record != rust.record,
        },
        "recordHolder",
      ),
      // A lock that keeps the port's defaults is taken with `try_acquire`.
      (
        Mutant {
          name: "defaults-are-taken-with-the-calls",
          from: "    Methods.contains(method),\n    take(t, askingCall(offers)),",
          to: "    Methods.contains(method),\n    take(t, TryAcquire),",
          differs: |model, rust| rust.offers == SECTIONS && model.way != rust.way,
        },
        "takeFree",
      ),
      // A free lock that offers the two calls is entered through a closed
      // section.
      (
        Mutant {
          name: "the-two-calls-are-not-used",
          from: "    Methods.contains(method),\n    take(t, askingCall(offers)),",
          to: "    Methods.contains(method),\n    take(t, TryLock),",
          differs: |model, rust| rust.offers == CALLS && model.way != rust.way,
        },
        "takeFree",
      ),
      // A free lock that keeps the port's defaults is entered through the call
      // that waits.
      (
        Mutant {
          name: "a-free-lock-is-waited-for",
          from: "    Methods.contains(method),\n    take(t, askingCall(offers)),",
          to: "    Methods.contains(method),\n    take(t, if (offers == Calls) TryAcquire else Lock),",
          differs: |model, rust| rust.offers == SECTIONS && model.way != rust.way,
        },
        "takeFree",
      ),
      // The holder's own `with` does not panic.
      (
        Mutant {
          name: "reentry-is-not-seen",
          from: "    reentryPanics' = reentryPanics + 1,",
          to: "    reentryPanics' = reentryPanics,",
          differs: |model, rust| model.reentry_panics != rust.reentry_panics,
        },
        "reenter",
      ),
    ],
    || TakeReleaseDriver::new(real_with, Reached::default()),
  );
}

/// The cell, except that it lets the lock go on the line after the code: an
/// unwind passes that line.
fn with_release_after_the_code(cell: &LockCell<()>, code: &dyn Fn()) {
  let Ok(acquired) = cell.lock.try_acquire(OwnerRecord::caller(), Location::caller()) else {
    return real_with(cell, code);
  };
  let acquired = ManuallyDrop::new(acquired);
  code();
  drop(ManuallyDrop::into_inner(acquired));
}

/// The cell, except that the two lines of its guard are swapped.
fn with_record_cleared_last(cell: &LockCell<()>, code: &dyn Fn()) {
  struct ReleaseThenClear<'a>(&'a LockCell<()>);

  impl Drop for ReleaseThenClear<'_> {
    fn drop(&mut self) {
      // SAFETY: made right after `try_acquire` took the lock, and dropped once.
      unsafe { self.0.lock.storage.raw().release() };
      self.0.lock.owner.clear();
    }
  }

  if cell.lock.storage.raw().try_acquire().is_err() {
    return real_with(cell, code);
  }
  let _acquired = ReleaseThenClear(cell);
  cell.lock.owner.record(OwnerRecord::caller());
  code();
}

/// The cell, except that it does not record who took the lock.
fn with_no_record(cell: &LockCell<()>, code: &dyn Fn()) {
  let Ok(_acquired) = cell.lock.try_acquire(OwnerRecord::caller(), Location::caller()) else {
    return real_with(cell, code);
  };
  cell.lock.owner.clear();
  code();
}

/// The cell, except that it goes straight to `lock` whatever the lock answered.
fn with_a_wait_for_a_free_lock(cell: &LockCell<()>, code: &dyn Fn()) {
  let (context, place) = (OwnerRecord::caller(), Location::caller());
  match cell.lock.try_acquire(context, place) {
    | Ok(_acquired) => code(),
    | Err(_) => cell.lock.run_section(AcquireRefusal::Held, context, place, &mut || code()),
  }
}

// Negative controls the other way round: the traces of the model itself, on
// cells that break one rule each.
#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn lock_take_release_mbt_rejects_each_broken_cell() {
  type Differs = fn(&TakeReleaseState, &TakeReleaseState) -> bool;
  let broken: [(&str, With, Option<&str>, Differs); 4] = [
    ("release-after-the-code", with_release_after_the_code, Some("unwindFrom"), |_, rust| {
      !rust.holder.is_empty() && rust.stage[&rust.holder] == IDLE
    }),
    // The first trace that ends a section shows it, whichever way it ends.
    ("record-cleared-last", with_record_cleared_last, None, |model, rust| {
      model.stage == rust.stage && model.record.is_empty() && rust.record == rust.holder
    }),
    ("no-record", with_no_record, Some("recordHolder"), |model, rust| {
      model.stage == rust.stage && rust.record.is_empty() && model.record == model.holder
    }),
    ("waits-for-a-free-lock", with_a_wait_for_a_free_lock, Some("takeFree"), |model, rust| {
      let waits = |t: &&str| rust.stage[*t] == WAITING && !rust.found_held[*t] && model.stage[*t] == TAKEN;
      rust.offers == SECTIONS && rust.holder.is_empty() && CONTEXTS.iter().any(waits)
    }),
  ];
  assert_all_rejected(broken.into_iter().map(|(name, with, at, differs)| {
    rejected_as_named(name, TakeReleaseDriver::new(with, Reached::default()), at, differs, |observed| {
      replay_mbt(name, SPEC, None, SEED, SAMPLES, STEPS, observed)
    })
  }));
}
