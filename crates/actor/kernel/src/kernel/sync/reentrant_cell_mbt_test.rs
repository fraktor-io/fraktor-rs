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

//! Model-based tests that replay `specs/reentrant_lock.qnt` traces against a
//! real [`ReentrantCell`] via `quint-connect` (#2535).
//!
//! Each of the model's three contexts is a thread. The execution host vouches for
//! that of `A` alone, and gives all three the number of its proof as their name
//! (#3866). A thread makes
//! the calls of the cell that the trace says, and stops at each place where the
//! cell leaves its closed section: where it asks the host for a signal, where it
//! sleeps on that signal, and where it raises one of another context. The driver
//! lets one thread go on at a time, so the threads take the closed sections in
//! the order of the trace.
//!
//! After each step the driver reads who holds the lock, how often, and who
//! stands in line from the cell itself, and compares them, and where each
//! thread stopped, with the model. It reads the live borrows from the cell as
//! well (#2871). A thread borrows from the first level that it took, which
//! outlives every other one, and the refusals are the panics of the cell.

use alloc::boxed::Box;
use alloc::collections::{BTreeMap, BTreeSet};
use alloc::format;
use alloc::rc::Rc;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::cell::{Cell, RefCell};
use core::marker::PhantomData;
use core::mem::{self, ManuallyDrop};
use core::ptr;
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use core::time::Duration;
use std::io;
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc::{self, Receiver, RecvTimeoutError, Sender};
use std::thread;
use std::thread_local;

use fraktor_actor_port::{sync::LockFactory, WakeSignal};
use fraktor_testkit_itf::replay::{ReplayDriver, ReplayMode, StepView};
use quint_connect::{Driver, Result, State, Step};
use serde::Deserialize;

use super::{go_unproven, stage_waits, Borrowed, BorrowedRef, StagedHost, Waits, NAME};
use crate::kernel::sync::{Arc, Entered, ReentrantCell, Suspended};
use crate::kernel::tests::{
  assert_rejects_cached_mutants, assert_rejects_mutants, dilated, pick_bool, pick_value, replay_mbt, replay_mbt_in,
  resolve_seed, CondvarSignal, StdLockFactory, TraceMutant,
};

const SPEC: &str = "../../crates/actor/kernel/specs/impl/reentrant_lock_impl.qnt";
/// Its walks take every step that `matches_the_model` counts.
const SEED: &str = "0x17";
const SAMPLES: usize = 200;
const STEPS: usize = 30;
/// The contexts, and whether the host vouches for them.
const CONTEXTS: [(&str, bool); 3] = [("A", true), ("B", false), ("C", false)];
const NOBODY: &str = "";
const LATE: &str = "late";

/// How long a thread may take to its next stop.
const PATIENCE: Duration = Duration::from_secs(10);
/// The limit of a wait that has one. Only the trace moves a thread's clock.
const LIMIT: Duration = Duration::from_secs(1);

#[derive(Debug, PartialEq, Eq, Deserialize)]
struct ReentrantLockState {
  s: Lock,
}

/// The model's record of the lock. The cell does not keep which calls have a
/// limit, so `limited` is not compared.
#[derive(Debug, PartialEq, Eq, Deserialize)]
struct Lock {
  holder: String,
  depth: usize,
  place: BTreeMap<String, usize>,
  levels: BTreeMap<String, usize>,
  suspended: BTreeMap<String, usize>,
  doing: BTreeMap<String, String>,
  raised: BTreeSet<String>,
  raising: BTreeMap<String, String>,
  answer: BTreeMap<String, String>,
  readers: usize,
  writer: bool,
}

/// What a thread does next.
enum Order {
  Enter {
    within: bool,
  },
  Leave,
  Unwind,
  Suspend,
  Resume,
  BorrowShared,
  BorrowExclusive,
  ReturnShared,
  ReturnExclusive,
  /// The thread goes on from where it stopped inside a call, after the end of
  /// its limit when `time_is_over`.
  GoOn {
    time_is_over: bool,
  },
  /// The wait that the thread sleeps in unwinds.
  BreakOff,
}

/// The signal that a context sleeps on, by its address in the cell's line.
#[derive(Clone, Default)]
struct Bed {
  address: usize,
  raised: Arc<AtomicBool>,
}

/// Where a thread stopped.
enum At {
  Out,
  Refused,
  Asleep(Bed),
  /// Before the raise of the signal with this address.
  Raising(usize),
}

/// What a thread tells the driver when it stops. The levels are the thread's
/// own account.
struct Told {
  at: At,
  levels: usize,
  suspended: usize,
  answer: &'static str,
}

/// The payload of the unwinds that a trace asks for. They are raised with
/// `resume_unwind`, which skips the panic hook.
struct Unwinding;

/// One thread's side of the replay: it tells the driver where the thread
/// stopped, and waits for the next order. It is also the thread's clock.
struct Stage {
  told: Sender<Told>,
  orders: Receiver<Order>,
  clock: Cell<Duration>,
  levels: Cell<usize>,
  suspended: Cell<usize>,
  answer: Cell<&'static str>,
}

thread_local! {
  static STAGE: RefCell<Option<Rc<Stage>>> = const { RefCell::new(None) };
}

impl Stage {
  /// Stops the thread at `at` until its next order. There is none once the
  /// driver is gone; the thread then goes on by itself to its end.
  fn stop(&self, at: At) -> Option<Order> {
    let (levels, suspended, answer) = (self.levels.get(), self.suspended.get(), self.answer.get());
    drop(self.told.send(Told { at, levels, suspended, answer }));
    let order = self.orders.recv().ok();
    match order {
      | Some(Order::GoOn { time_is_over: true }) => self.clock.set(self.clock.get() + LIMIT),
      | Some(Order::BreakOff) => self.answer.set("broke off"),
      | _ => {},
    }
    order
  }
}

fn stop(at: At) -> Option<Order> {
  STAGE.with_borrow(Clone::clone)?.stop(at)
}

impl Waits for Stage {
  fn wait_time(&self) -> Option<Duration> {
    Some(self.clock.get())
  }

  fn new_wait_signal(&self) -> Option<Box<dyn WakeSignal>> {
    self.stop(At::Refused);
    Some(Box::new(StagedSignal::default()))
  }
}

/// A signal whose thread stops where it sleeps, and that stops the thread that
/// raises it.
#[derive(Default)]
struct StagedSignal {
  raised: Arc<AtomicBool>,
  signal: CondvarSignal,
}

impl StagedSignal {
  fn address(&self) -> usize {
    ptr::from_ref(self) as usize
  }
}

impl WakeSignal for StagedSignal {
  fn notify(&self) {
    stop(At::Raising(self.address()));
    self.raised.store(true, Ordering::SeqCst);
    self.signal.notify();
  }

  fn wait(&self, max: Duration) -> bool {
    let bed = Bed { address: self.address(), raised: Arc::clone(&self.raised) };
    let max = match stop(At::Asleep(bed)) {
      | Some(Order::BreakOff) => panic::resume_unwind(Box::new(Unwinding)),
      | Some(_) => Duration::ZERO,
      | None => max,
    };
    self.raised.store(false, Ordering::SeqCst);
    self.signal.wait(max)
  }
}

/// Runs `call`, and returns `None` when it unwinds as the trace asked.
fn unless_it_unwinds<R>(call: impl FnOnce() -> R) -> Option<R> {
  match panic::catch_unwind(AssertUnwindSafe(call)) {
    | Ok(value) => Some(value),
    | Err(payload) if payload.is::<Unwinding>() => None,
    | Err(payload) => panic::resume_unwind(payload),
  }
}

/// Runs `call`, and returns `None` when the cell refuses it with one of
/// `refusals`.
fn unless_refused<R>(refusals: &[&str], call: impl FnOnce() -> R) -> Option<R> {
  match panic::catch_unwind(AssertUnwindSafe(call)) {
    | Ok(value) => Some(value),
    | Err(payload) if payload.downcast_ref::<&str>().is_some_and(|text| refusals.contains(text)) => None,
    | Err(payload) => panic::resume_unwind(payload),
  }
}

const READ_REFUSED: &str = "re-entrant read from inside a mutable borrow of the same cell";
const WRITE_REFUSED: &str = "re-entrant use from inside a borrow of the same cell";
const SUSPEND_REFUSED: &str = "cannot suspend a re-entrant cell while a borrow is still active";

/// The life of one thread: it makes the calls that it is told to make.
fn play(cell: &ReentrantCell<()>, stage: &Stage) {
  // The first level of the thread, to borrow from: it never drops, so it takes
  // and gives back nothing. The model lets the thread borrow only while it holds
  // a level, and keeps its first one while a borrow lives.
  let first =
    ManuallyDrop::new(Entered { cell, context: StagedHost::proven(), on_this_thread: PhantomData::<*const ()> });
  let mut readers: Vec<BorrowedRef<'_, ()>> = Vec::new();
  let mut writer: Option<Borrowed<'_, ()>> = None;
  let mut levels: Vec<Entered<'_, ()>> = Vec::new();
  let mut suspended: Option<Suspended<'_, ()>> = None;
  while let Some(order) = stage.stop(At::Out) {
    match order {
      | Order::Enter { within } => {
        let entered = unless_it_unwinds(|| if within { cell.enter_within(LIMIT) } else { Some(cell.enter()) });
        stage.answer.set(match entered {
          | Some(Some(level)) => {
            levels.push(level);
            "entered"
          },
          | Some(None) => "gave up",
          | None => "broke off",
        });
      },
      | Order::Leave => {
        let level = levels.pop();
        stage.levels.set(levels.len());
        drop(level);
      },
      | Order::Unwind => {
        let held = mem::take(&mut levels);
        let borrows = (mem::take(&mut readers), writer.take());
        stage.levels.set(0);
        unless_it_unwinds(move || {
          let _held = held;
          // The borrows drop before the levels, as they do in a call.
          let _borrows = borrows;
          panic::resume_unwind(Box::new(Unwinding));
        });
      },
      | Order::Suspend => {
        let level = levels.pop().expect("the thread holds a level");
        // Where the call stops, it has given every level back.
        stage.levels.set(0);
        stage.suspended.set(levels.len() + 1);
        suspended = unless_refused(&[SUSPEND_REFUSED], || level.suspend());
        if suspended.is_none() {
          stage.answer.set("suspend refused");
        }
      },
      | Order::Resume => {
        levels.extend(suspended.take().map(Suspended::resume));
        stage.answer.set("entered");
      },
      | Order::BorrowShared => {
        let borrow = unless_refused(&[READ_REFUSED], || first.borrow_ref());
        stage.answer.set(if borrow.is_some() { "borrowed" } else { "borrow refused" });
        readers.extend(borrow);
      },
      | Order::BorrowExclusive => {
        let borrow = unless_refused(&[WRITE_REFUSED], || first.borrow());
        stage.answer.set(if borrow.is_some() { "borrowed" } else { "borrow refused" });
        writer = borrow.or(writer);
      },
      | Order::ReturnShared => drop(readers.pop()),
      | Order::ReturnExclusive => writer = None,
      | Order::GoOn { .. } | Order::BreakOff => panic!("the thread is not inside a call"),
    }
    stage.suspended.set(suspended.as_ref().map_or(0, |suspended| suspended.levels));
    stage.levels.set(if suspended.is_some() { 0 } else { levels.len() });
  }
  // The borrows end before the levels do.
  drop((readers, writer));
  // This takes the enclosing levels back, before `levels` gives them back.
  drop(suspended);
}

struct Worker {
  orders: Sender<Order>,
  tells: Receiver<Told>,
  context: Option<usize>,
  told: Told,
  bed: Bed,
}

impl Worker {
  // The thread is left behind, not joined: without orders it ends by itself. The
  // host gives it the name `forged`, or else the number of its own proof.
  fn spawn(cell: Arc<ReentrantCell<()>>, has_proof: bool, forged: Option<usize>) -> Self {
    let (orders, order_rx) = mpsc::channel();
    let (told, tells) = mpsc::channel();
    let (name, names) = mpsc::channel();
    thread::spawn(move || {
      if !has_proof {
        go_unproven();
      }
      NAME.set(forged.or_else(StagedHost::proven).expect("the first thread has a proof"));
      match name.send(StagedHost::proven()) {
        | Ok(()) | Err(_) => {},
      }
      let stage = Rc::new(Stage {
        told,
        orders: order_rx,
        clock: Cell::new(Duration::ZERO),
        levels: Cell::new(0),
        suspended: Cell::new(0),
        answer: Cell::new(""),
      });
      STAGE.set(Some(Rc::clone(&stage)));
      stage_waits(stage.clone());
      play(&cell, &stage);
    });
    let context = names.recv_timeout(dilated(PATIENCE)).expect("the thread says its name");
    let told = tells.recv_timeout(dilated(PATIENCE)).expect("the thread waits for its first order");
    Self { orders, tells, context, told, bed: Bed::default() }
  }
}

fn mismatch(message: String) -> io::Error {
  io::Error::other(message)
}

// How often a replay took the steps that the lock is for. The traces are
// random, so the replay counts only when it took them.
#[derive(Default)]
struct Reached {
  waits_ended_by_a_raise: AtomicUsize,
  looks_without_a_raise: AtomicUsize,
  waits_given_up: AtomicUsize,
  late_raises: AtomicUsize,
  raises_passed_on: AtomicUsize,
  raises_by_an_unwinding_holder: AtomicUsize,
  locks_taken_back_twice: AtomicUsize,
  readers_together: AtomicUsize,
  reads_refused: AtomicUsize,
  writes_refused: AtomicUsize,
  suspensions_refused: AtomicUsize,
  borrows_ended_by_an_unwind: AtomicUsize,
}

struct ReentrantLockDriver {
  reached: Arc<Reached>,
  cell: Arc<ReentrantCell<()>>,
  workers: BTreeMap<String, Worker>,
}

impl Default for ReentrantLockDriver {
  fn default() -> Self {
    let cell = Arc::new(ReentrantCell::on_host(&StagedHost, StdLockFactory.new_lock(), "ReentrantLock::cell", ()));
    let mut forged = None;
    let mut workers = BTreeMap::new();
    for (c, has_proof) in CONTEXTS {
      let worker = Worker::spawn(Arc::clone(&cell), has_proof, forged);
      forged = forged.or(worker.context);
      workers.insert(c.to_string(), worker);
    }
    Self { reached: Arc::new(Reached::default()), cell, workers }
  }
}

impl ReentrantLockDriver {
  /// Gives `c` its order and waits for its next stop.
  fn tell(&mut self, c: &str, order: Order) -> Result {
    let worker = self.workers.get_mut(c).ok_or_else(|| mismatch(format!("unknown context {c}")))?;
    worker.orders.send(order).map_err(|_| mismatch(format!("the thread of {c} is gone")))?;
    worker.told = worker.tells.recv_timeout(dilated(PATIENCE)).map_err(|error| match error {
      | RecvTimeoutError::Timeout => mismatch(format!("{c} did not come to a stop")),
      | RecvTimeoutError::Disconnected => mismatch(format!("the thread of {c} ended")),
    })?;
    if let At::Asleep(bed) = &worker.told.at {
      worker.bed = bed.clone();
    }
    Ok(())
  }

  fn go_on(&mut self, c: &str, time_is_over: bool) -> Result {
    self.tell(c, Order::GoOn { time_is_over })
  }

  fn told(&self, c: &str) -> Result<&Told> {
    Ok(self.workers.get(c).map(|worker| &worker.told).ok_or_else(|| mismatch(format!("unknown context {c}")))?)
  }

  /// The place of each context in line, by the signals that the cell keeps. A
  /// signal in line that nobody sleeps on shows up as one of `LATE`.
  fn places(&self) -> BTreeMap<String, usize> {
    let line: Vec<usize> = self
      .cell
      .holder
      .with(|holder| holder.waiting.iter().map(|signal| Arc::as_ptr(signal).cast::<()>() as usize).collect());
    let mut places: BTreeMap<String, usize> = self.workers.keys().map(|c| (c.clone(), 0)).collect();
    places.extend(line.into_iter().zip(1..).map(|(address, place)| (self.sleeper(address), place)));
    places
  }

  fn sleeper(&self, address: usize) -> String {
    self
      .workers
      .iter()
      .find(|(_, worker)| matches!(&worker.told.at, At::Asleep(bed) if bed.address == address))
      .map_or_else(|| LATE.to_string(), |(c, _)| c.clone())
  }

  fn count(&self, counter: fn(&Reached) -> &AtomicUsize, reached: bool) {
    counter(&self.reached).fetch_add(usize::from(reached), Ordering::Relaxed);
  }

  /// How many shared borrows live, and whether an exclusive one does.
  fn borrows(&self) -> (usize, bool) {
    let borrows = self.cell.borrows.load(Ordering::SeqCst);
    (usize::try_from(borrows).unwrap_or(0), borrows < 0)
  }

  /// Counts what the step that `c` just made was good for.
  fn count_step(&self, action: &str, c: &str) -> Result {
    let told = self.told(c)?;
    let is_raising = matches!(told.at, At::Raising(_));
    let entered = matches!(told.at, At::Out) && told.answer == "entered";
    self.count(|reached| &reached.waits_ended_by_a_raise, action == "wake" && entered);
    self.count(|reached| &reached.looks_without_a_raise, action == "lookUnasked" && entered);
    self.count(|reached| &reached.waits_given_up, action == "timeOut" && told.answer == "gave up");
    self.count(|reached| &reached.raises_passed_on, action == "breakOff" && is_raising);
    self.count(|reached| &reached.raises_by_an_unwinding_holder, action == "unwind" && is_raising);
    self.count(|reached| &reached.locks_taken_back_twice, action == "wake" && entered && told.levels == 2);
    self.count(|reached| &reached.readers_together, self.borrows().0 > 1);
    let is_refused = told.answer == "borrow refused";
    self.count(|reached| &reached.reads_refused, action == "borrowShared" && is_refused);
    self.count(|reached| &reached.writes_refused, action == "borrowExclusive" && is_refused);
    self.count(|reached| &reached.suspensions_refused, action == "suspend" && told.answer == "suspend refused");
    let late = |worker: &Worker| matches!(worker.told.at, At::Raising(address) if self.sleeper(address) == LATE);
    self.count(|reached| &reached.late_raises, self.workers.values().any(late));
    Ok(())
  }
}

impl State<ReentrantLockDriver> for ReentrantLockState {
  fn from_driver(driver: &ReentrantLockDriver) -> Result<Self> {
    let (context, depth) = driver.cell.holder.with(|holder| (holder.context, holder.depth));
    let holder = match context {
      | None => NOBODY.to_string(),
      // Two workers have no proof. The one that holds the lock knows that it does.
      | Some(context) => driver
        .workers
        .iter()
        .find(|(_, worker)| worker.context == context && (context.is_some() || worker.told.levels > 0))
        .map(|(c, _)| c.clone())
        .ok_or_else(|| mismatch(format!("the context {context:?} holds the lock")))?,
    };
    let of_each = |told: fn(&Told) -> usize| driver.workers.iter().map(|(c, w)| (c.clone(), told(&w.told))).collect();
    let place = driver.places();
    let (readers, writer) = driver.borrows();
    let is_raised = |(c, worker): &(&String, &Worker)| {
      place.get(*c).is_some_and(|place| *place > 0) && worker.bed.raised.load(Ordering::SeqCst)
    };
    Ok(Self {
      s: Lock {
        holder,
        depth,
        levels: of_each(|told| told.levels),
        suspended: of_each(|told| told.suspended),
        doing: driver.workers.iter().map(|(c, worker)| (c.clone(), doing(&worker.told.at).to_string())).collect(),
        raised: driver.workers.iter().filter(is_raised).map(|(c, _)| c.clone()).collect(),
        raising: driver
          .workers
          .iter()
          .map(|(c, worker)| match worker.told.at {
            | At::Raising(address) => (c.clone(), driver.sleeper(address)),
            | _ => (c.clone(), NOBODY.to_string()),
          })
          .collect(),
        answer: driver.workers.iter().map(|(c, worker)| (c.clone(), worker.told.answer.to_string())).collect(),
        place,
        readers,
        writer,
      },
    })
  }
}

fn doing(at: &At) -> &'static str {
  match at {
    | At::Out => "out",
    | At::Refused => "refused",
    | At::Asleep(_) => "asleep",
    | At::Raising(_) => "raising",
  }
}

impl ReplayDriver for ReentrantLockDriver {
  type State = ReentrantLockState;

  fn step(&mut self, step: &dyn StepView) -> Result {
    let action = step.action_taken();
    if action == "init" {
      let reached = Arc::clone(&self.reached);
      *self = Self { reached, ..Self::default() };
      return Ok(());
    }
    let c = pick_value::<String>(step, "c")?;
    let was_borrowed = self.borrows() != (0, false);
    match action {
      | "enter" => self.tell(&c, Order::Enter { within: pick_bool(step, "within")? })?,
      | "stand" => self.go_on(&c, pick_bool(step, "timeIsOver")?)?,
      | "wake" | "lookUnasked" | "raise" => self.go_on(&c, false)?,
      | "timeOut" => self.go_on(&c, true)?,
      | "breakOff" => self.tell(&c, Order::BreakOff)?,
      | "leave" => self.tell(&c, Order::Leave)?,
      | "unwind" => self.tell(&c, Order::Unwind)?,
      | "suspend" => self.tell(&c, Order::Suspend)?,
      | "resume" => self.tell(&c, Order::Resume)?,
      | "borrowShared" => self.tell(&c, Order::BorrowShared)?,
      | "borrowExclusive" => self.tell(&c, Order::BorrowExclusive)?,
      | "returnShared" => self.tell(&c, Order::ReturnShared)?,
      | "returnExclusive" => self.tell(&c, Order::ReturnExclusive)?,
      | action => return Err(mismatch(format!("unexpected action `{action}`")).into()),
    }
    self.count(|reached| &reached.borrows_ended_by_an_unwind, action == "unwind" && was_borrowed);
    self.count_step(action, &c)
  }

  fn observe_state(&self) -> Result<Self::State> {
    State::from_driver(self)
  }
}

impl Driver for ReentrantLockDriver {
  type State = ReentrantLockState;

  fn step(&mut self, step: &Step) -> Result {
    ReplayDriver::step(self, step)
  }
}

fn matches_the_model(replay: impl FnOnce(ReentrantLockDriver) -> Result) {
  let driver = ReentrantLockDriver::default();
  let reached = Arc::clone(&driver.reached);
  replay(driver).unwrap_or_else(|error| panic!("{error:#}"));
  for (step, count) in [
    ("took the lock after a raise", &reached.waits_ended_by_a_raise),
    ("took the lock at a look that nobody asked for", &reached.looks_without_a_raise),
    ("gave up at the end of its limit", &reached.waits_given_up),
    ("raised a context that had left the line", &reached.late_raises),
    ("passed a raise on from a wait that unwound", &reached.raises_passed_on),
    ("raised the first in line from a holder that unwound", &reached.raises_by_an_unwinding_holder),
    ("took the lock back at two levels", &reached.locks_taken_back_twice),
    ("had two shared borrows at a time", &reached.readers_together),
    ("was refused a shared borrow beside an exclusive one", &reached.reads_refused),
    ("was refused an exclusive borrow beside another one", &reached.writes_refused),
    ("was refused a suspension beside a borrow", &reached.suspensions_refused),
    ("ended a borrow with an unwind", &reached.borrows_ended_by_an_unwind),
  ] {
    assert!(count.load(Ordering::Relaxed) > 0, "no trace {step}");
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn reentrant_lock_mbt() {
  matches_the_model(|driver| replay_mbt("reentrant_lock_mbt", SPEC, None, &resolve_seed(SEED), SAMPLES, STEPS, driver));
}

#[test]
fn reentrant_lock_matches_cached_walks() {
  let bounds = (SEED, SAMPLES, STEPS);
  matches_the_model(|driver| replay_mbt_in(ReplayMode::Cache, "reentrant_lock_mbt", SPEC, None, bounds, driver));
}

type Mutant = TraceMutant<'static, ReentrantLockState>;

// Negative controls: each mutant is a lock that breaks one of its promises,
// and the real cell rejects its traces at the first state that differs.
fn mutants() -> [Mutant; 15] {
  [
    // Whoever frees the lock raises nobody.
    Mutant {
      name: "leave-without-a-raise",
      from: "val first = if (st.holder == NOBODY) firstInLine(st) else NOBODY",
      to: "val first = NOBODY",
      differs: |model, rust| model.s.doing != rust.s.doing,
    },
    // A context whose time is over goes away without a look at the lock,
    // which may be free by then.
    Mutant {
      name: "give-up-without-a-look",
      from: "    if (letsIn(st, c)) entered(st, c)\n    else if (timeIsOver) goneAway(st, c)\n",
      to: "    if (timeIsOver) goneAway(st, c)\n    else if (letsIn(st, c)) entered(st, c)\n",
      differs: |model, rust| model.s.answer != rust.s.answer,
    },
    // A context whose time is over goes away, and stays in line.
    Mutant {
      name: "give-up-in-line",
      from: "    else if (timeIsOver) goneAway(st, c)\n",
      to: "    else if (timeIsOver) { ...goneAway(st, c), place: st.place }\n",
      differs: |model, rust| model.s.place != rust.s.place,
    },
    // A context whose time is over takes the lock that is free by then, and
    // tells that it gave up.
    Mutant {
      name: "give-up-with-the-lock",
      from: "    if (letsIn(st, c)) entered(st, c)\n    else if (timeIsOver) goneAway(st, c)\n",
      to: "    if (letsIn(st, c)) { ...entered(st, c), answer: st.answer.set(c, if (timeIsOver) \"gave up\" else \"entered\") }\n    else if (timeIsOver) goneAway(st, c)\n",
      differs: |model, rust| model.s.answer != rust.s.answer,
    },
    // The holder is taken for another context when it comes again.
    Mutant {
      name: "enter-again-as-another",
      from: "st.holder == NOBODY or (st.holder == c and not(UNNAMED.contains(c)))",
      to: "st.holder == NOBODY",
      differs: |model, rust| model.s.doing != rust.s.doing,
    },
    // A context without a name is taken for the holder that has none either.
    Mutant {
      name: "take-one-unnamed-for-another",
      from: "(st.holder == c and not(UNNAMED.contains(c)))",
      to: "(if (UNNAMED.contains(c)) UNNAMED.contains(st.holder) else st.holder == c)",
      differs: |model, rust| model.s.levels != rust.s.levels,
    },
    // The lock takes the host's word for who calls, and the host gives every
    // context the same name (#3866).
    Mutant {
      name: "trust-the-name",
      from: "st.holder == NOBODY or (st.holder == c and not(UNNAMED.contains(c)))",
      to: "true",
      differs: |model, rust| model.s.depth > rust.s.depth && model.s.holder != rust.s.holder,
    },
    // The first look and the place in line are two sections, and the holder
    // leaves between them.
    Mutant {
      name: "stand-without-a-look",
      from: "s' = looked(s, c, timeIsOver),",
      to: "s' = { ...s, place: s.place.set(c, lineLength(s) + 1), doing: s.doing.set(c, \"asleep\") },",
      differs: |model, rust| model.s.place != rust.s.place,
    },
    // The first level that the holder gives back frees the lock.
    Mutant {
      name: "leave-frees-every-level",
      from: "holder: if (st.depth == levels) NOBODY else st.holder,",
      to: "holder: NOBODY,",
      differs: |model, rust| model.s.holder != rust.s.holder,
    },
    // A wait that unwinds keeps the raise that it got.
    Mutant {
      name: "break-off-without-a-raise",
      from: "s' = passedOn({ ...steppedOut(s, c), answer: s.answer.set(c, \"broke off\") }, c),",
      to: "s' = { ...steppedOut(s, c), doing: s.doing.set(c, \"out\"), answer: s.answer.set(c, \"broke off\") },",
      differs: |model, rust| model.s.doing != rust.s.doing,
    },
    // A reader gets in beside the writer.
    Mutant {
      name: "read-beside-a-writer",
      from: "if (st.writer) answered(st, c, \"borrow refused\")",
      to: "if (false) st",
      differs: |model, rust| (model.s.readers, rust.s.readers) == (1, 0) && rust.s.writer,
    },
    // A writer gets in beside the readers.
    Mutant {
      name: "write-beside-a-reader",
      from: "if (st.writer or st.readers > 0) answered(st, c, \"borrow refused\")",
      to: "if (st.writer) answered(st, c, \"borrow refused\")",
      differs: |model, rust| model.s.writer && !rust.s.writer && rust.s.readers > 0,
    },
    // The first reader that returns its borrow ends those of the others.
    Mutant {
      name: "return-ends-every-reader",
      from: "readers: s.readers - 1",
      to: "readers: 0",
      differs: |model, rust| (model.s.readers, rust.s.readers) == (0, 1),
    },
    // The holder frees the lock while a borrow lives.
    Mutant {
      name: "suspend-beside-a-borrow",
      from: "if (isBorrowed(st)) answered(givenBack(st, c, 1), c, \"suspend refused\")",
      to: "if (false) st",
      differs: |model, rust| model.s.holder == NOBODY && rust.s.holder != NOBODY && model.s.suspended != rust.s.suspended,
    },
    // A holder that unwinds leaves its borrows behind.
    Mutant {
      name: "unwind-keeps-the-borrows",
      from: "s' = passedOn({ ...givenBack(s, c, s.levels.get(c)), readers: 0, writer: false }, c),",
      to: "s' = passedOn(givenBack(s, c, s.levels.get(c)), c),",
      differs: |model, rust| {
        (model.s.readers > 0 || model.s.writer) && (rust.s.readers, rust.s.writer) == (0, false)
      },
    },
  ]
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn reentrant_lock_mbt_rejects_each_mutant() {
  let bounds = (SEED, SAMPLES, STEPS);
  assert_rejects_mutants("reentrant_lock_mbt", SPEC, None, bounds, &mutants(), ReentrantLockDriver::default);
}

#[test]
fn reentrant_lock_rejects_each_cached_mutant() {
  let bounds = (SEED, SAMPLES, STEPS);
  assert_rejects_cached_mutants("reentrant_lock_mbt", SPEC, None, bounds, &mutants(), ReentrantLockDriver::default);
}
