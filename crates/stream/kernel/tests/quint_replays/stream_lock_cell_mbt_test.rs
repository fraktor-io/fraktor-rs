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

//! Replays `specs/impl/stream_lock_cell_impl.qnt` on a real [`LockCell`].
//!
//! Each of the two callers is a thread, and the lock of the cell is the kernel's spin lock, which only notes how it is
//! called. A caller that waits is therefore inside `RawLock::lock` while the other one runs its section.

use std::{
  cell::{Cell, RefCell},
  collections::BTreeMap,
  panic::{self, AssertUnwindSafe},
  sync::{
    mpsc::{self, Receiver, Sender},
    Arc,
  },
  thread,
  time::Duration,
};

use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::{AcquireRefusal, LockFactory, RawLock};
use fraktor_stream_kernel::kernel::sync::LockCell;
use fraktor_testkit_itf::replay::{ReplayConfig, ReplayDriver, StepView};
use quint_connect::{Config, Driver, Result as QuintResult, State, Step};
use serde::{Deserialize, Serialize};

use crate::{
  mbt_support_test::{
    assert_rejects_cached_run_mutants, assert_rejects_run_mutants, pick, replay_cached_runs, replay_mbt,
  },
  system_materializer_guardian_mbt_test::dilated,
};

const SPEC: &str = "specs/impl/stream_lock_cell_impl.qnt";
const CACHE: &str = "stream_lock_cell_impl";
const CONTEXTS: [&str; 2] = ["A", "B"];

/// The runs of the spec, with their numbers of states.
const RUNS: &[(&str, usize)] = &[
  ("aFreeLockIsTakenAndReleasedTest", 5),
  ("aHeldLockIsWaitedForTest", 7),
  ("aFreeLockWithSectionsOnlyIsNotWaitedForTest", 5),
  ("aHeldLockWithSectionsOnlyIsWaitedForTest", 5),
  ("anUnwindReleasesTheLockTest", 7),
  ("anUnwindLetsTheWaitingCallerInTest", 6),
  ("anUnwindWithSectionsOnlyReleasesTheLockTest", 6),
];

/// Each run breaks one rule in its last step, where the real cell must leave it.
const MUTANTS: &[(&str, &str)] = &[
  ("mutantReturnKeepsTheLockTest", "step 2 Returns.isHeld: expected true, got false"),
  ("mutantUnwindKeepsTheLockTest", "step 2 Unwinds.isHeld: expected true, got false"),
  (
    "mutantUnwindStrandsTheWaitingCallerTest",
    "step 3 Unwinds.stage: expected {\"A\":{\"tag\":\"Unwound\"},\"B\":{\"tag\":\"Waiting\"}}, \
     got {\"A\":{\"tag\":\"Unwound\"},\"B\":{\"tag\":\"Inside\"}}",
  ),
  (
    "mutantFreeLockIsWaitedForTest",
    "step 1 Enters.way: expected {\"A\":{\"tag\":\"ByLockAfterTryAcquire\"},\"B\":{\"tag\":\"Unasked\"}}, \
     got {\"A\":{\"tag\":\"ByTryLock\"},\"B\":{\"tag\":\"Unasked\"}}",
  ),
  (
    "mutantTwoCallsAreNotUsedTest",
    "step 1 Enters.way: expected {\"A\":{\"tag\":\"ByTryLock\"},\"B\":{\"tag\":\"Unasked\"}}, \
     got {\"A\":{\"tag\":\"ByTryAcquire\"},\"B\":{\"tag\":\"Unasked\"}}",
  ),
  (
    "mutantHeldLockIsEnteredTest",
    "step 2 Waits.stage: expected {\"A\":{\"tag\":\"Inside\"},\"B\":{\"tag\":\"Inside\"}}, \
     got {\"A\":{\"tag\":\"Inside\"},\"B\":{\"tag\":\"Waiting\"}}",
  ),
  (
    "mutantHeldLockIsNotAskedTest",
    "step 2 Waits.way: expected {\"A\":{\"tag\":\"ByTryLock\"},\"B\":{\"tag\":\"ByLockAfterTryAcquire\"}}, \
     got {\"A\":{\"tag\":\"ByTryLock\"},\"B\":{\"tag\":\"ByLockAfterTryLock\"}}",
  ),
];

/// How long a caller that should wait for the lock is watched.
const WATCHED: Duration = Duration::from_millis(50);

/// How long the driver waits for a report that should come.
const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Offer {
  TwoCalls,
  SectionsOnly,
}

/// Where the last `with` of a caller is, or how it ended.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Stage {
  Idle,
  Waiting,
  Inside,
  Returned,
  Unwound,
}

/// The calls of the lock that the last `with` of a caller has made on its way in.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(tag = "tag")]
enum Way {
  Unasked,
  ByTryAcquire,
  ByTryLock,
  ByLockAfterTryAcquire,
  ByLockAfterTryLock,
}

#[derive(Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
  offer: Offer,
  is_held: bool,
  stage: BTreeMap<String, Stage>,
  way: BTreeMap<String, Way>,
}

enum Order {
  With,
  Return,
  Unwind,
}

/// The payload of the unwind that a step asks for. `resume_unwind` raises it without the panic hook.
struct Unwinding;

thread_local! {
  /// The way of this caller through its lock.
  static WAY: Cell<Way> = const { Cell::new(Way::Unasked) };
  /// Where this caller reports to the driver.
  static REPORTS: RefCell<Option<Sender<(Stage, Way)>>> = const { RefCell::new(None) };
}

/// Tells the driver where this caller is. A driver that has gone does not need to know.
fn report(stage: Stage) {
  REPORTS.with_borrow(|reports| {
    let reports = reports.as_ref().expect("a caller has a driver");
    match reports.send((stage, WAY.get())) {
      | Ok(()) | Err(_) => {},
    }
  });
}

/// The kernel's spin lock, which notes the calls that lead into it.
struct NotedLock(Arc<dyn RawLock>);

// SAFETY: every call goes to the spin lock, which keeps the contract.
unsafe impl RawLock for NotedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    WAY.set(if WAY.get() == Way::ByTryLock { Way::ByLockAfterTryLock } else { Way::ByLockAfterTryAcquire });
    report(Stage::Waiting);
    self.0.lock(section);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    WAY.set(Way::ByTryLock);
    self.0.try_lock(section)
  }

  fn try_acquire(&self) -> Result<(), AcquireRefusal> {
    WAY.set(Way::ByTryAcquire);
    self.0.try_acquire()
  }

  unsafe fn release(&self) {
    // SAFETY: the caller took the lock with `try_acquire`, which took the spin lock.
    unsafe { self.0.release() };
  }
}

/// A [`NotedLock`] that keeps the defaults of the port for the two calls.
struct SectionsOnlyLock(NotedLock);

// SAFETY: as for `NotedLock`.
unsafe impl RawLock for SectionsOnlyLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.0.lock(section);
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.0.try_lock(section)
  }
}

/// The section of a caller: it stays inside until the driver says how to end.
fn section(orders: &Receiver<Order>) {
  report(Stage::Inside);
  match orders.recv() {
    | Ok(Order::Unwind) => panic::resume_unwind(Box::new(Unwinding)),
    // A driver that has gone lets every section end.
    | Ok(Order::Return) | Err(_) => {},
    | Ok(Order::With) => panic!("a section does not call its own cell"),
  }
}

/// Calls `with` on `cell` for each order.
fn serve(cell: &LockCell<()>, orders: &Receiver<Order>) {
  while let Ok(Order::With) = orders.recv() {
    WAY.set(Way::Unasked);
    match panic::catch_unwind(AssertUnwindSafe(|| cell.with(|()| section(orders)))) {
      | Ok(()) => report(Stage::Returned),
      | Err(payload) if payload.is::<Unwinding>() => report(Stage::Unwound),
      | Err(payload) => panic::resume_unwind(payload),
    }
  }
}

/// A thread that calls the cell, and its last report.
struct Caller {
  orders: Sender<Order>,
  reports: Receiver<(Stage, Way)>,
  last: (Stage, Way),
}

impl Caller {
  /// The thread is not joined: it ends when its channel of orders closes.
  fn spawn(cell: Arc<LockCell<()>>) -> Self {
    let (orders, received) = mpsc::channel();
    let (reports_in, reports) = mpsc::channel();
    thread::spawn(move || {
      REPORTS.set(Some(reports_in));
      serve(&cell, &received);
    });
    Self { orders, reports, last: (Stage::Idle, Way::Unasked) }
  }

  fn order(&self, order: Order) {
    self.orders.send(order).expect("the caller takes orders");
  }

  /// Takes over the next report. Without one the caller is where it was, and the replay compares that.
  fn receive(&mut self, patience: Duration) {
    if let Ok(report) = self.reports.recv_timeout(dilated(patience)) {
      self.last = report;
    }
  }
}

/// A cell, the spin lock below it, and its two callers.
struct World {
  offer: Offer,
  raw: Arc<dyn RawLock>,
  callers: BTreeMap<String, Caller>,
}

impl World {
  fn new(offer: Offer) -> Self {
    let raw: Arc<dyn RawLock> = Arc::from(SpinLockFactory.new_lock());
    let noted = NotedLock(Arc::clone(&raw));
    let lock: Box<dyn RawLock> = match offer {
      | Offer::TwoCalls => Box::new(noted),
      | Offer::SectionsOnly => Box::new(SectionsOnlyLock(noted)),
    };
    let cell = Arc::new(LockCell::with_lock(lock, ()));
    let callers = CONTEXTS.map(|context| (context.to_owned(), Caller::spawn(Arc::clone(&cell)))).into();
    Self { offer, raw, callers }
  }

  fn caller(&mut self, context: &str) -> &mut Caller {
    self.callers.get_mut(context).expect("a caller of the model")
  }

  fn call(&mut self, context: &str) {
    let caller = self.caller(context);
    caller.order(Order::With);
    caller.receive(PATIENCE);
    if caller.last.0 == Stage::Waiting {
      // A cell that excludes nobody would let this caller in now.
      caller.receive(WATCHED);
    }
  }

  fn end(&mut self, context: &str, order: Order) {
    let caller = self.caller(context);
    caller.order(order);
    caller.receive(PATIENCE);
    for waiting in self.callers.values_mut().filter(|caller| caller.last.0 == Stage::Waiting) {
      waiting.receive(PATIENCE);
    }
  }

  /// Every caller stands still between two steps, so this look gets in nobody's way.
  fn is_held(&self) -> bool {
    !self.raw.try_lock(&mut || {})
  }
}

#[derive(Default)]
struct StreamLockCell(Option<World>);

impl ReplayDriver for StreamLockCell {
  type State = Observation;

  fn config() -> ReplayConfig {
    ReplayConfig { state: &["state"], nondet: &["lastAction"] }
  }

  fn step(&mut self, step: &dyn StepView) -> QuintResult {
    if step.action_taken() == "Init" {
      self.0 = Some(World::new(pick(step, "offer")));
      return Ok(());
    }
    let world = self.0.as_mut().expect("`Init` comes first");
    let context: String = pick(step, "context");
    match step.action_taken() {
      | "Enters" | "Waits" => world.call(&context),
      | "Returns" => world.end(&context, Order::Return),
      | "Unwinds" => world.end(&context, Order::Unwind),
      | other => panic!("unknown action {other}"),
    }
    Ok(())
  }

  fn observe_state(&self) -> QuintResult<Self::State> {
    let world = self.0.as_ref().expect("`Init` comes first");
    Ok(Observation {
      offer: world.offer,
      is_held: world.is_held(),
      stage: world.callers.iter().map(|(context, caller)| (context.clone(), caller.last.0)).collect(),
      way: world.callers.iter().map(|(context, caller)| (context.clone(), caller.last.1)).collect(),
    })
  }
}

impl Driver for StreamLockCell {
  type State = Observation;

  fn config() -> Config {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> QuintResult {
    ReplayDriver::step(self, step)
  }
}

impl State<StreamLockCell> for Observation {
  fn from_driver(driver: &StreamLockCell) -> QuintResult<Self> {
    driver.observe_state()
  }
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stream_lock_cell_follows_the_runs() {
  replay_mbt(SPEC, RUNS, StreamLockCell::default);
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn stream_lock_cell_rejects_each_mutant() {
  assert_rejects_run_mutants(SPEC, MUTANTS, StreamLockCell::default);
}

/// The same from the cached traces, which need no quint, so that a plain `cargo test` notices a divergence.
#[test]
fn stream_lock_cell_follows_the_cached_runs() {
  replay_cached_runs(CACHE, RUNS, StreamLockCell::default);
}

#[test]
fn stream_lock_cell_rejects_the_cached_mutants() {
  assert_rejects_cached_run_mutants(CACHE, MUTANTS, StreamLockCell::default);
}
