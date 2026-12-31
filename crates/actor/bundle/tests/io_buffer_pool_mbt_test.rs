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

//! Replays `io_buffer_pool_contract.qnt` on a real `BufferPool` and its leases.
//!
//! The global allocator of this binary counts the buffers of the pool, so the replay sees each allocation
//! and each free, and whether the pool held its lock then. An allocation is refused for real: no allocator
//! has a buffer of `usize::MAX` bytes.

mod support {
  mod replay_trail;
  pub(super) use replay_trail::{differences_after, Compared, Differences, Fields, Trail};
}

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::rc::Rc;
use std::thread::LocalKey;

use fraktor_actor as _;
use fraktor_actor_kernel::kernel::io::{BufferLease, BufferPool};
use fraktor_actor_kernel::kernel::sync::SpinLockFactory;
use fraktor_actor_port::sync::{LockFactory, RawLock};
use fraktor_testkit_itf::replay::{ItfRunner, ReplayConfig, ReplayDriver, ReplayMode, StepView};
use quint_connect::{
  runner::{run_test, Config, RunConfig},
  Config as DriverConfig, Driver, Result as ReplayResult, State, Step,
};
use serde::Deserialize;

use support::{differences_after, Compared, Differences, Fields, Trail};

const SPEC: &str = "../kernel/specs/interface/io_buffer_pool_contract.qnt";
const MODEL: &str = "io_buffer_pool_contract";
/// The number of walks, and the steps of each.
const WALKS: (usize, usize) = (40, 20);
/// A size that nothing else in this binary allocates.
const BUFFER_SIZE: usize = 4_099;

thread_local! {
  /// The buffers that this thread has allocated and freed.
  static ALLOCATED: Cell<usize> = const { Cell::new(0) };
  static FREED: Cell<usize> = const { Cell::new(0) };
  /// The locks of the pool that this thread holds.
  static LOCKS_HELD: Cell<usize> = const { Cell::new(0) };
  /// The buffers that were allocated or freed under a lock of the pool.
  static UNDER_LOCK: Cell<usize> = const { Cell::new(0) };
}

struct BufferCounter;

impl BufferCounter {
  fn count(layout: Layout, counter: &'static LocalKey<Cell<usize>>) {
    if layout.size() == BUFFER_SIZE {
      counter.set(counter.get() + 1);
      if LOCKS_HELD.get() > 0 {
        UNDER_LOCK.set(UNDER_LOCK.get() + 1);
      }
    }
  }
}

// SAFETY: every call is forwarded to the system allocator unchanged. The default `alloc_zeroed` and
// `realloc` call `alloc` and `dealloc`, so they are counted too.
unsafe impl GlobalAlloc for BufferCounter {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    Self::count(layout, &ALLOCATED);
    // SAFETY: the caller's layout is passed on as given.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
    Self::count(layout, &FREED);
    // SAFETY: the pointer came from `alloc` above with the same layout.
    unsafe { System.dealloc(pointer, layout) }
  }
}

#[global_allocator]
static GLOBAL: BufferCounter = BufferCounter;

/// Locks that tell the allocator when they are held.
struct WatchedLocks;

struct WatchedLock(Box<dyn RawLock>);

impl LockFactory for WatchedLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(WatchedLock(SpinLockFactory.new_lock()))
  }
}

fn watched(section: &mut dyn FnMut()) {
  LOCKS_HELD.set(LOCKS_HELD.get() + 1);
  section();
  LOCKS_HELD.set(LOCKS_HELD.get() - 1);
}

// SAFETY: the inner lock runs each section, and this one only counts around it.
unsafe impl RawLock for WatchedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    self.0.lock(&mut || watched(section));
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    self.0.try_lock(&mut || watched(section))
  }
}

#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq)]
#[serde(tag = "tag", content = "value")]
enum Outcome {
  NoCall,
  Reused(usize),
  Allocated(usize),
  AllocationRefused,
  Cached(usize),
  Dropped(usize),
  Emptied(usize),
}

#[derive(Debug, Deserialize)]
struct Pool {
  allocated: usize,
  idle: Vec<usize>,
  held: BTreeSet<usize>,
  freed: BTreeSet<usize>,
  outcome: Outcome,
}

#[derive(Debug, Deserialize)]
struct Modelled {
  state: Pool,
}

/// What a caller of the pool and the allocator see.
#[derive(Debug, Deserialize)]
#[serde(from = "Modelled")]
struct Observed {
  outcome: Outcome,
  allocated: usize,
  idle: usize,
  checked_out: usize,
  freed: usize,
}

impl From<Modelled> for Observed {
  fn from(Modelled { state }: Modelled) -> Self {
    Self {
      outcome: state.outcome,
      allocated: state.allocated,
      idle: state.idle.len(),
      checked_out: state.held.len(),
      freed: state.freed.len(),
    }
  }
}

impl Fields for Observed {
  fn fields(&self) -> Vec<(&'static str, String)> {
    vec![
      ("outcome", format!("{:?}", self.outcome)),
      ("allocated", self.allocated.to_string()),
      ("idle", self.idle.to_string()),
      ("checkedOut", self.checked_out.to_string()),
      ("freed", self.freed.to_string()),
    ]
  }
}

/// The actions of the model that the walks took.
type Taken = BTreeSet<String>;

struct RealPool {
  pool: BufferPool,
  leases: BTreeMap<usize, BufferLease>,
  numbers: BTreeMap<*const u8, usize>,
  allocated_before: usize,
  freed_before: usize,
  outcome: Outcome,
  trail: Rc<RefCell<Trail>>,
  taken: Rc<RefCell<Taken>>,
}

impl RealPool {
  fn new(limit: usize, allocates: bool, trail: &Rc<RefCell<Trail>>, taken: &Rc<RefCell<Taken>>) -> Self {
    let size = if allocates { BUFFER_SIZE } else { usize::MAX };
    Self {
      pool: BufferPool::new(size, limit, &WatchedLocks),
      leases: BTreeMap::new(),
      numbers: BTreeMap::new(),
      allocated_before: ALLOCATED.get(),
      freed_before: FREED.get(),
      outcome: Outcome::NoCall,
      trail: Rc::clone(trail),
      taken: Rc::clone(taken),
    }
  }

  fn allocated(&self) -> usize {
    ALLOCATED.get() - self.allocated_before
  }

  fn freed(&self) -> usize {
    FREED.get() - self.freed_before
  }

  /// A buffer is known by its address, and has the number of its allocation.
  fn acquire(&mut self) {
    let before = self.allocated();
    let Ok(lease) = self.pool.acquire() else {
      self.outcome = Outcome::AllocationRefused;
      return;
    };
    let number = if self.allocated() > before {
      self.numbers.insert(lease.as_ptr(), before + 1);
      self.outcome = Outcome::Allocated(before + 1);
      before + 1
    } else {
      let number = self.numbers[&lease.as_ptr()];
      self.outcome = Outcome::Reused(number);
      number
    };
    self.leases.insert(number, lease);
  }

  fn end_lease(&mut self, number: usize, end: fn(BufferLease)) {
    let before = self.freed();
    end(self.leases.remove(&number).expect("the model has this buffer out"));
    self.outcome = if self.freed() > before { Outcome::Dropped(number) } else { Outcome::Cached(number) };
  }

  fn shutdown(&mut self) {
    let before = self.freed();
    self.pool.shutdown();
    self.outcome = Outcome::Emptied(self.freed() - before);
  }
}

fn pick<T: for<'a> Deserialize<'a>>(step: &dyn StepView, name: &str) -> ReplayResult<T> {
  let picked = step.nondet_pick(name).ok_or_else(|| io::Error::other(format!("the step picks no `{name}`")))?;
  Ok(T::deserialize(picked.clone())?)
}

impl ReplayDriver for RealPool {
  type State = Compared<Observed>;

  fn config() -> ReplayConfig {
    ReplayConfig::from(DriverConfig::default())
  }

  fn step(&mut self, step: &dyn StepView) -> ReplayResult {
    let action = step.action_taken();
    if !self.trail.borrow_mut().begin(action) {
      return Ok(());
    }
    self.taken.borrow_mut().insert(action.to_owned());
    match action {
      | "init" => {
        // The buffers of the last walk are freed before the new counts begin.
        self.leases.clear();
        self.pool.shutdown();
        *self = Self::new(pick(step, "limit")?, pick(step, "allocates")?, &self.trail, &self.taken);
      },
      | "acquire" | "mutantFailureKeepsLease" | "mutantReuseOldest" => self.acquire(),
      | "release" | "mutantCacheWhenFull" | "mutantCacheAfterShutdown" => {
        self.end_lease(pick(step, "buffer")?, BufferLease::release);
      },
      | "dropLease" => self.end_lease(pick(step, "buffer")?, drop),
      | "shutdown" => self.shutdown(),
      | other => return Err(io::Error::other(format!("unexpected action `{other}`")).into()),
    }
    Ok(())
  }

  fn observe_state(&self) -> ReplayResult<Self::State> {
    let observed = Observed {
      outcome: self.outcome,
      allocated: self.allocated(),
      idle: self.pool.idle(),
      checked_out: usize::try_from(self.pool.checked_out())?,
      freed: self.freed(),
    };
    Ok(Compared::observed(observed, &self.trail))
  }
}

impl State<RealPool> for Compared<Observed> {
  fn from_driver(driver: &RealPool) -> ReplayResult<Self> {
    driver.observe_state()
  }
}

impl Driver for RealPool {
  type State = Compared<Observed>;

  fn config() -> DriverConfig {
    <Self as ReplayDriver>::config().into()
  }

  fn step(&mut self, step: &Step) -> ReplayResult {
    ReplayDriver::step(self, step)
  }
}

/// Replays the walks of `step`. Returns the actions taken, and where the pool leaves the model.
fn replay(step: &str, mode: ReplayMode) -> (Taken, Differences) {
  let trail = Rc::<RefCell<Trail>>::default();
  let taken = Rc::<RefCell<Taken>>::default();
  let driver = RealPool::new(0, true, &trail, &taken);
  let (samples, steps) = WALKS;
  let config = Config {
    test_name: format!("{MODEL}::{step}"),
    gen_config: RunConfig {
      spec: SPEC.to_string(),
      main: Some(MODEL.to_string()),
      init: None,
      step: Some(step.to_string()),
      max_samples: Some(samples),
      max_steps: Some(steps),
      seed: "0x1756".to_string(),
    },
  };
  if mode == ReplayMode::Cache {
    ItfRunner::replay_config(env!("CARGO_MANIFEST_DIR"), &config, driver)
  } else {
    run_test(driver, config)
  }
  .unwrap_or_else(|error| panic!("{step} stopped the replay: {error:#}"));
  let (steps_taken, differences) = trail.borrow().outcome();
  assert_eq!(steps_taken, samples * (steps + 1), "{step}: every step of every walk is replayed");
  (taken.take(), differences)
}

fn assert_matches_the_model(mode: ReplayMode) {
  let (taken, differences) = replay("step", mode);
  assert!(differences.is_empty(), "the pool left the model: {differences:#?}");
  assert_eq!(
    taken,
    ["init", "acquire", "release", "dropLease", "shutdown"].map(str::to_owned).into(),
    "each action is taken"
  );
  assert_eq!(UNDER_LOCK.get(), 0, "no buffer is allocated or freed under the lock of the pool");
}

/// The ways in which a walk may leave a broken model. Each is every field that differs then, with its
/// value in the model and its value in the system.
type Ways<'a> = &'a [&'a [(&'static str, &'a str, &'a str)]];

/// The pool leaves each broken model at the broken step and nowhere else. The first value is the one of
/// the model.
fn assert_rejects_each_broken_model(mode: ReplayMode) {
  let broken: [(&str, &str, Ways<'_>); 4] = [
    (
      "mutantStepCacheWhenFull",
      "mutantCacheWhenFull",
      &[
        &[("freed", "0", "1"), ("idle", "1", "0"), ("outcome", "Cached(1)", "Dropped(1)")],
        &[("freed", "0", "1"), ("idle", "2", "1"), ("outcome", "Cached(1)", "Dropped(1)")],
        &[("freed", "0", "1"), ("idle", "2", "1"), ("outcome", "Cached(2)", "Dropped(2)")],
        &[("freed", "0", "1"), ("idle", "3", "2"), ("outcome", "Cached(3)", "Dropped(3)")],
        &[("freed", "1", "2"), ("idle", "1", "0"), ("outcome", "Cached(2)", "Dropped(2)")],
        &[("freed", "1", "2"), ("idle", "2", "1"), ("outcome", "Cached(3)", "Dropped(3)")],
        &[("freed", "3", "4"), ("idle", "1", "0"), ("outcome", "Cached(4)", "Dropped(4)")],
      ],
    ),
    (
      "mutantStepCacheAfterShutdown",
      "mutantCacheAfterShutdown",
      &[
        &[("freed", "0", "1"), ("idle", "1", "0"), ("outcome", "Cached(1)", "Dropped(1)")],
        &[("freed", "0", "1"), ("idle", "1", "0"), ("outcome", "Cached(2)", "Dropped(2)")],
        &[("freed", "1", "2"), ("idle", "1", "0"), ("outcome", "Cached(2)", "Dropped(2)")],
        &[("freed", "2", "3"), ("idle", "1", "0"), ("outcome", "Cached(3)", "Dropped(3)")],
      ],
    ),
    ("mutantStepFailureKeepsLease", "mutantFailureKeepsLease", &[&[("checkedOut", "1", "0")]]),
    (
      "mutantStepReuseOldest",
      "mutantReuseOldest",
      &[&[("outcome", "Reused(1)", "Reused(2)")], &[("outcome", "Reused(2)", "Reused(1)")]],
    ),
  ];
  for (step, mutant, found) in broken {
    let (_, differences) = replay(step, mode);
    let expected: Differences = found.iter().flat_map(|found| differences_after(mutant, found)).collect();
    assert_eq!(differences, expected, "{step}: where the pool leaves the model");
  }
}

fn mode_of_the_run() -> ReplayMode {
  ReplayMode::from_env().expect("valid FRAKTOR_MBT_MODE")
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn io_buffer_pool_matches_quint_spec() {
  assert_matches_the_model(mode_of_the_run());
}

#[test]
#[ignore = "requires quint CLI on PATH; run via quint job"]
fn io_buffer_pool_rejects_each_mutant() {
  assert_rejects_each_broken_model(mode_of_the_run());
}

#[test]
fn io_buffer_pool_matches_cached_walks() {
  assert_matches_the_model(ReplayMode::Cache);
}

#[test]
fn io_buffer_pool_rejects_each_cached_mutant() {
  assert_rejects_each_broken_model(ReplayMode::Cache);
}
