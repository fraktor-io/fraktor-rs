// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A reserved end waits for a task that a caller's drive has taken from the
//! run list (#2322).
//!
//! Two threads drive a system without an executor. Its locks come from a
//! factory of this file, which stops a thread at the first moment when it holds
//! none of them and has done what the test waits for ([`StopPoint`]). Another
//! thread can look at the system only at such a moment.

use super::*;
use crate::kernel::actor::actor_path::RootActorPath;
use crate::kernel::actor::setup::ActorSystemSetup;
use crate::kernel::actor::ActorContext;
use crate::kernel::dispatch::DispatcherPrerequisites;
use crate::kernel::tests::{CondvarSignal, StdLockFactory, UnwindCatcher};
use core::cell::{Cell, RefCell};
use fraktor_actor_kernel_domain::actor::Address;
use fraktor_actor_port::sync::RawLock;
use fraktor_actor_port::{WakeSignal, WakeSignalFactory};
use std::sync::mpsc::channel;

/// Where a thread stops once: at the first moment when it holds no lock of the
/// system and `due` holds. It runs `stop` there.
pub(super) struct StopPoint {
  due: Box<dyn Fn() -> bool>,
  stop: Box<dyn FnOnce()>,
}

impl StopPoint {
  /// Arms the stop of the calling thread, in place of the one it had.
  pub(super) fn arm(due: impl Fn() -> bool + 'static, stop: impl FnOnce() + 'static) {
    STOP.set(Some(Self { due: Box::new(due), stop: Box::new(stop) }));
  }

  /// Gives up the stop of the calling thread, if it has not come to it.
  pub(super) fn disarm() {
    drop(STOP.take());
  }
}

thread_local! {
  static STOP: RefCell<Option<StopPoint>> = const { RefCell::new(None) };
  /// The locks this thread holds, and the sections it has entered.
  static HELD: Cell<usize> = const { Cell::new(0) };
  static SECTIONS: Cell<usize> = const { Cell::new(0) };
}

struct WatchedLocks;

impl LockFactory for WatchedLocks {
  fn new_lock(&self) -> Box<dyn RawLock> {
    Box::new(WatchedLock(StdLockFactory.new_lock()))
  }
}

struct WatchedLock(Box<dyn RawLock>);

impl WatchedLock {
  fn enter() {
    HELD.set(HELD.get() + 1);
    SECTIONS.set(SECTIONS.get() + 1);
  }

  fn leave() {
    HELD.set(HELD.get() - 1);
    // The point is out of its slot while `due` runs, which takes locks too.
    let Some(point) = (HELD.get() == 0).then(|| STOP.take()).flatten() else {
      return;
    };
    if (point.due)() {
      (point.stop)();
    } else {
      STOP.set(Some(point));
    }
  }
}

// SAFETY: the inner lock keeps the contract. `enter` and `leave` run outside
// its section and never touch it.
unsafe impl RawLock for WatchedLock {
  fn lock(&self, section: &mut dyn FnMut()) {
    Self::enter();
    self.0.lock(section);
    Self::leave();
  }

  fn try_lock(&self, section: &mut dyn FnMut()) -> bool {
    Self::enter();
    let ran = self.0.try_lock(section);
    Self::leave();
    ran
  }
}

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

struct Counter(Arc<AtomicUsize>);

impl Actor for Counter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

/// A system without an executor, so its callers drive it by hand. Its locks
/// stop a thread at its [`StopPoint`].
pub(super) fn hand_driven_executor(name: &str) -> Arc<Executor> {
  let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignals)).with_lock_factory(Arc::new(WatchedLocks));
  let setup = ActorSystemSetup::empty().with_setup(prerequisites);
  let root = ActorPath::from_root(RootActorPath::new(Address::new("pekko", name)));
  let boundary = Arc::new(ChannelBoundary::new()) as Arc<dyn ShardBoundary>;
  let catcher: Arc<dyn FailureCatcher> = Arc::new(UnwindCatcher);
  let scheduler = SystemScheduler::new(&setup, &boundary, Some(Arc::clone(&catcher)));
  Arc::new_cyclic(|own| {
    let fatal = FatalErrorSettings::new(false);
    Executor::new_for_system(root, boundary, scheduler, Some(catcher), fatal, &setup, None, own.clone(), None)
  })
}

pub(super) fn end_has_started(executor: &Executor) -> bool {
  executor.is_terminated() || executor.inner.with(|s| s.lifecycle.end().is_some())
}

/// A system that its callers drive by hand, and what its actors received.
struct Bench {
  executor: Arc<Executor>,
  received: Arc<AtomicUsize>,
}

impl Bench {
  fn new(name: &str) -> Self {
    Self { executor: hand_driven_executor(name), received: Arc::new(AtomicUsize::new(0)) }
  }

  /// Starts an actor below `/user` that counts its messages.
  fn actor(&self) -> ActorRef {
    let received = Arc::clone(&self.received);
    let actor = self.executor.try_spawn_user(Props::new(move || Counter(Arc::clone(&received))), None).unwrap();
    self.executor.run_until_idle();
    actor
  }

  fn received(&self) -> usize {
    self.received.load(Ordering::SeqCst)
  }
}

/// A message waits for an actor, and the end is reserved. One thread takes the
/// message's task with `drive` and stops. Another thread then drives the
/// system and finds the list empty.
fn the_end_waits_for_the_task_taken_by(name: &str, drive: fn(&Executor)) {
  let bench = Bench::new(name);
  let actor = bench.actor();
  actor.tell("message", actor.no_sender());
  bench.executor.reserve_termination();

  let (reached, stopped) = channel();
  let (release, go_on) = channel();
  let first = {
    let executor = Arc::clone(&bench.executor);
    thread::spawn(move || {
      let list = Arc::clone(&executor);
      StopPoint::arm(
        move || list.manual.is_empty(),
        move || {
          reached.send(()).expect("the test waits for the stop");
          go_on.recv().expect("the test lets the thread go on");
        },
      );
      drive(&executor);
    })
  };
  stopped.recv().expect("the first thread takes the last task");
  bench.executor.run_until_idle();
  let started_early = end_has_started(&bench.executor);
  release.send(()).expect("the first thread is stopped");
  let first = first.join();

  assert!(!started_early, "the end waits for the task the first thread has taken");
  first.expect("the first thread runs its task");
  assert_eq!(bench.received(), 1, "the actor handles the message that was queued before the end");
  assert!(end_has_started(&bench.executor), "the end starts after the task");
}

#[test]
fn a_reserved_end_waits_for_a_task_that_run_until_idle_has_taken() {
  the_end_waits_for_the_task_taken_by("RunUntilIdle", |executor| executor.run_until_idle());
}

#[test]
fn a_reserved_end_waits_for_a_task_that_run_end_until_idle_has_taken() {
  the_end_waits_for_the_task_taken_by("RunEndUntilIdle", |executor| executor.run_end_until_idle());
}

#[test]
fn a_reserved_end_waits_for_a_task_that_run_one_has_taken() {
  the_end_waits_for_the_task_taken_by("RunOne", |executor| assert!(executor.run_one(), "the thread runs the message"));
}

/// The lock sections of one drive that runs one task for each of `actors`.
fn sections_of_a_drive_with(actors: usize) -> usize {
  let bench = Bench::new("DriveSections");
  let actors: Vec<_> = (0..actors).map(|_| bench.actor()).collect();
  for actor in &actors {
    actor.tell("message", actor.no_sender());
  }

  let before = SECTIONS.get();
  bench.executor.run_until_idle();
  let sections = SECTIONS.get() - before;

  assert_eq!(bench.received(), actors.len(), "the drive runs every task");
  sections
}

/// One driving thread pays nothing for the other one that is not there: a task
/// took 8 lock sections before the drive entered its run frame in the section
/// that takes it.
#[test]
fn a_task_of_a_single_driver_takes_no_more_lock_sections_than_before() {
  let per_task = sections_of_a_drive_with(2) - sections_of_a_drive_with(1);

  assert!(per_task <= 8, "{per_task} lock sections for a task");
}
