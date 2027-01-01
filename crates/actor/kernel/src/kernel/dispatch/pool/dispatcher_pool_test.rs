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

//! The table of a [`DispatcherPool`] holds only the executors that run (#1565).

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use core::time::Duration;

use fraktor_actor_port::sync::LockFactory;
use fraktor_actor_port::thread::NoThread;
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable,
};
use portable_atomic::{AtomicUsize, Ordering};

use super::{DispatcherPool, RejectionHandler};
use crate::kernel::actor::scheduler::WeakScheduler;
use crate::kernel::dispatch::pool::{LazyDispatcherExecutor, LazyDispatcherPrerequisites};
use crate::kernel::sync::{Arc, SpinLockFactory, Weak};

// Replays specs/dispatcher_pool_slots.qnt traces on the pool (#1565).
mod dispatcher_pool_slots_mbt_test;

use alloc::vec;
use alloc::vec::Vec;
use core::mem;
use std::panic;
use std::sync::Mutex;
use std::thread;

/// Hands out the one executor it was given, whatever is asked for.
struct Given(Arc<dyn DispatcherExecutor>);

impl DispatcherExecutorFactory for Given {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Given(Arc::clone(&self.0)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

impl DispatcherExecutor for Given {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.execute(task)
  }

  fn offer(&self, task: Runnable) -> Result<Option<Runnable>, ExecutionFailure> {
    self.0.offer(task)
  }

  fn is_at_full_throttle(&self) -> bool {
    self.0.is_at_full_throttle()
  }

  fn shutdown(&self) {
    self.0.shutdown();
  }
}

/// A dispatcher on `executor` with an inhabitant that never leaves.
fn dispatcher_on(executor: Arc<dyn DispatcherExecutor>) -> Arc<LazyDispatcherExecutor> {
  let prerequisites =
    LazyDispatcherPrerequisites { scheduler: WeakScheduler::wheel(Weak::new()), locks: &SpinLockFactory };
  let dispatcher = LazyDispatcherExecutor::new(
    String::from("given"),
    Arc::new(Given(executor)),
    Duration::from_secs(1),
    prerequisites,
  );
  dispatcher.attach();
  dispatcher
}

impl DispatcherPool {
  /// A pool of `executors` made once, whose slot `default_slot` runs the
  /// work that belongs to no mailbox. `rejected` hears of every task an
  /// executor refused twice, and gets the refusal that is reported.
  pub(crate) fn new(
    executors: Vec<Arc<dyn DispatcherExecutor>>,
    default_slot: Option<usize>,
    rejected: RejectionHandler,
    locks: &dyn LockFactory,
  ) -> Self {
    let dispatchers = executors.into_iter().map(dispatcher_on).collect();
    Self::with_dispatchers(dispatchers, default_slot, None, rejected, locks)
  }

  /// Adds a dispatcher on `executor` and returns its slot.
  pub(crate) fn add(&self, executor: Arc<dyn DispatcherExecutor>) -> usize {
    self.add_dispatcher(dispatcher_on(executor))
  }

  pub(crate) fn dispatcher_count(&self) -> usize {
    self.slots.with(|slots| slots.executors.len())
  }

  pub(crate) fn parked_slots(&self) -> Vec<usize> {
    self.parked_counts().into_iter().map(|(slot, _)| slot).collect()
  }
}

/// Counts the tickets it is handed without running them, and refuses them
/// after shutdown.
#[derive(Default)]
struct Counting {
  executed: AtomicUsize,
  shut_down: AtomicUsize,
}

impl DispatcherExecutor for Counting {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.shut_down.load(Ordering::Acquire) > 0 {
      return Err(RejectedExecution::new(task).into());
    }
    self.executed.fetch_add(1, Ordering::AcqRel);
    Ok(())
  }

  fn shutdown(&self) {
    self.shut_down.fetch_add(1, Ordering::AcqRel);
  }
}

fn pool() -> DispatcherPool {
  let default: Arc<dyn DispatcherExecutor> = Arc::new(Counting::default());
  DispatcherPool::new(vec![default], Some(0), Box::new(|_| {}), &SpinLockFactory)
}

#[test]
fn removed_pinned_executors_leave_the_table() {
  let pool = pool();
  for _ in 0..1_000 {
    let slot = pool.add(Arc::new(Counting::default()));
    pool.park(slot);
    pool.remove(slot);
  }
  assert_eq!(pool.dispatcher_count(), 1, "only the default executor stays");
  assert!(pool.slots.with(|slots| slots.parked.is_empty()), "the tickets of removed slots go with them");
  assert_eq!(pool.parked_total.load(Ordering::Acquire), 0);
  assert!(pool.parked_slots().is_empty());
}

#[test]
fn a_slot_is_never_given_to_a_second_executor() {
  let pool = pool();
  let first: Arc<Counting> = Arc::new(Counting::default());
  let slot = pool.add(first.clone());
  pool.remove(slot);
  assert_eq!(first.shut_down.load(Ordering::Acquire), 0, "the dispatcher shuts its executor down on its own");
  let second: Arc<Counting> = Arc::new(Counting::default());
  let next = pool.add(second.clone());
  assert_ne!(next, slot, "a new pinned actor gets a new slot");
  assert!(pool.dispatch(slot, Runnable::new(|| {})).is_err(), "a ticket for the removed slot reaches no executor");
  assert_eq!(second.executed.load(Ordering::Acquire), 0, "nor the executor added after it");
  assert!(pool.dispatch(next, Runnable::new(|| {})).is_ok());
  assert_eq!(second.executed.load(Ordering::Acquire), 1);
}

/// Refuses every task, and says how many it has refused.
#[derive(Default)]
struct Refusing {
  refused: AtomicUsize,
}

impl DispatcherExecutor for Refusing {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let refusal = self.refused.fetch_add(1, Ordering::AcqRel) + 1;
    Err(RejectedExecution::new(task).with_cause(refusal.to_string().into()).into())
  }

  fn shutdown(&self) {}
}

/// `Dispatcher.executeTask` logs the exception of its first attempt and throws the one of
/// the second (`Dispatcher.scala:103-118`).
#[test]
fn a_task_refused_twice_reports_the_first_refusal_and_comes_back_with_the_second() {
  let pool = pool();
  let slot = pool.add(Arc::new(Refusing::default()));
  let ran = Arc::new(AtomicUsize::new(0));
  let count = Arc::clone(&ran);

  let task = Runnable::new(move || {
    count.fetch_add(1, Ordering::AcqRel);
  });
  let dispatcher = pool.dispatcher(slot).expect("the slot stays");
  let mut reported = Vec::new();
  let refused = dispatcher.execute_reporting(task, |first| {
    reported.push(first.into_rejection().cause().map(ToString::to_string).unwrap_or_default())
  });

  let Err(ExecutionFailure::Rejected(refused)) = refused else { panic!("the executor does not refuse") };
  assert_eq!(reported, ["1"]);
  assert_eq!(refused.cause().map(ToString::to_string).as_deref(), Some("2"));
  refused.into_task().run();
  assert_eq!(ran.load(Ordering::Acquire), 1, "the task comes back too");
}

/// Keeps every task and gets no thread.
#[derive(Default)]
struct Keeping {
  handed: AtomicUsize,
  kept: Mutex<Vec<Runnable>>,
}

impl DispatcherExecutor for Keeping {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.handed.fetch_add(1, Ordering::AcqRel);
    self.kept.lock().unwrap().push(task);
    Err(NoThread::new("no thread is left".into()).into())
  }

  fn shutdown(&self) {}
}

/// `Dispatcher` catches only a rejection (`Dispatcher.scala:103-118, 146-171`). The
/// inhabitant of a task leaves when `execute` fails (`AbstractDispatcher.scala:213-217`),
/// and not again once the task runs.
#[test]
fn a_task_that_the_executor_keeps_is_not_handed_over_again() {
  let pool = pool();
  let executor = Arc::new(Keeping::default());
  let slot = pool.add(executor.clone());
  let ran = Arc::new(AtomicUsize::new(0));
  let counted = || {
    let count = Arc::clone(&ran);
    Runnable::new(move || {
      count.fetch_add(1, Ordering::AcqRel);
    })
  };

  assert!(matches!(pool.execute_on(slot, counted()), Err(ExecutionFailure::NoThread(_))));
  assert!(matches!(pool.dispatch(slot, counted()), Err(ExecutionFailure::NoThread(_))));

  assert_eq!(executor.handed.load(Ordering::Acquire), 2, "a kept task was handed over again");
  let dispatcher = pool.dispatcher(slot).expect("the slot stays");
  assert_eq!(dispatcher.inhabitants(), 1, "only the attached actor is left");
  let kept = mem::take(&mut *executor.kept.lock().unwrap());
  kept.into_iter().for_each(Runnable::run);
  assert_eq!(ran.load(Ordering::Acquire), 2, "a kept task was lost");
  assert_eq!(dispatcher.inhabitants(), 1, "the inhabitant of the kept task left twice");
}

#[test]
fn a_ticket_is_not_kept_for_a_removed_slot() {
  let pool = pool();
  let slot = pool.add(Arc::new(Counting::default()));
  pool.remove(slot);
  pool.park(slot);
  assert!(pool.parked_slots().is_empty());
  assert!(!pool.unpark(slot));
}

/// A ticket parked from a pinned actor's thread while the actor's executor
/// is removed on another thread is either removed with the slot or not kept:
/// no slot that left keeps a ticket, whatever the order of the two.
#[test]
fn a_ticket_parked_while_its_slot_is_removed_is_not_left_behind() {
  let pool = Arc::new(pool());
  for _ in 0..2_000 {
    let slot = pool.add(Arc::new(Counting::default()));
    let parking = Arc::clone(&pool);
    let parker = thread::spawn(move || {
      for _ in 0..8 {
        parking.park(slot);
      }
    });
    pool.remove(slot);
    parker.join().expect("the parking thread returns");
    assert!(pool.parked_slots().is_empty(), "slot {slot} left a ticket behind");
    assert_eq!(pool.parked_total.load(Ordering::Acquire), 0);
  }
}

/// C6 (#1224, #2197): `DispatcherPool::publish_once` suppresses nested reentry
/// on the same execution context while allowing independent concurrent reports
/// from other execution contexts.
#[test]
fn publish_once_suppresses_same_context_reentry_but_allows_other_context() {
  let pool = pool();
  let same_count = AtomicUsize::new(0);
  let other_count = AtomicUsize::new(0);
  let published = pool.publish_once(Some(11), || {
    same_count.fetch_add(1, Ordering::AcqRel);
    // Nested report on the same context must be suppressed, and the caller
    // learns that it has to report elsewhere (#2398).
    let nested = pool.publish_once(Some(11), || {
      same_count.fetch_add(1, Ordering::AcqRel);
    });
    assert!(!nested, "the nested report did not run");
    // Independent report on another context must still run.
    let other = pool.publish_once(Some(22), || {
      other_count.fetch_add(1, Ordering::AcqRel);
    });
    assert!(other, "the report of another context ran");
  });
  assert!(published, "the outermost report ran");
  assert_eq!(same_count.load(Ordering::Acquire), 1, "same-context nested report is suppressed");
  assert_eq!(other_count.load(Ordering::Acquire), 1, "different-context report is not suppressed");

  // Unwinding releases the context so a later report on the same context runs again.
  let unwound = panic::catch_unwind(panic::AssertUnwindSafe(|| {
    pool.publish_once(Some(11), || panic!("report failure"));
  }));
  assert!(unwound.is_err());
  pool.publish_once(Some(11), || {
    same_count.fetch_add(1, Ordering::AcqRel);
  });
  assert_eq!(same_count.load(Ordering::Acquire), 2, "unwind freed context 11");
}
