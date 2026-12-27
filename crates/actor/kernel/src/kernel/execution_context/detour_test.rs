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

//! Where a task goes that must leave the stack of the caller, on a system that has no
//! threads and that the test drives by hand.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use fraktor_actor_port::ExecutionFailure;

use portable_atomic::{AtomicBool, AtomicUsize, Ordering};
use spin::Mutex;

use super::Detour;
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
use crate::kernel::execution_context::PendingWork;
use crate::kernel::sync::Arc;
use crate::kernel::tests::ChannelBoundary;

type Job = Box<dyn FnOnce() + Send>;

/// Threads that do with a job what the test says.
struct Threads {
  does: fn(&Self, Job),
  kept: Mutex<Vec<Job>>,
  reports: Mutex<Vec<Option<String>>>,
}

impl Threads {
  fn that(does: fn(&Self, Job)) -> (Arc<Self>, Arc<dyn TaskExecutor>) {
    let threads = Arc::new(Self { does, kept: Mutex::default(), reports: Mutex::default() });
    let executor = Arc::from(Box::new(Arc::clone(&threads)) as Box<dyn TaskExecutor>);
    (threads, executor)
  }
}

impl TaskExecutor for Threads {
  fn execute(&self, job: Job) -> Result<(), ExecutionFailure> {
    (self.does)(self, job);
    Ok(())
  }

  fn report_failure(&self, message: Option<&str>) {
    self.reports.lock().push(message.map(String::from));
  }
}

fn keep(threads: &Threads, job: Job) {
  threads.kept.lock().push(job);
}

fn refuse(_threads: &Threads, _job: Job) {
  panic!("no thread")
}

/// The ways of threads that take no task off the stack of the caller.
const BUSY: [fn(&Threads, Job); 3] = [|_, job| job(), |_, job| drop(job), refuse];

fn system_without_threads() -> (ActorSystem, Arc<dyn TaskExecutor>) {
  let system = ActorSystem::new("Detour", Arc::new(ChannelBoundary::new()));
  let dispatcher = system.execution_context();
  (system, dispatcher)
}

/// Counts the runs of a task, and shows whether it still exists.
fn counted() -> (Arc<AtomicUsize>, impl FnOnce() + Send + 'static) {
  let runs = Arc::new(AtomicUsize::new(0));
  let counter = Arc::clone(&runs);
  (runs, move || {
    counter.fetch_add(1, Ordering::AcqRel);
  })
}

#[derive(Default)]
struct Waiting {
  over: AtomicBool,
  released: AtomicUsize,
}

impl PendingWork for Arc<Waiting> {
  fn is_over(&self) -> bool {
    self.over.load(Ordering::Acquire)
  }

  fn release(&self) {
    self.released.fetch_add(1, Ordering::AcqRel);
  }
}

#[test]
fn an_executor_without_a_detour_leaves_the_task_here() {
  let executor: Arc<dyn TaskExecutor> = Arc::from(Box::new(InlineTaskExecutor::new()) as Box<dyn TaskExecutor>);
  let (runs, task) = counted();
  Detour::run(&executor, task);
  assert_eq!(runs.load(Ordering::Acquire), 1);
}

#[test]
fn a_system_without_threads_runs_the_task_with_its_next_drive() {
  let (mut system, dispatcher) = system_without_threads();
  let (runs, task) = counted();
  Detour::run(&dispatcher, task);
  assert_eq!(runs.load(Ordering::Acquire), 0, "the task ran on the stack of the caller");
  system.run_until_idle();
  assert_eq!(runs.load(Ordering::Acquire), 1);
}

#[test]
fn threads_come_first_and_the_system_takes_what_they_do_not() {
  let (mut system, dispatcher) = system_without_threads();
  let tasks = dispatcher.detour().expect("a dispatcher of a system has a detour").tasks.clone();

  let (threads, executor) = Threads::that(keep);
  let (runs, task) = counted();
  Detour::new(Some(executor), false, tasks.clone()).take(Box::new(task));
  system.run_until_idle();
  assert_eq!(runs.load(Ordering::Acquire), 0, "the threads have the task");
  let job = threads.kept.lock().pop().expect("the threads have the task");
  job();
  assert_eq!(runs.load(Ordering::Acquire), 1);

  for does in BUSY {
    let (runs, task) = counted();
    Detour::new(Some(Threads::that(does).1), false, tasks.clone()).take(Box::new(task));
    assert_eq!(runs.load(Ordering::Acquire), 0);
    system.run_until_idle();
    assert_eq!(runs.load(Ordering::Acquire), 1);
  }
}

/// The task is not lost, and the one that brings it hears nothing of the refusal.
#[test]
fn threads_that_refuse_a_task_get_the_failure_to_report() {
  let (mut system, dispatcher) = system_without_threads();
  let tasks = dispatcher.detour().expect("a dispatcher of a system has a detour").tasks.clone();
  let (threads, executor) = Threads::that(refuse);
  let (runs, task) = counted();
  Detour::new(Some(executor), false, tasks).take(Box::new(task));
  assert_eq!(*threads.reports.lock(), [Some(String::from("no thread"))]);
  system.run_until_idle();
  assert_eq!(runs.load(Ordering::Acquire), 1);
}

#[test]
fn a_task_that_nobody_can_take_is_dropped() {
  let (system, dispatcher) = system_without_threads();
  drop(system);
  let (runs, task) = counted();
  Detour::run(&dispatcher, task);
  assert_eq!(runs.load(Ordering::Acquire), 0);
  assert_eq!(Arc::strong_count(&runs), 1, "somebody keeps the task");
}

/// A wake that comes after the system could only let the work go on its own stack.
#[test]
fn a_system_without_threads_lets_go_of_the_work_that_waits_for_it() {
  let (system, dispatcher) = system_without_threads();
  let detour = dispatcher.detour().expect("a dispatcher of a system has a detour");
  let waiting = Arc::new(Waiting::default());
  detour.keep(|| Box::new(Arc::clone(&waiting)));
  assert_eq!(waiting.released.load(Ordering::Acquire), 0);
  drop(system);
  assert_eq!(waiting.released.load(Ordering::Acquire), 1);

  detour.keep(|| Box::new(Arc::clone(&waiting)));
  assert_eq!(waiting.released.load(Ordering::Acquire), 2, "work that comes late goes at once");
  assert_eq!(Arc::strong_count(&waiting), 1);
}

#[test]
fn a_system_forgets_the_work_that_is_over() {
  let (_system, dispatcher) = system_without_threads();
  let detour = dispatcher.detour().expect("a dispatcher of a system has a detour");
  let (over, waits) = (Arc::new(Waiting::default()), Arc::new(Waiting::default()));
  over.over.store(true, Ordering::Release);
  detour.keep(|| Box::new(Arc::clone(&waits)));
  for _ in 0..1_000 {
    detour.keep(|| Box::new(Arc::clone(&over)));
  }
  assert!(Arc::strong_count(&over) < 10, "{} of them are kept", Arc::strong_count(&over));
  assert_eq!(Arc::strong_count(&waits), 2);
}

#[test]
fn threads_that_a_system_makes_itself_keep_no_work_with_it() {
  let (_system, dispatcher) = system_without_threads();
  let tasks = dispatcher.detour().expect("a dispatcher of a system has a detour").tasks.clone();
  Detour::new(Some(Threads::that(keep).1), false, tasks).keep(|| panic!("the work needs no system"));
}

/// Whether work outlives the system is decided by the executors, not by their kind.
#[test]
fn work_outlives_the_system_where_a_thread_takes_its_tasks() {
  let (_system, dispatcher) = system_without_threads();
  let detour = dispatcher.detour().expect("a dispatcher of a system has a detour");
  assert!(!detour.outlives_system(&dispatcher), "nobody but the system runs its tasks");
  let (_, threads) = Threads::that(keep);
  assert!(detour.outlives_system(&threads));
  let tasks = detour.tasks.clone();
  assert!(Detour::new(Some(threads), true, tasks.clone()).outlives_system(&dispatcher));
  for does in BUSY {
    assert!(!Detour::new(Some(Threads::that(does).1), true, tasks.clone()).outlives_system(&dispatcher));
  }
}
