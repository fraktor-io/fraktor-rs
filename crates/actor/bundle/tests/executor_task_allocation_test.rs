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

//! Counts the allocations an actor's run takes on its way to an executor.

// What the kernel allocates to hand a task to the executor of a dispatcher.
//
// Not a port of a Pekko case and not counted in the ledger. The binary has a
// global allocator that counts the allocations of each thread, and the executor
// keeps its tasks until the test runs them, so everything happens on the thread
// that counts.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::coordinated_shutdown::settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
    actor_system::ActorSystem,
    dispatch_settings::DispatchSettings,
    logging::{LoggerSpec, LoggersSetup},
    scheduler::TaskExecutor,
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};

struct CountingAllocator;

thread_local! {
  static ALLOCATIONS: Cell<usize> = const { Cell::new(0) };
}

// SAFETY: every call is forwarded to the system allocator unchanged. The
// default `alloc_zeroed` and `realloc` call `alloc`, so they are counted too.
unsafe impl GlobalAlloc for CountingAllocator {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    ALLOCATIONS.set(ALLOCATIONS.get() + 1);
    // SAFETY: the caller's layout is passed on as given.
    unsafe { System.alloc(layout) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the pointer came from `alloc` above with the same layout.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static GLOBAL: CountingAllocator = CountingAllocator;

/// Runs `work` and returns the number of allocations it made.
fn allocations(work: impl FnOnce()) -> usize {
  let before = ALLOCATIONS.get();
  work();
  ALLOCATIONS.get() - before
}

/// A task as the kernel handed it over.
enum Task {
  ToPool(Runnable),
  ToContext(Box<dyn FnOnce() + Send>),
}

/// Keeps every task until the test runs it, in a queue that never grows.
#[derive(Clone)]
struct HeldTasks(Arc<Mutex<VecDeque<Task>>>);

impl HeldTasks {
  fn new() -> Self {
    Self(Arc::new(Mutex::new(VecDeque::with_capacity(64))))
  }

  fn hold(&self, task: Task) {
    let mut held = self.0.lock().unwrap();
    assert!(held.len() < held.capacity(), "the queue must not grow while the test counts");
    held.push_back(task);
  }

  fn run_next(&self) -> bool {
    let task = self.0.lock().unwrap().pop_front();
    match task {
      | Some(Task::ToPool(task)) => task.run(),
      | Some(Task::ToContext(task)) => task(),
      | None => return false,
    }
    true
  }

  fn run_all(&self) {
    while self.run_next() {}
  }
}

impl DispatcherExecutor for HeldTasks {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.hold(Task::ToPool(task));
    Ok(())
  }

  fn shutdown(&self) {
    self.0.lock().unwrap().clear();
  }
}

impl DispatcherExecutorFactory for HeldTasks {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

impl TaskExecutor for HeldTasks {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.hold(Task::ToContext(task));
    Ok(())
  }

  fn report_failure(&self, message: Option<&str>) {
    panic!("nothing fails here: {message:?}");
  }
}

struct Sink;

impl Actor for Sink {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn setup() -> ActorSystemSetup {
  // The default logger answers from an actor, whose task nobody would run.
  let mut dispatch_settings = DispatchSettings::new();
  dispatch_settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let shutdown = CoordinatedShutdownSettings::try_from(CoordinatedShutdownConfig {
    run_by_actor_system_terminate: false,
    ..Default::default()
  })
  .expect("valid shutdown settings");
  ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(dispatch_settings)
    .with_setup(shutdown)
}

/// Returns what the hand-over of the run of an idle actor allocates: a send that
/// schedules the actor, less a send to the actor that is scheduled already.
fn cost_of_a_hand_over(system: &mut ActorSystem, tasks: &HeldTasks) -> usize {
  tasks.run_all();
  let target = system.actor_of(Props::new(|| Sink));
  tasks.run_all();
  let send = |target: &ActorRef| allocations(|| target.tell(1_u32, target.no_sender()));
  // The queue of the mailbox keeps the blocks it once had.
  for _ in 0..100 {
    send(&target);
    tasks.run_all();
  }
  let (scheduled, waited) = (send(&target), send(&target));
  tasks.run_all();
  scheduled - waited
}

fn finish(system: ActorSystem, tasks: &HeldTasks) {
  drop(system.terminate());
  tasks.run_all();
  drop(system);
}

#[test]
fn the_run_of_an_actor_takes_no_allocation_on_its_way_to_a_pool() {
  let tasks = HeldTasks::new();
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(tasks.clone()), Throughput::new(5));
  let mut system =
    ActorSystem::with_setup("TaskAllocationPool", Arc::new(ChannelBoundary::new()), setup().with_setup(dispatchers));

  // The executor gets the mailbox itself (`Dispatcher.scala:146-171`).
  assert_eq!(cost_of_a_hand_over(&mut system, &tasks), 0);
  finish(system, &tasks);
}

#[test]
fn the_run_of_an_actor_takes_one_allocation_on_its_way_to_an_execution_context() {
  let tasks = HeldTasks::new();
  let bootstrap = BootstrapSetup::new().with_default_execution_context(Arc::new(tasks.clone()));
  let mut system =
    ActorSystem::with_setup("TaskAllocationContext", Arc::new(ChannelBoundary::new()), setup().with_setup(bootstrap));

  // The closure an execution context takes instead of a task of the port.
  assert_eq!(cost_of_a_hand_over(&mut system, &tasks), 1);
  finish(system, &tasks);
}

#[test]
fn a_task_of_an_execution_context_takes_two_allocations_on_its_way_to_a_pool() {
  let tasks = HeldTasks::new();
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(tasks.clone()), Throughput::new(5));
  let system =
    ActorSystem::with_setup("TaskAllocationTask", Arc::new(ChannelBoundary::new()), setup().with_setup(dispatchers));
  tasks.run_all();
  let context = system.execution_context();
  let task: Box<dyn FnOnce() + Send> = Box::new(|| {});

  let mut taken = Ok(());
  let cost = allocations(|| taken = context.execute(task));
  taken.expect("the executor takes the task");
  tasks.run_all();
  assert_eq!(cost, 2);
  finish(system, &tasks);
}
