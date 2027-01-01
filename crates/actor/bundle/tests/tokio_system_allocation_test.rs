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

//! What a run of a mailbox allocates in a system that `TokioRuntimeSetup` starts (#2298).
//!
//! The binary has one test, because its allocator counts what all threads allocate.

use core::{
  num::NonZeroUsize,
  sync::atomic::{AtomicUsize, Ordering},
};
use std::{
  alloc::{GlobalAlloc, Layout, System},
  sync::Arc,
  thread::{self, Thread},
  time::Instant,
};

use fraktor_actor::adaptor::TokioRuntimeSetup;
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext, Props},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  message::Message,
};
use fraktor_actor_port::{
  executor::ExecutorSettings, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use tokio::{
  runtime::{Builder, Handle},
  time::{timeout, Duration},
};

const RUNS: usize = 200;
const REPETITIONS: usize = 10;

struct CountingAllocator;

static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);
static HANDLED: AtomicUsize = AtomicUsize::new(0);

// SAFETY: every call is forwarded to the system allocator unchanged. The
// default `alloc_zeroed` and `realloc` call `alloc`, so they are counted too.
unsafe impl GlobalAlloc for CountingAllocator {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    ALLOCATIONS.fetch_add(1, Ordering::SeqCst);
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

/// Spawns one Tokio task for each run, as the control.
struct OneTaskPerRun(Handle);

impl DispatcherExecutorFactory for OneTaskPerRun {
  fn create(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Self(self.0.clone()))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

impl DispatcherExecutor for OneTaskPerRun {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    drop(self.0.spawn(async move { task.run() }));
    Ok(())
  }

  fn shutdown(&self) {}
}

struct Counts(Thread);

impl Actor for Counts {
  fn receive(&mut self, _: &mut ActorContext<'_>, _: Message) -> Result<(), ActorError> {
    HANDLED.fetch_add(1, Ordering::SeqCst);
    self.0.unpark();
    Ok(())
  }
}

fn limit() -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_secs(10))
}

/// The fewest allocations of a repetition of [`RUNS`] messages, on a dispatcher whose runs take one each.
///
/// Locks and the variables of a thread allocate at their first use, which can come late. What each
/// run allocates stays in the fewest.
///
/// Each message of a repetition goes to an actor of its own. The next message to the same actor could
/// come before its run has ended. That end would then submit the next run from inside the runtime, for
/// which the Tokio workers spawn an empty task to wake one another.
fn allocations(name: &str, setup: ActorSystemSetup, handle: &Handle) -> usize {
  let test = thread::current();
  let setup = setup.with_setup(TokioRuntimeSetup::new(handle.clone()));
  let mut system = ActorSystem::create_with_setup(name, setup).expect("the system starts");
  let actors: Vec<_> = (0..RUNS)
    .map(|_| {
      let test = test.clone();
      system.actor_of(Props::new(move || Counts(test.clone())))
    })
    .collect();
  let sender = system.dead_letters();
  // Reading the time factor allocates when its variable is set, so it stays out of the count.
  let limit = limit();
  let repetition = || {
    let before = ALLOCATIONS.load(Ordering::SeqCst);
    for actor in &actors {
      let handled = HANDLED.load(Ordering::SeqCst);
      actor.tell((), sender.clone());
      let since = Instant::now();
      while HANDLED.load(Ordering::SeqCst) == handled {
        assert!(since.elapsed() < limit, "the actor handles the message");
        thread::park_timeout(limit);
      }
    }
    ALLOCATIONS.load(Ordering::SeqCst) - before
  };
  let fewest = (0..REPETITIONS).map(|_| repetition()).min().expect("a repetition");
  handle
    .block_on(async { timeout(limit, system.terminate()).await })
    .expect("the system ends within the limit")
    .expect("no report of the end failed");
  fewest
}

fn on(executors: Arc<dyn DispatcherExecutorFactory>) -> ActorSystemSetup {
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, executors, Throughput::new(1));
  ActorSystemSetup::empty().with_setup(dispatchers)
}

#[test]
fn a_run_on_the_default_dispatcher_allocates_no_tokio_task() {
  let runtime = Builder::new_multi_thread().worker_threads(2).enable_time().build().expect("a runtime");
  let handle = runtime.handle();
  let threads = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN));

  let one_message = ExecutorSettings::empty().with_throughput(1);
  let by_default = ActorSystemSetup::empty()
    .with_setup(Dispatchers::with_defaults().with_executor_settings(DEFAULT_DISPATCHER_ID, one_message));

  let on_threads = allocations("OnThreads", on(threads), handle);
  let by_default = allocations("ByDefault", by_default, handle);
  let one_task_each = allocations("OneTaskEach", on(Arc::new(OneTaskPerRun(handle.clone()))), handle);

  assert!(
    one_task_each >= on_threads + RUNS,
    "the control allocates a task for each run: {one_task_each}, on threads {on_threads}"
  );
  assert!(
    by_default < on_threads + RUNS / 4,
    "{RUNS} runs allocate {by_default} blocks by default and {on_threads} on threads"
  );
}
