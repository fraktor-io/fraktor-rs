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

//! What the executor of the Tokio adaptor allocates for a run of a mailbox.
//!
//! The binary has one test, because its allocator counts what all threads allocate.

use core::{
  num::NonZeroUsize,
  ptr,
  sync::atomic::{AtomicUsize, Ordering},
};
use std::{
  alloc::{GlobalAlloc, Layout, System},
  sync::OnceLock,
  thread::{self, Thread},
};

use fraktor_actor_adaptor_tokio::{dispatcher::TokioDispatcherExecutorFactory, TokioSpawner};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, Runnable, RunnableVTable, TaskSpawner};
use tokio::runtime::Builder;

const RUNS: usize = 1_000;
const ROUNDS: usize = 100;
/// How often the test yields, so that the worker gets to its rest.
const YIELDS_TO_REST: usize = 20;
const REPETITIONS: usize = 10;

struct CountingAllocator;

static ALLOCATIONS: AtomicUsize = AtomicUsize::new(0);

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

/// The fewest allocations that a repetition of `work` makes.
///
/// Locks and the variables of a thread allocate at their first use, which can come late on a thread
/// that did not run before. What `work` allocates each time stays in the fewest.
fn allocations(work: impl Fn()) -> usize {
  let once = || {
    let before = ALLOCATIONS.load(Ordering::SeqCst);
    work();
    ALLOCATIONS.load(Ordering::SeqCst) - before
  };
  (0..REPETITIONS).map(|_| once()).min().expect("a repetition")
}

/// A mailbox that has itself run until no run is left, and then wakes the test.
struct Mailbox {
  runs_left: AtomicUsize,
  executor: OnceLock<Box<dyn DispatcherExecutor>>,
  test: OnceLock<Thread>,
}

static MAILBOX: Mailbox = Mailbox { runs_left: AtomicUsize::new(0), executor: OnceLock::new(), test: OnceLock::new() };

/// Runs the mailbox at `data`.
///
/// # Safety
///
/// `data` is the address of a `Mailbox` that lives forever.
unsafe fn run(data: *const ()) {
  // SAFETY: the caller says so.
  unsafe { &*data.cast::<Mailbox>() }.run();
}

fn keep(_mailbox: *const ()) {}

static VTABLE: RunnableVTable = RunnableVTable { run, drop: keep };

impl Mailbox {
  fn schedule(&'static self) {
    // SAFETY: the mailbox is a static that any thread may use.
    let task = unsafe { Runnable::from_raw(ptr::from_ref(self).cast(), &VTABLE) };
    self.executor.get().expect("an executor").execute(task).expect("the executor takes the task");
  }

  fn run(&'static self) {
    if self.runs_left.fetch_sub(1, Ordering::SeqCst) > 1 {
      self.schedule();
    } else {
      self.test.get().expect("a test").unpark();
    }
  }

  /// Lets the mailbox run `runs` times in a row.
  fn play(&'static self, runs: usize) {
    self.runs_left.store(runs, Ordering::SeqCst);
    self.schedule();
    self.wait();
  }

  fn wait(&self) {
    while self.runs_left.load(Ordering::SeqCst) > 0 {
      thread::park();
    }
  }
}

#[test]
fn a_run_allocates_nothing_in_the_executor() {
  let runtime = Builder::new_multi_thread().worker_threads(2).build().expect("a runtime");
  let factory = TokioDispatcherExecutorFactory::new(runtime.handle()).with_workers(NonZeroUsize::MIN);
  MAILBOX.test.set(thread::current()).expect("one test");
  assert!(MAILBOX.executor.set(factory.create("allocations")).is_ok(), "one executor");

  let in_a_row = allocations(|| MAILBOX.play(RUNS));
  assert_eq!(in_a_row, 0, "{RUNS} runs in a row");

  let after_a_rest = allocations(|| {
    for _ in 0..ROUNDS {
      (0..YIELDS_TO_REST).for_each(|_| thread::yield_now());
      MAILBOX.play(1);
    }
  });
  assert_eq!(after_a_rest, 0, "{ROUNDS} runs, each after a rest of the worker");

  let spawner = TokioSpawner::new(runtime.handle());
  let one_task_each = allocations(|| {
    MAILBOX.runs_left.store(ROUNDS, Ordering::SeqCst);
    for _ in 0..ROUNDS {
      drop(spawner.spawn(async {
        if MAILBOX.runs_left.fetch_sub(1, Ordering::SeqCst) == 1 {
          MAILBOX.test.get().expect("a test").unpark();
        }
      }));
    }
    MAILBOX.wait();
  });
  assert!(one_task_each >= ROUNDS, "the control allocates a task for each run: {one_task_each}");
}
