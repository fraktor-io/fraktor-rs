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

use core::{
  num::NonZeroUsize,
  sync::atomic::{AtomicUsize, Ordering},
  time::Duration,
};
use std::{
  panic::resume_unwind,
  sync::{
    mpsc::{channel, Sender},
    Arc, Mutex, OnceLock,
  },
  thread,
};

use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings, FixedPoolSize},
  thread::ThreadNumbers,
  DispatcherExecutor, DispatcherExecutorFactory, PanicPayload, Runnable,
};
use tokio::runtime::{Builder, Runtime};

use super::{scaled, TokioDispatcherExecutorFactory};
use crate::tests::dilated;

const WAIT: Duration = Duration::from_secs(5);
/// How long a task that must not start gets to do so.
const QUIET: Duration = Duration::from_millis(100);

fn runtime(threads: usize) -> Runtime {
  Builder::new_multi_thread().worker_threads(threads).build().expect("a runtime")
}

fn number(value: usize) -> NonZeroUsize {
  NonZeroUsize::new(value).expect("a number above zero")
}

/// Counts the workers of `executor` by `most` tasks that hold them.
fn workers(executor: &dyn DispatcherExecutor, most: usize) -> usize {
  let (started, starts) = channel();
  let (gate, held) = channel::<()>();
  let held = Arc::new(Mutex::new(held));
  for _ in 0..most {
    let (started, held) = (started.clone(), Arc::clone(&held));
    let task = Runnable::new(move || {
      match started.send(()) {
        | Ok(()) | Err(_) => {},
      }
      match held.lock().expect("no task panics").recv() {
        | Ok(()) | Err(_) => {},
      }
    });
    executor.execute(task).expect("the executor takes the task");
  }
  let count = (0..most).take_while(|_| starts.recv_timeout(dilated(QUIET)).is_ok()).count();
  drop(gate);
  count
}

#[test]
fn an_executor_has_a_worker_for_each_thread_of_the_runtime() {
  let runtime = runtime(3);
  let factory = TokioDispatcherExecutorFactory::new(runtime.handle());
  assert_eq!(workers(&*factory.create("workers"), 5), 3);
}

#[test]
fn the_default_dispatcher_gets_the_workers_of_a_runtime_that_has_several() {
  for threads in [2, 3] {
    let runtime = runtime(threads);
    let factory = TokioDispatcherExecutorFactory::for_default_dispatcher(runtime.handle());
    assert_eq!(workers(&*factory.create("workers"), 5), threads);
  }
}

// `reference.conf:476-486`
#[test]
fn the_default_dispatcher_gets_the_pool_of_pekko_on_a_runtime_with_one_worker() {
  let expected = scaled(8, 1.0, 64);
  assert!((8..=64).contains(&expected));
  let current_thread = Builder::new_current_thread().build().expect("a runtime");
  for runtime in [current_thread, runtime(1)] {
    let factory = TokioDispatcherExecutorFactory::for_default_dispatcher(runtime.handle());
    assert_eq!(workers(&*factory.create("threads"), expected + 2), expected);
    let parallelism = |threads| ExecutorSettings::empty().with_parallelism_min(threads).with_parallelism_max(threads);
    for threads in [1, expected + 1] {
      assert_eq!(workers(&*factory.create_with_settings("threads", &parallelism(threads)), expected + 2), threads);
    }
  }
}

/// Gives the numbers of a system that has started nine threads.
struct FromTen(AtomicUsize);

impl ThreadNumbers for FromTen {
  fn next_number(&self) -> usize {
    self.0.fetch_add(1, Ordering::SeqCst) + 10
  }
}

// `ThreadPoolBuilder.scala:235-253`
#[test]
fn the_threads_of_all_executors_take_their_numbers_from_the_system() {
  let runtime = runtime(1);
  let factory = TokioDispatcherExecutorFactory::for_default_dispatcher(runtime.handle()).with_workers(number(1));
  let factory = factory.numbered_by(Box::new(FromTen(AtomicUsize::new(0)))).expect("the threads have numbers");
  for (executor, name) in [(factory.create("default"), "default-10"), (factory.create_pinned("pinned"), "pinned-11")] {
    let (sender, received) = channel();
    let task = Runnable::new(move || drop(sender.send(thread::current().name().map(str::to_owned))));
    executor.execute(task).expect("the executor takes the task");
    assert_eq!(received.recv_timeout(dilated(WAIT)), Ok(Some(name.to_owned())));
  }
}

/// Notes the name of each thread whose task panicked, and the text of the panic.
struct Handler(Mutex<Sender<(String, Option<&'static str>)>>);

impl ThreadNumbers for Handler {
  fn next_number(&self) -> usize {
    1
  }

  fn uncaught(&self, thread_name: &str, payload: PanicPayload) -> Option<PanicPayload> {
    let seen = (thread_name.to_owned(), payload.downcast_ref().copied());
    self.0.lock().expect("no thread panics here").send(seen).expect("the test listens");
    Some(payload)
  }
}

// `ThreadPoolBuilder.scala:255-261`
#[test]
fn a_panic_that_leaves_a_task_goes_to_the_handler_of_the_system_once() {
  let on_threads = runtime(1);
  let on_tasks = runtime(2);
  for (runtime, prefix) in [(&on_threads, "pool-"), (&on_tasks, "tokio-")] {
    let (uncaught, seen) = channel();
    let factory = TokioDispatcherExecutorFactory::for_default_dispatcher(runtime.handle());
    let factory = factory.numbered_by(Box::new(Handler(Mutex::new(uncaught)))).expect("the threads have numbers");
    for executor in [factory.create("pool"), factory.create_pinned("pool-pinned")] {
      let (sender, ran_on) = channel();
      let task = Runnable::new(move || {
        sender.send(thread::current().name().unwrap_or_default().to_owned()).expect("the test listens");
        resume_unwind(Box::new("the task failed"));
      });
      executor.execute(task).expect("the executor takes the task");

      let name = ran_on.recv_timeout(dilated(WAIT)).expect("the task runs");
      assert_eq!(seen.recv_timeout(dilated(WAIT)), Ok((name.clone(), Some("the task failed"))));
      assert!(name.starts_with(prefix) || name.starts_with("pool-pinned-"), "{name}");
      assert!(seen.try_recv().is_err(), "the handler hears of the failure once");
    }
  }
}

/// Waits for a task that it hands to the executor whose thread ended, and then notes the name of that thread,
/// whether the task ran, and the thread that ran it.
struct WaitingHandler {
  made: AtomicUsize,
  executor: Arc<OnceLock<Box<dyn DispatcherExecutor>>>,
  seen: Mutex<Sender<(String, Option<String>)>>,
}

impl ThreadNumbers for WaitingHandler {
  fn next_number(&self) -> usize {
    self.made.fetch_add(1, Ordering::SeqCst) + 1
  }

  fn uncaught(&self, thread_name: &str, payload: PanicPayload) -> Option<PanicPayload> {
    let (runs, ran) = channel();
    let probe = Runnable::new(move || drop(runs.send(thread::current().name().unwrap_or_default().to_owned())));
    self.executor.get().expect("the test has an executor").execute(probe).expect("the executor takes the probe");
    let ran_on = ran.recv_timeout(dilated(WAIT)).ok();
    self.seen.lock().expect("no thread panics here").send((thread_name.to_owned(), ran_on)).expect("the test listens");
    Some(payload)
  }
}

// `PinnedDispatcher.scala:39-41`, `ThreadPoolBuilder.scala:235-261`: a pool of one thread has its next thread
// before the handler hears what ended the last one.
#[test]
fn a_pinned_thread_has_a_successor_before_the_handler_of_the_system_hears_of_its_end() {
  let runtime = runtime(1);
  let (sender, seen) = channel();
  let executor = Arc::<OnceLock<Box<dyn DispatcherExecutor>>>::default();
  let handler = WaitingHandler { made: AtomicUsize::new(0), executor: Arc::clone(&executor), seen: Mutex::new(sender) };
  let factory = TokioDispatcherExecutorFactory::new(runtime.handle()).numbered_by(Box::new(handler));
  let pinned = executor.get_or_init(|| factory.expect("the threads have numbers").create_pinned("pinned"));
  for (ended, next) in [("pinned-1", "pinned-2"), ("pinned-2", "pinned-3")] {
    pinned.execute(Runnable::new(|| resume_unwind(Box::new("the task failed")))).expect("the executor takes the task");

    let told = seen.recv_timeout(dilated(2 * WAIT)).expect("the handler hears of the failure");
    assert_eq!(told, (ended.to_owned(), Some(next.to_owned())), "the next thread runs what the handler waits for");
  }
}

#[test]
fn the_number_of_workers_can_be_set() {
  let runtime = runtime(3);
  let factory = TokioDispatcherExecutorFactory::new(runtime.handle()).with_workers(number(2));
  assert_eq!(workers(&*factory.create("workers"), 5), 2);
}

#[test]
fn settings_ask_for_fewer_workers_and_never_for_more() {
  let runtime = runtime(3);
  let factory = TokioDispatcherExecutorFactory::new(runtime.handle());
  let parallelism = |threads| ExecutorSettings::empty().with_parallelism_min(threads).with_parallelism_max(threads);
  let pool = |threads| ExecutorSettings::empty().with_fixed_pool_size(FixedPoolSize::Threads(threads));
  let no_core = ExecutorSettings::empty().with_core_pool_size_max(0);
  for (settings, expected) in [
    (ExecutorSettings::empty(), 3),
    (parallelism(2), 2),
    (parallelism(8), 3),
    (pool(1), 1),
    (pool(8), 3),
    (no_core.with_max_pool_size_max(1), 1),
  ] {
    assert_eq!(factory.workers_for(&settings), number(expected), "{settings:?}");
  }
  assert_eq!(workers(&*factory.create_with_settings("workers", &parallelism(2)), 5), 2);
}

#[test]
#[should_panic(expected = "a pool of Tokio workers cannot have a maximum size of 0")]
fn a_pool_without_threads_is_refused() {
  let runtime = runtime(1);
  let settings = ExecutorSettings::empty().with_fixed_pool_size(FixedPoolSize::Threads(0));
  drop(TokioDispatcherExecutorFactory::new(runtime.handle()).create_with_settings("empty", &settings));
}

#[test]
fn a_pinned_dispatcher_cannot_get_the_settings_of_a_thread_pool() {
  let runtime = runtime(1);
  let settings = ExecutorSettings::empty().with_executor(ExecutorKind::ThreadPool);
  assert!(!TokioDispatcherExecutorFactory::new(runtime.handle()).makes_thread_pool(&settings));
}

#[test]
fn a_pinned_executor_outlives_the_runtime() {
  let runtime = runtime(1);
  let executor = TokioDispatcherExecutorFactory::new(runtime.handle()).create_pinned("pinned");
  drop(runtime);
  let (sender, received) = channel();
  let task = move || sender.send(thread::current().name().map(str::to_owned)).expect("the test listens");
  executor.execute(Runnable::new(task)).expect("the thread goes on");
  assert_eq!(received.recv_timeout(dilated(WAIT)), Ok(Some("pinned-1".to_owned())), "the first thread goes on");
}

// `ThreadPoolBuilder.scala:51-52`
#[test]
fn a_scaled_size_lies_between_its_bounds() {
  assert_eq!(scaled(3, 0.0, 10), 3);
  assert_eq!(scaled(1, 1_000_000.0, 10), 10);
  assert_eq!(scaled(10, 1.0, 4), 4);
}

#[test]
fn a_pinned_executor_does_not_use_the_threads_of_the_runtime() {
  let runtime = runtime(1);
  let factory = TokioDispatcherExecutorFactory::new(runtime.handle());
  let (hold, held) = channel::<()>();
  drop(runtime.spawn(async move { held.recv().ok() }));
  let (sender, received) = channel();
  let executor = factory.create_pinned("pinned");
  let task = Runnable::new(move || {
    drop(sender.send(thread::current().name().map(str::to_owned)));
  });
  executor.execute(task).expect("the executor takes the task");
  assert_eq!(received.recv_timeout(dilated(WAIT)), Ok(Some("pinned-1".to_owned())));
  drop(hold);
}
