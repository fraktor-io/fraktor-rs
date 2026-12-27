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
  num::{NonZeroU32, NonZeroUsize},
  sync::atomic::{AtomicBool, AtomicUsize, Ordering},
  time::Duration,
};
use std::sync::{
  mpsc::{channel, Receiver, Sender},
  Arc, Mutex,
};
use std::{panic, thread};

use fraktor_actor_port::{DispatcherExecutor, ExecutionFailure, Runnable};
use tokio::runtime::{Builder, Handle, Runtime};

use super::TokioDispatcherExecutor;
use crate::tests::{dilated, wait_until, Bedtime};

const WAIT: Duration = Duration::from_secs(5);

fn runtime(threads: usize) -> Runtime {
  Builder::new_multi_thread().worker_threads(threads).build().expect("a runtime")
}

fn number(value: usize) -> NonZeroUsize {
  NonZeroUsize::new(value).expect("a number above zero")
}

fn runs(value: u32) -> NonZeroU32 {
  NonZeroU32::new(value).expect("a number above zero")
}

fn pool(runtime: &Runtime, workers: usize) -> Arc<TokioDispatcherExecutor> {
  Arc::new(TokioDispatcherExecutor::on_tasks(runtime.handle(), number(workers), runs(32)))
}

fn submit(executor: &TokioDispatcherExecutor, task: impl FnOnce() + Send + 'static) {
  executor.execute(Runnable::new(task)).expect("the executor takes the task");
}

fn receive<T>(received: &Receiver<T>, what: &str) -> T {
  received.recv_timeout(dilated(WAIT)).unwrap_or_else(|error| panic!("{what}: {error}"))
}

/// Reports when it is dropped.
struct Dropped(Sender<()>);

impl Drop for Dropped {
  fn drop(&mut self) {
    self.0.send(()).ok();
  }
}

#[test]
fn tasks_run_in_the_order_they_came_on_one_worker() {
  let runtime = runtime(1);
  let executor = pool(&runtime, 1);
  let (sender, received) = channel();
  for task in 0..100 {
    let sender = sender.clone();
    submit(&executor, move || sender.send(task).expect("the test listens"));
  }
  let order: Vec<_> = (0..100).map(|_| receive(&received, "a task runs")).collect();
  assert_eq!(order, (0..100).collect::<Vec<_>>());
}

#[test]
fn a_shut_down_executor_hands_the_task_back_and_runs_the_ones_it_took() {
  let runtime = runtime(1);
  let executor = pool(&runtime, 1);
  let (started, starts) = channel();
  let (release, released) = channel::<()>();
  let (sender, received) = channel();
  submit(&executor, move || {
    started.send(()).expect("the test listens");
    released.recv().ok();
  });
  receive(&starts, "the first task starts");
  let queued = sender.clone();
  submit(&executor, move || queued.send("queued").expect("the test listens"));

  executor.shutdown();
  executor.shutdown();
  let refused = Runnable::new(move || sender.send("refused").expect("the test listens"));
  let address = refused.data();
  let Err(ExecutionFailure::Rejected(rejected)) = executor.execute(refused) else {
    panic!("a closed executor hands the task back");
  };
  assert!(rejected.cause().is_none());
  let task = rejected.into_task();
  assert_eq!(task.data(), address, "the very task that was handed over comes back");

  drop(release);
  assert_eq!(receive(&received, "the queued task runs"), "queued");
  task.run();
  assert_eq!(receive(&received, "the refused task is intact"), "refused");
}

#[test]
fn a_dropped_executor_runs_the_tasks_it_took_and_leaves_no_worker() {
  let runtime = runtime(2);
  let (sender, received) = channel();
  for _ in 0..3 {
    let executor = pool(&runtime, 4);
    let queue = Arc::downgrade(&executor.queue);
    let sender = sender.clone();
    submit(&executor, move || sender.send(()).expect("the test listens"));
    drop(executor);
    receive(&received, "the task runs");
    wait_until("the workers leave", || queue.upgrade().is_none());
  }
}

#[test]
fn the_end_of_the_runtime_drops_what_waits_and_refuses_the_rest() {
  const WAITING: usize = 400;
  let runtime = runtime(1);
  // Tokio looks for the end of a runtime once in 61 polls, which is 61 runs here.
  let executor = Arc::new(TokioDispatcherExecutor::on_tasks(runtime.handle(), number(1), runs(1)));
  let (started, starts) = channel();
  let (release, released) = channel::<()>();
  let (dropped, drops) = channel();
  submit(&executor, move || {
    started.send(()).expect("the test listens");
    released.recv().ok();
  });
  receive(&starts, "the first task starts");
  for _ in 0..WAITING {
    let probe = Dropped(dropped.clone());
    submit(&executor, move || drop(probe));
  }
  // A task that is dropped may submit again, and must not find a lock taken.
  let ran = Arc::new(AtomicBool::new(false));
  let again = Reenters { executor: Arc::clone(&executor), refused: dropped, ran: Arc::clone(&ran) };
  submit(&executor, move || again.ran.store(true, Ordering::SeqCst));

  runtime.shutdown_background();
  drop(release);
  for _ in 0..=WAITING {
    receive(&drops, "every task is run or dropped");
  }
  assert!(!ran.load(Ordering::SeqCst), "the last task is dropped with the worker");
  executor.execute(Runnable::new(|| {})).expect_err("nobody is left to run a task");
}

struct Reenters {
  executor: Arc<TokioDispatcherExecutor>,
  refused: Sender<()>,
  ran: Arc<AtomicBool>,
}

impl Drop for Reenters {
  fn drop(&mut self) {
    if self.executor.execute(Runnable::new(|| {})).is_err() {
      self.refused.send(()).ok();
    }
  }
}

#[test]
fn an_executor_on_a_runtime_that_has_ended_refuses() {
  let runtime = runtime(1);
  let handle = runtime.handle().clone();
  drop(runtime);
  let executor = TokioDispatcherExecutor::on_tasks(&handle, number(2), runs(32));
  executor.execute(Runnable::new(|| {})).expect_err("no worker has started");
}

#[test]
fn a_task_that_panics_leaves_its_worker_to_the_next_one() {
  let runtime = runtime(1);
  let executor = pool(&runtime, 1);
  submit(&executor, || panic::resume_unwind(Box::new("the task panics")));
  submit(&executor, || panic::resume_unwind(Box::new(PanicsAgain)));
  let (sender, received) = channel();
  submit(&executor, move || sender.send(()).expect("the test listens"));
  receive(&received, "the next task runs");
  wait_until("the panicked runs are over", || !executor.is_at_full_throttle());
}

struct PanicsAgain;

impl Drop for PanicsAgain {
  fn drop(&mut self) {
    panic::resume_unwind(Box::new("the payload panics"));
  }
}

/// Waits in its drop until a later task releases it, longer than the test does.
struct Waits(Receiver<()>);

impl Drop for Waits {
  fn drop(&mut self) {
    self.0.recv_timeout(dilated(WAIT * 2)).ok();
  }
}

#[test]
fn a_panic_whose_payload_waits_for_the_next_task_does_not_hold_it_up() {
  let runtime = runtime(1);
  let pinned = TokioDispatcherExecutor::on_thread(runtime.handle(), "pinned", runs(32));
  for executor in [pool(&runtime, 1), Arc::new(pinned)] {
    let (release, released) = channel();
    let (sender, received) = channel();
    submit(&executor, move || panic::resume_unwind(Box::new(Waits(released))));
    submit(&executor, move || {
      release.send(()).ok();
      sender.send(()).expect("the test listens");
    });
    receive(&received, "the next task runs");
  }
}

/// Two tasks that each wait for the other one to start can only end when both
/// run at the same time.
#[test]
fn a_task_that_waits_for_one_it_submits_does_not_hold_it_up() {
  let runtime = runtime(2);
  let executor = pool(&runtime, 2);
  for round in 0..200 {
    let (done, ends) = channel();
    let inner = Arc::clone(&executor);
    submit(&executor, move || {
      let (sender, received) = channel();
      submit(&inner, move || sender.send(()).expect("the outer task waits"));
      done.send(received.recv_timeout(dilated(WAIT)).is_ok()).expect("the test listens");
    });
    let done = ends.recv_timeout(dilated(WAIT * 2)).expect("the outer task ends");
    assert!(done, "round {round}: the inner task waits behind the thread that waits for it");
  }
}

#[test]
fn one_blocked_worker_leaves_the_others_to_the_rest() {
  let runtime = runtime(2);
  let executor = pool(&runtime, 2);
  let (started, starts) = channel();
  let (release, released) = channel::<()>();
  submit(&executor, move || {
    started.send(()).expect("the test listens");
    released.recv().ok();
  });
  receive(&starts, "the blocking task starts");
  assert!(!executor.is_at_full_throttle(), "one of two workers runs a task");
  // More tasks than a worker runs without a yield, from outside and from inside.
  let (sender, received) = channel();
  for _ in 0..200 {
    let (inner, sender) = (Arc::clone(&executor), sender.clone());
    submit(&executor, move || submit(&inner, move || sender.send(()).expect("the test listens")));
  }
  for _ in 0..200 {
    receive(&received, "the other tasks go on");
  }
  drop(release);
}

/// One thread takes both workers from the queue of the runtime and blocks in the first. The other
/// thread falls asleep just then, and Tokio wakes nobody for the second worker (#3321).
#[test]
fn a_worker_behind_a_blocked_thread_goes_on_when_the_last_thread_falls_asleep() {
  let (runtime, [go_first, go_second]) = Bedtime::runtime();
  let executor = pool(&runtime, 2);
  let (started, starts) = channel();
  let (release, released) = channel::<()>();
  submit(&executor, move || {
    started.send(()).expect("the test listens");
    released.recv().ok();
  });
  let (sender, received) = channel();
  submit(&executor, move || sender.send(()).expect("the test listens"));
  drop(go_first);
  receive(&starts, "the blocking task starts");
  drop(go_second);
  receive(&received, "the other worker runs the next task");
  drop(release);
}

/// The worker yields on a thread that then blocks in another task of the runtime.
#[test]
fn a_worker_that_yields_goes_on_where_a_thread_is_free() {
  let runtime = runtime(2);
  let executor = TokioDispatcherExecutor::on_tasks(runtime.handle(), number(1), runs(1));
  let (release, released) = channel::<()>();
  submit(&executor, move || {
    drop(Handle::current().spawn(async move { released.recv() }));
  });
  let (sender, received) = channel();
  submit(&executor, move || sender.send(()).expect("the test listens"));
  receive(&received, "the next task runs on the free thread");
  drop(release);
}

#[test]
fn other_tasks_of_the_runtime_get_their_turn_after_the_configured_runs() {
  for limit in [1, 7] {
    let runtime = runtime(1);
    let executor = Arc::new(TokioDispatcherExecutor::on_tasks(runtime.handle(), number(1), runs(limit)));
    let count = Arc::new(AtomicUsize::new(0));
    let (sender, received) = channel();
    let (counter, seen) = (Arc::clone(&count), Arc::clone(&count));
    let submitted = Arc::clone(&executor);
    submit(&executor, move || {
      counter.fetch_add(1, Ordering::SeqCst);
      for _ in 0..100 {
        let counter = Arc::clone(&counter);
        submit(&submitted, move || {
          counter.fetch_add(1, Ordering::SeqCst);
        });
      }
      drop(Handle::current().spawn(async move { sender.send(seen.load(Ordering::SeqCst)) }));
    });
    let runs = receive(&received, "the other task runs");
    assert_eq!(runs, usize::try_from(limit).expect("a small number"), "the runs before the other task");
  }
}

#[test]
fn a_pinned_executor_runs_on_one_named_thread_inside_the_runtime() {
  let runtime = runtime(1);
  let executor = TokioDispatcherExecutor::on_thread(runtime.handle(), "system-pinned", runs(2));
  let (sender, received) = channel();
  let threads = Arc::new(Mutex::new(Vec::new()));
  for _ in 0..10 {
    let (sender, threads) = (sender.clone(), Arc::clone(&threads));
    submit(&executor, move || {
      let current = thread::current();
      threads.lock().expect("no test panics").push((current.id(), current.name().map(str::to_owned)));
      let spawned = Handle::current().spawn(async move { sender.send(()) });
      drop(spawned);
    });
  }
  for _ in 0..10 {
    receive(&received, "the task spawns on the runtime");
  }
  let threads = threads.lock().expect("no test panics");
  assert_eq!(threads[0].1.as_deref(), Some("system-pinned-1"));
  assert!(threads.iter().all(|thread| *thread == threads[0]), "{threads:?}");
  drop(threads);
  let queue = Arc::downgrade(&executor.queue);
  drop(executor);
  wait_until("the thread ends", || queue.upgrade().is_none());
}
