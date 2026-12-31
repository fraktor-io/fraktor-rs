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
use std::{
  collections::BTreeSet,
  io, panic,
  sync::{
    mpsc::{channel, Receiver, Sender},
    Arc, Mutex,
  },
  thread,
};

use fraktor_actor_port::{DispatcherExecutor, ExecutionFailure, Runnable};
use tokio::{
  runtime::{Builder, Handle, Runtime},
  task::yield_now,
};

use super::TokioDispatcherExecutor;
use crate::{
  dispatcher::thread_starter::ThreadStarter,
  tests::{dilated, in_a_process_without_threads, wait_until, Bedtime},
};

const WAIT: Duration = Duration::from_secs(5);
/// How long a task that must not start gets to do so.
const QUIET: Duration = Duration::from_millis(100);

fn runtime(threads: usize) -> Runtime {
  Builder::new_multi_thread().worker_threads(threads).build().expect("a runtime")
}

fn number(value: usize) -> NonZeroUsize {
  NonZeroUsize::new(value).expect("a number above zero")
}

fn runs(value: u32) -> NonZeroU32 {
  NonZeroU32::new(value).expect("a number above zero")
}

/// The only thread of the first one is the test, and the other has one worker thread.
fn one_worker_runtimes() -> [Runtime; 2] {
  [Builder::new_current_thread().build().expect("a runtime"), runtime(1)]
}

fn threads(handle: &Handle, name: &str, runs_per_yield: u32) -> ThreadStarter {
  ThreadStarter::new(handle, name, None, runs(runs_per_yield))
}

fn tasks(handle: &Handle, workers: usize, runs_per_yield: u32) -> TokioDispatcherExecutor {
  TokioDispatcherExecutor::on_tasks(threads(handle, "pool", runs_per_yield), number(workers))
}

fn pool(runtime: &Runtime, workers: usize) -> Arc<TokioDispatcherExecutor> {
  Arc::new(tasks(runtime.handle(), workers, 32))
}

fn entered(runtime: &Runtime, workers: usize) -> TokioDispatcherExecutor {
  TokioDispatcherExecutor::on_threads(threads(runtime.handle(), "entered", 32), number(workers))
}

fn submit(executor: &TokioDispatcherExecutor, task: impl FnOnce() + Send + 'static) {
  executor.execute(Runnable::new(task)).expect("the executor takes the task");
}

fn receive<T>(received: &Receiver<T>, what: &str) -> T {
  received.recv_timeout(dilated(WAIT)).unwrap_or_else(|error| panic!("{what}: {error}"))
}

/// Holds the workers of an executor until the returned sender is dropped.
fn hold(executor: &TokioDispatcherExecutor, workers: usize) -> Sender<()> {
  let (started, starts) = channel();
  let (release, released) = channel::<()>();
  let released = Arc::new(Mutex::new(released));
  for _ in 0..workers {
    let (started, released) = (started.clone(), Arc::clone(&released));
    submit(executor, move || {
      started.send(()).expect("the test listens");
      // The others find the lock poisoned or free once the first one is let go.
      drop(released.lock().map(|released| released.recv()));
    });
    receive(&starts, "a worker is busy");
  }
  release
}

/// Submits a task that sends the name of its thread.
fn submit_name(executor: &TokioDispatcherExecutor, sender: &Sender<Option<String>>) {
  let sender = sender.clone();
  submit(executor, move || {
    sender.send(thread::current().name().map(str::to_owned)).expect("the test listens");
  });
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
    match released.recv() {
      | Ok(()) | Err(_) => {},
    }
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

/// Submits a task that sends `number`.
fn submit_number(executor: &TokioDispatcherExecutor, sender: &Sender<usize>, number: usize) {
  let sender = sender.clone();
  submit(executor, move || sender.send(number).expect("the test listens"));
}

#[test]
fn the_end_of_the_runtime_leaves_waiting_and_later_tasks_to_one_other_thread() {
  const TASKS: usize = 400;
  for threads in [1, 2] {
    let runtime = runtime(threads);
    let executor = pool(&runtime, threads);
    let release = hold(&executor, threads);
    let (sender, received) = channel();
    (0..TASKS).for_each(|number| submit_number(&executor, &sender, number));

    runtime.shutdown_background();
    drop(release);
    (TASKS..2 * TASKS).for_each(|number| submit_number(&executor, &sender, number));
    let mut ran: Vec<_> = (0..2 * TASKS).map(|_| receive(&received, "every task runs")).collect();
    ran.sort_unstable();
    assert_eq!(ran, (0..2 * TASKS).collect::<Vec<_>>(), "{threads} workers: each task runs once");
  }
}

#[test]
fn an_executor_on_a_runtime_that_has_ended_runs_its_tasks() {
  let runtime = runtime(1);
  let handle = runtime.handle().clone();
  drop(runtime);
  let executor = tasks(&handle, 2, 32);
  let (sender, received) = channel();
  submit_number(&executor, &sender, 1);
  assert_eq!(receive(&received, "the task runs"), 1);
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
    match self.0.recv_timeout(dilated(WAIT * 2)) {
      | Ok(()) | Err(_) => {},
    }
  }
}

#[test]
fn a_panic_whose_payload_waits_for_the_next_task_does_not_hold_it_up() {
  let runtime = runtime(1);
  let pinned = TokioDispatcherExecutor::on_thread(&threads(runtime.handle(), "pinned", 32));
  for executor in [pool(&runtime, 1), Arc::new(pinned)] {
    let (release, released) = channel();
    let (sender, received) = channel();
    submit(&executor, move || panic::resume_unwind(Box::new(Waits(released))));
    submit(&executor, move || {
      match release.send(()) {
        | Ok(()) | Err(_) => {},
      }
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
    match released.recv() {
      | Ok(()) | Err(_) => {},
    }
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
    match released.recv() {
      | Ok(()) | Err(_) => {},
    }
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
  let executor = tasks(runtime.handle(), 1, 1);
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
    let executor = Arc::new(tasks(runtime.handle(), 1, limit));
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
  let executor = TokioDispatcherExecutor::on_thread(&threads(runtime.handle(), "system-pinned", 2));
  let (sender, received) = channel();
  let seen = Arc::new(Mutex::new(Vec::new()));
  for _ in 0..10 {
    let (sender, seen) = (sender.clone(), Arc::clone(&seen));
    submit(&executor, move || {
      let current = thread::current();
      seen.lock().expect("no test panics").push((current.id(), current.name().map(str::to_owned)));
      let spawned = Handle::current().spawn(async move { sender.send(()) });
      drop(spawned);
    });
  }
  for _ in 0..10 {
    receive(&received, "the task spawns on the runtime");
  }
  let seen = seen.lock().expect("no test panics");
  assert_eq!(seen[0].1.as_deref(), Some("system-pinned-1"));
  assert!(seen.iter().all(|thread| *thread == seen[0]), "{seen:?}");
  drop(seen);
  let queue = Arc::downgrade(&executor.queue);
  drop(executor);
  wait_until("the thread ends", || queue.upgrade().is_none());
}

/// All tasks wait for one another, so they can only end when each one has a thread.
#[test]
fn entered_threads_run_their_tasks_at_the_same_time_and_leave_the_runtime_its_worker() {
  const WORKERS: usize = 4;
  for runtime in one_worker_runtimes() {
    let executor = entered(&runtime, WORKERS);
    let release = hold(&executor, WORKERS);
    assert!(executor.is_at_full_throttle());
    let ran = runtime.block_on(async { Handle::current().spawn(async { "runs" }).await });
    assert_eq!(ran.expect("the task ends"), "runs", "the runtime goes on beside {WORKERS} blocked tasks");
    drop(release);
    let (sender, received) = channel();
    submit(&executor, move || drop(Handle::current().spawn(async move { sender.send(()) })));
    // The task of the runtime answers while the test drives it.
    runtime.block_on(async {
      while received.try_recv().is_err() {
        yield_now().await
      }
    });
  }
}

#[test]
fn a_later_task_unblocks_an_entered_worker_after_the_runtime_ends() {
  wait_for_later_task(false);
}

#[test]
fn a_later_task_unblocks_an_entered_worker_during_shutdown() {
  wait_for_later_task(true);
}

fn wait_for_later_task(shutdown: bool) {
  for runtime in one_worker_runtimes() {
    let executor = entered(&runtime, 2);
    let (started, starts) = channel();
    let (release, released) = channel();
    let (done, ends) = channel();
    submit(&executor, move || {
      started.send(()).expect("the test listens");
      match done.send(released.recv_timeout(dilated(WAIT))) {
        | Ok(()) | Err(_) => {},
      }
    });
    receive(&starts, "the first worker waits for the next task");
    let busy = shutdown.then(|| hold(&executor, 1));
    drop(runtime);
    submit(&executor, move || match release.send(()) {
      | Ok(()) | Err(_) => {},
    });
    if shutdown {
      executor.shutdown();
    }
    drop(busy);
    assert_eq!(ends.recv_timeout(dilated(WAIT * 2)), Ok(Ok(())), "shutdown during retirement: {shutdown}");
    executor.shutdown();
    wait_until("all workers leave", || executor.queue.is_over());
  }
}

#[test]
fn the_end_of_the_runtime_retires_the_entered_threads_and_starts_one_other() {
  const WORKERS: usize = 3;
  const TASKS: usize = 100;
  for runtime in one_worker_runtimes() {
    let executor = entered(&runtime, WORKERS);
    // The runtime has not polled the watch yet when the test is its only thread.
    drop(runtime);
    let (sender, received) = channel();
    (0..TASKS).for_each(|_| submit_name(&executor, &sender));
    let names: BTreeSet<_> = (0..TASKS).map(|_| receive(&received, "every task runs")).collect();
    assert_eq!(names, BTreeSet::from([Some("entered-4".to_owned())]), "one thread after the first {WORKERS}");

    let queue = Arc::downgrade(&executor.queue);
    drop(executor);
    wait_until("the other thread ends with the executor", || queue.upgrade().is_none());
    assert!(received.recv_timeout(dilated(QUIET)).is_err(), "no task runs twice");
  }
}

#[test]
fn an_executor_that_is_shut_down_first_starts_no_other_thread() {
  const WORKERS: usize = 3;
  const TASKS: usize = 100;
  for runtime in one_worker_runtimes() {
    let executor = entered(&runtime, WORKERS);
    let release = hold(&executor, WORKERS);
    let (sender, received) = channel();
    (0..TASKS).for_each(|_| submit_name(&executor, &sender));
    executor.shutdown();
    drop(runtime);
    drop(release);
    let names: BTreeSet<_> = (0..TASKS).filter_map(|_| receive(&received, "every task runs")).collect();
    let own = (1..=WORKERS).map(|number| format!("entered-{number}")).collect();
    assert!(names.is_subset(&own), "{names:?}");
    wait_until("the threads leave", || executor.queue.is_over());
    executor.execute(Runnable::new(|| {})).expect_err("a closed executor refuses");
  }
}

/// The queue closes after its workers have been told to leave, or has been closed before the
/// runtime drops them. Either way it has taken a task that none of them runs.
#[test]
fn a_closed_executor_runs_what_it_took_after_the_end_of_the_runtime() {
  for closes_first in [false, true] {
    let runtime = Builder::new_current_thread().build().expect("a runtime");
    let (executor, release) = if closes_first {
      (tasks(runtime.handle(), 2, 32), None)
    } else {
      let executor = entered(&runtime, 1);
      let release = hold(&executor, 1);
      (executor, Some(release))
    };
    let (sender, received) = channel();
    submit_name(&executor, &sender);
    if closes_first {
      executor.shutdown();
      drop(runtime);
    } else {
      drop(runtime);
      executor.shutdown();
    }
    drop(release);
    let name = if closes_first { "pool-1" } else { "entered-2" };
    assert_eq!(receive(&received, "the task runs").as_deref(), Some(name));
    wait_until("the thread leaves", || executor.queue.is_over());
  }
}

/// Reports when it is dropped, and what its executor says to another task then.
struct Dropped(Arc<TokioDispatcherExecutor>, Sender<bool>);

impl Drop for Dropped {
  fn drop(&mut self) {
    match self.1.send(self.0.execute(Runnable::new(|| {})).is_err()) {
      | Ok(()) | Err(_) => {},
    }
  }
}

/// The test is the only thread, and the system starts no other one.
#[test]
#[cfg_attr(not(unix), ignore = "the test harness has no thread for the test in the second process")]
fn without_another_thread_the_end_of_the_runtime_drops_what_waits_and_refuses_the_rest() {
  if !in_a_process_without_threads(
    "dispatcher::tokio_dispatcher_executor::tests::without_another_thread_the_end_of_the_runtime_drops_what_waits_and_refuses_the_rest",
  ) {
    return;
  }
  let runtime = Builder::new_current_thread().build().expect("a runtime");
  let executor = pool(&runtime, 2);
  let (dropped, drops) = channel();
  let ran = Arc::new(AtomicBool::new(false));
  for _ in 0..3 {
    let (probe, ran) = (Dropped(Arc::clone(&executor), dropped.clone()), Arc::clone(&ran));
    submit(&executor, move || {
      ran.store(true, Ordering::SeqCst);
      drop(probe);
    });
  }
  drop(runtime);
  assert_eq!(drops.try_iter().collect::<Vec<_>>(), [true; 3], "each task is dropped once, outside the lock");
  assert!(!ran.load(Ordering::SeqCst));
  assert!(executor.queue.is_over());
  executor.execute(Runnable::new(|| {})).expect_err("nobody is left to run a task");
}

#[test]
#[cfg_attr(not(unix), ignore = "the test harness has no thread for the test in the second process")]
fn an_executor_whose_threads_do_not_start_refuses_with_the_reason() {
  if !in_a_process_without_threads(
    "dispatcher::tokio_dispatcher_executor::tests::an_executor_whose_threads_do_not_start_refuses_with_the_reason",
  ) {
    return;
  }
  let runtime = Builder::new_current_thread().build().expect("a runtime");
  let pinned = TokioDispatcherExecutor::on_thread(&threads(runtime.handle(), "pinned", 32));
  for executor in [entered(&runtime, 3), pinned] {
    let Err(ExecutionFailure::Rejected(rejected)) = executor.execute(Runnable::new(|| {})) else {
      panic!("no thread runs the task");
    };
    let cause = rejected.cause().and_then(|cause| cause.downcast_ref::<Arc<io::Error>>());
    assert!(cause.is_some(), "the system gave a reason");
  }
}
