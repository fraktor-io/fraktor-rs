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

use fraktor_actor_port::{thread::NoThread, ExecutionFailure, RejectedExecution, Runnable};
use std::{
  env,
  future::Future,
  mem,
  panic::panic_any,
  pin::Pin,
  process::Command,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  task::{Context, Poll, Waker},
  time::Duration,
};

use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_persistence_tck::{drive_port_future, file_dispatcher};
use fraktor_persistence_testkit::dilated;

use super::{BlockingPortFuture, DROPPED_BY_DISPATCHER};
use crate::driver::SerializedFileWork;

#[test]
fn cancellation_does_not_wait_for_a_stuck_task() {
  // Dropped last, after the task is released: its system must not end inside `poll` with the task stuck.
  let dispatcher = file_dispatcher();
  let (started_tx, started_rx) = mpsc::channel::<()>();
  let (release_tx, release_rx) = mpsc::channel::<()>();

  let fut = BlockingPortFuture::new(
    Arc::clone(&dispatcher),
    move || {
      match started_tx.send(()) {
        | Ok(()) | Err(_) => {},
      }
      match release_rx.recv() {
        | Ok(()) | Err(_) => {},
      }
      42usize
    },
    |_| 0usize,
  );

  let outcome = drive_port_future(fut, dilated(Duration::from_millis(20)));
  assert_eq!(outcome, None, "timeout must return without waiting for the blocked task");
  started_rx.recv_timeout(dilated(Duration::from_secs(2))).expect("task started before cancellation");
  release_tx.send(()).expect("the task waits for this");
}

#[test]
fn panicking_task_completes_with_error_and_keeps_the_line_going() {
  let executor: Arc<dyn TaskExecutor> = Arc::new(SerializedFileWork::new(file_dispatcher()));
  let timeout = dilated(Duration::from_secs(2));

  let panicking =
    BlockingPortFuture::new(Arc::clone(&executor), || -> Result<usize, String> { panic!("worker boom") }, Err);
  let first = drive_port_future(panicking, timeout).expect("panicking future must complete");
  assert_eq!(first, Err("worker boom".to_owned()));

  let follow_up = BlockingPortFuture::new(executor, || Ok::<usize, String>(7), Err);
  let second = drive_port_future(follow_up, timeout).expect("follow-up future must complete");
  assert_eq!(second, Ok(7));
}

/// Refuses its tasks as a dispatcher of an actor system does.
struct Refusing;

impl TaskExecutor for Refusing {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    Err(RejectedExecution::new(Runnable::from_boxed(task)).into())
  }
}

#[test]
fn a_task_that_the_dispatcher_drops_fails_its_future() {
  let refusing: Arc<dyn TaskExecutor> = Arc::new(Refusing);
  let in_line: Arc<dyn TaskExecutor> = Arc::new(SerializedFileWork::new(Arc::clone(&refusing)));
  for executor in [refusing, Arc::clone(&in_line), in_line] {
    let refused = BlockingPortFuture::new(executor, || Ok::<usize, String>(7), Err);
    let outcome = drive_port_future(refused, dilated(Duration::from_secs(2)));
    assert_eq!(outcome, Some(Err(DROPPED_BY_DISPATCHER.to_owned())));
  }
}

/// Panics before it takes a task, as an execution context of the user may.
struct Panicking;

impl TaskExecutor for Panicking {
  fn execute(&self, _task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    panic!("the context takes no task");
  }
}

#[test]
fn a_panic_of_the_dispatcher_fails_the_future_and_does_not_reach_the_caller() {
  let panicking: Arc<dyn TaskExecutor> = Arc::new(Panicking);
  let in_line: Arc<dyn TaskExecutor> = Arc::new(SerializedFileWork::new(Arc::clone(&panicking)));
  for executor in [panicking, Arc::clone(&in_line), in_line] {
    let refused = BlockingPortFuture::new(executor, || Ok::<usize, String>(7), Err);
    let outcome = drive_port_future(refused, dilated(Duration::from_secs(2)));
    assert_eq!(outcome, Some(Err(DROPPED_BY_DISPATCHER.to_owned())));
  }
}

/// Queues its first task, and panics on every later one.
#[derive(Default)]
struct PanicsAfterFirst(Mutex<Option<Task>>, AtomicBool);

impl TaskExecutor for PanicsAfterFirst {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    assert!(!self.1.swap(true, Ordering::AcqRel), "the context takes no other task");
    *self.0.lock().expect("queue lock") = Some(task);
    Ok(())
  }
}

/// The end of a sweep submits the next one from a `drop`.
#[test]
fn a_panic_of_the_dispatcher_on_the_next_sweep_fails_the_futures_left() {
  let dispatcher = Arc::new(PanicsAfterFirst::default());
  let in_line: Arc<dyn TaskExecutor> = Arc::new(SerializedFileWork::new(dispatcher.clone()));
  let mut context = Context::from_waker(Waker::noop());
  let mut futures: Vec<_> = (0..3)
    .map(|value| BlockingPortFuture::new(Arc::clone(&in_line), move || Ok::<usize, String>(value), Err))
    .collect();
  for future in &mut futures {
    assert!(Pin::new(future).poll(&mut context).is_pending());
  }
  let sweep = dispatcher.0.lock().expect("queue lock").take().expect("a queued sweep");
  sweep();
  let outcomes: Vec<_> = futures.iter_mut().map(|future| Pin::new(future).poll(&mut context)).collect();
  let dropped = || Poll::Ready(Err(DROPPED_BY_DISPATCHER.to_owned()));
  assert_eq!(outcomes, [Poll::Ready(Ok(0)), dropped(), dropped()]);
}

type Task = Box<dyn FnOnce() + Send>;

/// Keeps its first task in a queue, and runs every later one on the calling thread.
#[derive(Default)]
struct QueuesFirst {
  first: Mutex<Option<Task>>,
  queued: AtomicBool,
}

impl TaskExecutor for QueuesFirst {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    if self.queued.swap(true, Ordering::AcqRel) {
      task();
    } else {
      *self.first.lock().expect("queue lock") = Some(task);
    }
    Ok(())
  }
}

#[test]
fn a_dropped_sweep_does_not_drop_the_task_of_the_accepted_sweep_after_it() {
  let dispatcher = Arc::new(QueuesFirst::default());
  let in_line = SerializedFileWork::new(Arc::clone(&dispatcher) as Arc<dyn TaskExecutor>);
  let (ran_tx, ran_rx) = mpsc::channel::<&str>();
  for name in ["dropped", "accepted"] {
    let ran = ran_tx.clone();
    in_line.execute(Box::new(move || ran.send(name).expect("receiver"))).expect("the executor takes the task");
  }

  // The dispatcher drops the queued sweep after its `execute` returned, so the end of that sweep
  // submits the next one, which runs before the drop returns.
  let sweep = mem::take(&mut *dispatcher.first.lock().expect("queue lock")).expect("a queued sweep");
  drop(sweep);

  assert_eq!(ran_rx.try_iter().collect::<Vec<_>>(), ["accepted"]);
}

/// Keeps its tasks without a thread, and records what it has to report.
#[derive(Default)]
struct WithoutThread {
  kept: Mutex<Vec<Task>>,
  reports: Mutex<Vec<Option<String>>>,
}

impl TaskExecutor for WithoutThread {
  fn execute(&self, task: Task) -> Result<(), ExecutionFailure> {
    self.kept.lock().expect("kept lock").push(task);
    Err(NoThread::new("none is left".into()).into())
  }

  fn report_failure(&self, message: Option<&str>) {
    self.reports.lock().expect("reports lock").push(message.map(str::to_owned));
  }
}

/// No dispatcher logs a missing thread (`Dispatcher.scala:103-118`), so the future has it reported.
/// The work is not lost.
#[test]
fn a_task_kept_without_a_thread_is_reported_and_completes_its_future_later() {
  let threadless = Arc::new(WithoutThread::default());
  let direct: Arc<dyn TaskExecutor> = threadless.clone();
  let in_line: Arc<dyn TaskExecutor> = Arc::new(SerializedFileWork::new(Arc::clone(&direct)));
  for executor in [direct, in_line] {
    let mut kept = BlockingPortFuture::new(executor, || Ok::<usize, String>(7), Err);
    let mut context = Context::from_waker(Waker::noop());
    assert!(Pin::new(&mut kept).poll(&mut context).is_pending());
    let reports = mem::take(&mut *threadless.reports.lock().expect("reports lock"));
    assert_eq!(reports, [Some("unable to start a thread: none is left".to_owned())]);

    let task = threadless.kept.lock().expect("kept lock").pop().expect("the dispatcher keeps the task");
    task();
    assert_eq!(Pin::new(&mut kept).poll(&mut context), Poll::Ready(Ok(7)));
  }
}

/// Panics before it takes a task, and again when it has a failure to report.
struct PanickingWithItsLog;

impl TaskExecutor for PanickingWithItsLog {
  fn execute(&self, _task: Task) -> Result<(), ExecutionFailure> {
    panic!("the context takes no task");
  }

  fn report_failure(&self, message: Option<&str>) {
    panic!("the log handler failed at <{}>", message.unwrap_or_default());
  }
}

struct BreaksWhenDropped;

impl Drop for BreaksWhenDropped {
  fn drop(&mut self) {
    panic!("the task broke");
  }
}

/// The panic of the dispatcher drops the sweep, and a second panic that left that drop would abort
/// the process.
#[test]
fn a_report_that_panics_while_a_sweep_is_dropped_does_not_abort() {
  let in_line = SerializedFileWork::new(Arc::new(PanickingWithItsLog));
  let held = BreaksWhenDropped;
  assert!(in_line.execute(Box::new(move || drop(held))).is_ok());

  let (ran_tx, ran_rx) = mpsc::channel::<()>();
  assert!(in_line.execute(Box::new(move || ran_tx.send(()).expect("receiver"))).is_ok());
  assert!(ran_rx.recv().is_err(), "the next task is dropped as well, and not kept");
}

/// What a panic carries. Its drop panics as well.
struct LoudPayload;

impl Drop for LoudPayload {
  fn drop(&mut self) {
    panic!("the payload broke");
  }
}

/// Panics before it takes a task, and with a [`LoudPayload`] when it has a failure to report.
struct PanickingWithItsLoudLog;

impl TaskExecutor for PanickingWithItsLoudLog {
  fn execute(&self, _task: Task) -> Result<(), ExecutionFailure> {
    panic!("the context takes no task");
  }

  fn report_failure(&self, _message: Option<&str>) {
    panic_any(LoudPayload);
  }
}

const IN_CHILD: &str = "FRAKTOR_BLOCKING_PORT_FUTURE_CHILD";

/// Runs `body` in a child process of this binary, which must come to its end by itself: two panics
/// at once end the process.
fn in_a_child_process(name: &str, body: impl FnOnce()) {
  if env::var_os(IN_CHILD).is_some() {
    return body();
  }
  let (_, module) = module_path!().split_once("::").expect("a module of the test binary");
  let path = format!("{module}::{name}");
  let output = Command::new(env::current_exe().expect("the path of this test binary"))
    .args(["--exact", &path, "--nocapture"])
    .env(IN_CHILD, "1")
    .output()
    .expect("the test binary runs again");
  let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
  assert!(output.status.success(), "{name} ended with {}:\n{stdout}\n{stderr}", output.status);
  assert!(stdout.contains("1 passed"), "the child ran no test:\n{stdout}\n{stderr}");
}

/// The panic of the dispatcher drops the sweep. What its report panics with is dropped there too,
/// and a panic of that drop must not leave it either.
#[test]
fn a_loud_report_while_a_sweep_is_dropped_does_not_abort() {
  in_a_child_process("a_loud_report_while_a_sweep_is_dropped_does_not_abort", || {
    let in_line = SerializedFileWork::new(Arc::new(PanickingWithItsLoudLog));
    let held = BreaksWhenDropped;
    assert!(in_line.execute(Box::new(move || drop(held))).is_ok());

    let (ran_tx, ran_rx) = mpsc::channel::<()>();
    assert!(in_line.execute(Box::new(move || ran_tx.send(()).expect("receiver"))).is_ok());
    assert!(ran_rx.recv().is_err(), "the next task is dropped as well, and not kept");
  });
}

/// Panics with a [`LoudPayload`] before it takes a task.
struct LoudDispatcher;

impl TaskExecutor for LoudDispatcher {
  fn execute(&self, _task: Task) -> Result<(), ExecutionFailure> {
    panic_any(LoudPayload);
  }
}

#[test]
fn a_loud_panic_of_the_dispatcher_does_not_reach_the_caller_of_the_line() {
  let in_line = SerializedFileWork::new(Arc::new(LoudDispatcher));
  for _ in 0..2 {
    let (ran_tx, ran_rx) = mpsc::channel::<()>();
    assert!(in_line.execute(Box::new(move || ran_tx.send(()).expect("receiver"))).is_ok());
    assert!(ran_rx.recv().is_err(), "the task is dropped, and not kept");
  }
}

#[test]
fn a_loud_panic_of_the_dispatcher_fails_the_future_and_does_not_reach_the_poll() {
  let refused = BlockingPortFuture::new(Arc::new(LoudDispatcher), || Ok::<usize, String>(7), Err);
  let outcome = drive_port_future(refused, dilated(Duration::from_secs(2)));
  assert_eq!(outcome, Some(Err(DROPPED_BY_DISPATCHER.to_owned())));
}

/// A future that nobody completes would wait forever.
#[test]
fn a_loud_panic_of_the_work_fails_its_future() {
  let work = || -> Result<usize, String> { panic_any(LoudPayload) };
  let timeout = dilated(Duration::from_secs(2));
  let failure = || Some(Err("blocking I/O task panicked".to_owned()));
  assert_eq!(drive_port_future(BlockingPortFuture::new(file_dispatcher(), work, Err), timeout), failure());
  assert_eq!(drive_port_future(BlockingPortFuture::in_place(work, Err), timeout), failure());
}

/// A value of the user. Its drop counts and panics.
struct Held(Arc<AtomicUsize>);

/// Captures the value in the closure that calls this.
const fn keep(_: &Held) {}

impl Drop for Held {
  fn drop(&mut self) {
    self.0.fetch_add(1, Ordering::AcqRel);
    panic!("the drop of a value panics (expected)");
  }
}

type Make = fn(Box<dyn FnOnce() -> usize + Send>, Box<dyn FnOnce(String) -> usize + Send>) -> BlockingPortFuture<usize>;

fn on_the_dispatcher(
  action: Box<dyn FnOnce() -> usize + Send>,
  on_failure: Box<dyn FnOnce(String) -> usize + Send>,
) -> BlockingPortFuture<usize> {
  BlockingPortFuture::new(file_dispatcher(), action, on_failure)
}

fn in_place(
  action: Box<dyn FnOnce() -> usize + Send>,
  on_failure: Box<dyn FnOnce(String) -> usize + Send>,
) -> BlockingPortFuture<usize> {
  BlockingPortFuture::in_place(action, on_failure)
}

/// Nobody polls the future, which drops the work and the handler of its failure (#4157).
#[test]
fn an_unpolled_future_drops_both_of_its_functions() {
  in_a_child_process("an_unpolled_future_drops_both_of_its_functions", || {
    for make in [on_the_dispatcher as Make, in_place as Make] {
      let dropped = Arc::new(AtomicUsize::new(0));
      let (work, handler) = (Held(Arc::clone(&dropped)), Held(Arc::clone(&dropped)));
      let work = move || {
        keep(&work);
        7
      };
      let handler = move |_| {
        keep(&handler);
        0
      };
      drop(make(Box::new(work), Box::new(handler)));
      assert_eq!(dropped.load(Ordering::Acquire), 2, "each function goes once");
    }
  });
}

/// The handler of the failure goes unused, and the future has the result all the same (#4157).
#[test]
fn a_loud_drop_of_the_failure_handler_keeps_the_result() {
  for make in [on_the_dispatcher as Make, in_place as Make] {
    let dropped = Arc::new(AtomicUsize::new(0));
    let handler = Held(Arc::clone(&dropped));
    let handler = move |_| {
      keep(&handler);
      0
    };
    let outcome = drive_port_future(make(Box::new(|| 7), Box::new(handler)), dilated(Duration::from_secs(2)));
    assert_eq!((outcome, dropped.load(Ordering::Acquire)), (Some(7), 1));
  }
}
