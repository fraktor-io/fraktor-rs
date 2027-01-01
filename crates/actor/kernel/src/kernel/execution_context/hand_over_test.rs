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

//! What becomes of a task that is offered to an executor.

use alloc::boxed::Box;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use fraktor_actor_port::{thread::NoThread, ExecutionFailure, RejectedExecution, Runnable};
use std::thread;

use portable_atomic::{AtomicUsize, Ordering};
use spin::Mutex;

use super::{offer, Offer};
use crate::kernel::actor::scheduler::TaskExecutor;
use crate::kernel::execution_host::effective_context_id;
use crate::kernel::sync::Arc;

type Job = Box<dyn FnOnce() + Send>;

/// An executor that does with a job what the test says.
struct Scripted {
  does: fn(&Self, Job),
  kept: Mutex<Vec<Job>>,
  reported: Mutex<Vec<Option<String>>>,
}

impl TaskExecutor for Scripted {
  fn execute(&self, job: Job) -> Result<(), ExecutionFailure> {
    (self.does)(self, job);
    Ok(())
  }

  fn report_failure(&self, message: Option<&str>) {
    self.reported.lock().push(message.map(ToString::to_string));
  }
}

/// The contexts that ran a task, and how often it was dropped.
#[derive(Default)]
struct Trail {
  ran: Mutex<Vec<Option<usize>>>,
  dropped: AtomicUsize,
}

impl Trail {
  fn ran(&self) -> Vec<Option<usize>> {
    self.ran.lock().clone()
  }

  fn dropped(&self) -> usize {
    self.dropped.load(Ordering::Acquire)
  }
}

struct Task(Arc<Trail>);

impl Task {
  fn run(self) {
    self.0.ran.lock().push(effective_context_id(None));
  }
}

impl Drop for Task {
  fn drop(&mut self) {
    self.0.dropped.fetch_add(1, Ordering::AcqRel);
  }
}

fn offered(does: fn(&Scripted, Job)) -> (Arc<Scripted>, Arc<Trail>, Offer<Task>) {
  let scripted = Arc::new(Scripted { does, kept: Mutex::default(), reported: Mutex::default() });
  let executor: Arc<dyn TaskExecutor> = Arc::from(Box::new(Arc::clone(&scripted)) as Box<dyn TaskExecutor>);
  let trail = Arc::new(Trail::default());
  let offer = offer(&executor, Task(Arc::clone(&trail)), Task::run);
  (scripted, trail, offer)
}

fn keep(executor: &Scripted, job: Job) {
  executor.kept.lock().push(job);
}

fn run_elsewhere(_executor: &Scripted, job: Job) {
  thread::spawn(job).join().expect("the job runs on another thread");
}

fn kept(executor: &Scripted) -> Job {
  executor.kept.lock().pop().expect("the executor kept the job")
}

#[test]
fn a_task_that_the_executor_keeps_runs_with_it() {
  let (executor, trail, offer) = offered(keep);
  assert!(matches!(offer, Offer::Taken));
  assert_eq!((trail.ran(), trail.dropped()), (Vec::new(), 0));

  // The stack is another one, although the thread is the same.
  kept(&executor)();
  assert_eq!((trail.ran(), trail.dropped()), (Vec::from([effective_context_id(None)]), 1));

  let (executor, trail, _) = offered(keep);
  drop(kept(&executor));
  assert_eq!((trail.ran(), trail.dropped()), (Vec::new(), 1), "the task goes with its job");
}

/// `CallingThreadDispatcher.scala:248`.
#[test]
fn a_task_that_would_run_on_the_stack_of_the_caller_comes_back() {
  let (_, trail, offer) = offered(|_, job| job());
  assert!(matches!(offer, Offer::Here(_)));
  assert_eq!((trail.ran(), trail.dropped()), (Vec::new(), 0));
}

#[test]
fn a_task_may_run_on_another_thread_before_execute_returns() {
  let (_, trail, offer) = offered(run_elsewhere);
  assert!(matches!(offer, Offer::Taken));
  assert_eq!((trail.ran().len(), trail.dropped()), (1, 1));
  assert_ne!(trail.ran(), [effective_context_id(None)]);
}

#[test]
fn a_task_that_the_executor_drops_at_once_comes_back() {
  let (_, trail, offer) = offered(|_, job| drop(job));
  assert!(matches!(offer, Offer::Dropped(_)));
  assert_eq!((trail.ran(), trail.dropped()), (Vec::new(), 0));
}

/// `Dispatcher.scala:103-118`: `executeTask` throws at the caller.
#[test]
fn a_refused_task_comes_back_with_the_refusal() {
  let refuses: [fn(&Scripted, Job); 2] = [
    |_, _| panic!("no thread"),
    |executor, job| {
      keep(executor, job);
      panic!("no thread");
    },
  ];
  for does in refuses {
    let (executor, trail, offer) = offered(does);
    let Offer::Refused(task, refusal) = offer else {
      panic!("the executor refused the task");
    };
    assert_eq!(refusal.into_parts().0.as_deref(), Some("no thread"));
    assert!(executor.reported.lock().is_empty(), "the caller has the refusal");

    // A job that the executor kept all the same has no task any more.
    if let Some(job) = executor.kept.lock().pop() {
      job();
    }
    assert_eq!((trail.ran(), trail.dropped()), (Vec::new(), 0));
    drop(task);
  }
}

#[test]
fn an_executor_that_fails_after_its_part_reports_that_itself() {
  let (executor, trail, offer) = offered(|_, job| {
    job();
    panic!("the executor broke");
  });
  assert!(matches!(offer, Offer::Here(_)));
  assert_eq!((trail.ran(), trail.dropped()), (Vec::new(), 0));
  assert_eq!(executor.reported.lock().as_slice(), [Some(String::from("the executor broke"))]);

  let (executor, trail, offer) = offered(|executor, job| {
    run_elsewhere(executor, job);
    panic!("the executor broke");
  });
  assert!(matches!(offer, Offer::Taken));
  assert_eq!((trail.ran().len(), trail.dropped()), (1, 1));
  assert_eq!(executor.reported.lock().as_slice(), [Some(String::from("the executor broke"))]);
}

/// Refuses its jobs, or keeps them without a thread.
#[derive(Default)]
struct Failing {
  keeps: bool,
  kept: Mutex<Vec<Job>>,
}

impl TaskExecutor for Failing {
  fn execute(&self, job: Job) -> Result<(), ExecutionFailure> {
    if self.keeps {
      self.kept.lock().push(job);
      return Err(NoThread::new("none is left".into()).into());
    }
    Err(RejectedExecution::new(Runnable::from_boxed(job)).into())
  }
}

#[test]
fn a_task_comes_back_from_an_executor_that_returns_a_failure() {
  for (keeps, text) in [(false, "the executor refused the task"), (true, "unable to start a thread: none is left")] {
    let failing = Arc::new(Failing { keeps, kept: Mutex::default() });
    let executor: Arc<dyn TaskExecutor> = Arc::from(Box::new(Arc::clone(&failing)) as Box<dyn TaskExecutor>);
    let trail = Arc::new(Trail::default());

    let Offer::Refused(task, failure) = offer(&executor, Task(Arc::clone(&trail)), Task::run) else {
      panic!("the executor failed");
    };
    assert_eq!(failure.into_parts().0.as_deref(), Some(text));
    if let Some(job) = failing.kept.lock().pop() {
      job();
    }
    assert_eq!((trail.ran(), trail.dropped()), (Vec::new(), 0), "the task came back");
    drop(task);
  }
}
