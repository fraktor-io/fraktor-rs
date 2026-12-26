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

//! Which caller hands a task to the execution context, and when.

use alloc::boxed::Box;
use alloc::string::String;
use alloc::vec::Vec;
use std::panic::{self, panic_any, AssertUnwindSafe};
use std::thread;

use fraktor_actor_port::{DispatcherExecutor, Runnable};
use portable_atomic::{AtomicUsize, Ordering};
use spin::Mutex;

use super::{ExecutionContextExecutor, Handing};
use crate::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
use crate::kernel::execution_host::{catch_unwind, context_id};
use crate::kernel::sync::Arc;

fn inline() -> ExecutionContextExecutor {
  ExecutionContextExecutor::new(Arc::new(InlineTaskExecutor::new()))
}

fn listed(executor: &ExecutionContextExecutor) -> usize {
  executor.handing.callers.with(|callers| callers.len())
}

/// The tasks that ran, each with the execution context that ran it.
type Ran = Vec<(&'static str, Option<usize>)>;

#[derive(Clone, Default)]
struct Trail(Arc<Mutex<Ran>>);

impl Trail {
  fn task(&self, name: &'static str) -> Runnable {
    let trail = self.clone();
    Runnable::new(move || trail.0.lock().push((name, context_id())))
  }

  fn ran(&self) -> Ran {
    self.0.lock().clone()
  }
}

/// `AbstractDispatcher.scala:618`: `ec.execute(command)` runs on the thread
/// that submits the task, whoever else is inside one (#2992).
#[test]
fn a_caller_runs_its_task_itself_while_another_one_is_inside_a_task() {
  let (executor, trail) = (inline(), Trail::default());
  let (inner, seen) = (executor.clone(), trail.clone());
  let inside = Runnable::new(move || {
    inner.execute(seen.task("mine")).unwrap();
    let other = thread::spawn(move || {
      inner.execute(seen.task("theirs")).unwrap();
      (context_id(), seen.ran())
    });
    let (there, ran_at_return) = other.join().unwrap();
    assert_eq!(ran_at_return, [("theirs", there)], "the other caller runs its own task, and only that");
  });
  executor.execute(inside).unwrap();
  assert_eq!(trail.ran()[1..], [("mine", context_id())], "the task that waited runs on its own caller");
  assert_eq!(listed(&executor), 0);
}

/// Runs each task on the stack of its caller, and notes how many were there at
/// once.
#[derive(Default)]
struct Stack {
  height: AtomicUsize,
  highest: AtomicUsize,
}

impl TaskExecutor for Stack {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    let height = self.height.fetch_add(1, Ordering::AcqRel) + 1;
    self.highest.fetch_max(height, Ordering::AcqRel);
    task();
    self.height.fetch_sub(1, Ordering::AcqRel);
  }
}

/// Submits the next task from inside, until `left` more have run.
fn chain(executor: ExecutionContextExecutor, ran: Arc<AtomicUsize>, left: usize) -> Runnable {
  Runnable::new(move || {
    ran.fetch_add(1, Ordering::AcqRel);
    if left > 0 {
      let next = chain(executor.clone(), ran, left - 1);
      executor.execute(next).unwrap();
    }
  })
}

/// `BatchingExecutor.scala:138-148`: a task submitted from inside another one
/// goes into the batch of the thread.
#[test]
fn a_task_submitted_from_inside_another_one_does_not_nest() {
  let (stack, ran) = (Arc::new(Stack::default()), Arc::new(AtomicUsize::new(0)));
  let context: Arc<dyn TaskExecutor> = Arc::clone(&stack) as Arc<dyn TaskExecutor>;
  let executor = ExecutionContextExecutor::new(context);
  executor.execute(chain(executor.clone(), Arc::clone(&ran), 100_000)).unwrap();
  assert_eq!(ran.load(Ordering::Acquire), 100_001, "all of them ran before the outermost call returned");
  assert_eq!(stack.highest.load(Ordering::Acquire), 1);
  assert_eq!(listed(&executor), 0);
}

/// An internal task asks this to learn whether it runs inline (#1229).
#[test]
fn only_the_caller_inside_a_task_is_handing_over() {
  let executor = inline();
  let inner = executor.clone();
  let inside = Runnable::new(move || {
    assert!(inner.is_handing_on_current_context());
    assert!(!thread::spawn(move || inner.is_handing_on_current_context()).join().unwrap());
  });
  executor.execute(inside).unwrap();
  assert!(!executor.is_handing_on_current_context());
}

#[test]
fn threads_that_ended_leave_nothing_behind() {
  let (executor, ran) = (inline(), Arc::new(AtomicUsize::new(0)));
  let threads: Vec<_> = (0..32)
    .map(|_| {
      let (executor, ran) = (executor.clone(), Arc::clone(&ran));
      thread::spawn(move || executor.execute(chain(executor.clone(), ran, 9)).unwrap())
    })
    .collect();
  for thread in threads {
    thread.join().unwrap();
  }
  assert_eq!((ran.load(Ordering::Acquire), listed(&executor)), (320, 0));
}

/// Panics with the next text instead of running the task, while it has one.
struct Failing(Mutex<Vec<&'static str>>);

impl TaskExecutor for Failing {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) {
    let failure = self.0.lock().pop();
    match failure {
      | Some(failure) => panic_any(failure),
      | None => task(),
    }
  }
}

/// `BatchingExecutor.scala:77-84, 91-95`: a batch submits what is left of it
/// again and then throws.
#[test]
fn a_panic_of_the_context_does_not_strand_the_tasks_behind_it() {
  let (failing, trail) = (Arc::new(Failing(Mutex::default())), Trail::default());
  let context: Arc<dyn TaskExecutor> = Arc::clone(&failing) as Arc<dyn TaskExecutor>;
  let executor = ExecutionContextExecutor::new(context);
  let (inner, seen) = (executor.clone(), trail.clone());
  let inside = Runnable::new(move || {
    failing.0.lock().extend(["the second panic", "the first panic"]);
    for name in ["lost", "lost as well", "behind them"] {
      inner.execute(seen.task(name)).unwrap();
    }
  });
  let failure = catch_unwind(|| executor.execute(inside)).expect_err("the panic reaches the outermost caller");
  assert_eq!(failure.downcast_ref::<&str>(), Some(&"the first panic"));
  assert_eq!(trail.ran(), [("behind them", context_id())]);
  assert_eq!(listed(&executor), 0);
  executor.execute(trail.task("the next one")).unwrap();
  assert_eq!(trail.ran()[1..], [("the next one", context_id())]);
}

/// Asks for the list when it is dropped, as a task that submits another one
/// from its `Drop` would.
struct AsksWhenDropped {
  executor: ExecutionContextExecutor,
  answers: Arc<Mutex<Vec<bool>>>,
}

impl Drop for AsksWhenDropped {
  fn drop(&mut self) {
    self.answers.lock().push(self.executor.is_handing_on_current_context());
  }
}

/// The hosts of builds without the standard library catch nothing
/// (`ExecutionHost::catch`): a panic of the context leaves `execute` at once.
/// It must not leave the caller listed, or its next tasks would wait for ever.
#[test]
fn a_panic_that_the_host_does_not_catch_leaves_no_caller_listed() {
  let on_a_host_that_catches_nothing = thread::Builder::new().name(String::from("catches-nothing"));
  let test = on_a_host_that_catches_nothing.spawn(|| {
    let (failing, trail, answers) = (Arc::new(Failing(Mutex::default())), Trail::default(), Arc::default());
    let executor = ExecutionContextExecutor::new(Arc::clone(&failing) as Arc<dyn TaskExecutor>);
    let (inner, seen) = (executor.clone(), trail.clone());
    let waits = AsksWhenDropped { executor: executor.clone(), answers: Arc::clone(&answers) };
    let inside = Runnable::new(move || {
      failing.0.lock().push("the context panics");
      inner.execute(seen.task("lost")).unwrap();
      inner.execute(Runnable::new(move || drop(waits))).unwrap();
      inner.execute(seen.task("behind it")).unwrap();
    });
    let failure = panic::catch_unwind(AssertUnwindSafe(|| executor.execute(inside))).expect_err("nobody caught it");
    assert_eq!(failure.downcast_ref::<&str>(), Some(&"the context panics"));
    assert_eq!(listed(&executor), 0, "the unwind took the caller off the list");
    assert_eq!(*answers.lock(), [false], "what waited was dropped after that, outside of the lock");
    executor.execute(trail.task("the next one")).unwrap();
    assert_eq!(trail.ran(), [("the next one", context_id())], "it ran before `execute` returned, and nothing else did");
    assert_eq!(listed(&executor), 0);
  });
  test.unwrap().join().unwrap();
}

/// A host that cannot tell contexts apart (`ExecutionHost::context_id`) has one
/// caller, whose tasks still do not nest.
#[test]
fn callers_without_a_name_are_one_caller() {
  let (handing, trail) = (Handing::new(), Trail::default());
  let first = handing.enter(None, trail.task("the first")).expect("nobody hands over yet");
  assert!(handing.enter(None, trail.task("the second")).is_none());
  assert!(handing.enter(Some(1), trail.task("of a named caller")).is_some());
  assert!((handing.lists(None), handing.lists(Some(2))) == (true, false));
  first.run();
  handing.next(None).expect("the second waits").run();
  assert!(handing.next(None).is_none() && !handing.lists(None));
  assert_eq!(trail.ran().into_iter().map(|(name, _)| name).collect::<Vec<_>>(), ["the first", "the second"]);
}
