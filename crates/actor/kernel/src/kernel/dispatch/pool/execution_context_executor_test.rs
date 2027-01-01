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
use core::time::Duration;
use std::panic::{self, panic_any, AssertUnwindSafe};
use std::thread;

use fraktor_actor_port::{
  DispatcherExecutor, ExecutionFailure, RejectedExecution, Runnable, WakeSignal, WakeSignalFactory,
};
use portable_atomic::{AtomicUsize, Ordering};
use spin::Mutex;

use super::{ExecutionContextExecutor, Handing};
use crate::kernel::actor::actor_ref::ActorRef;
use crate::kernel::actor::actor_system::coordinated_shutdown::settings::{
  CoordinatedShutdownConfig, CoordinatedShutdownSettings,
};
use crate::kernel::actor::actor_system::ActorSystem;
use crate::kernel::actor::dispatch_settings::DispatchSettings;
use crate::kernel::actor::scheduler::{InlineTaskExecutor, TaskExecutor};
use crate::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use crate::kernel::actor::supervision::ActorError;
use crate::kernel::actor::{Actor, ActorContext, Props};
use crate::kernel::dispatch::{DispatcherPrerequisites, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use crate::kernel::execution_host::{catch_unwind, effective_context_id};
use crate::kernel::message::Message;
use crate::kernel::sync::{Arc, OwnerRecord, SpinLockFactory};
use crate::kernel::tests::{report_that_leaves, ChannelBoundary, CondvarSignal};

mod execution_context_refusal_mbt_test;

impl ExecutionContextExecutor {
  /// Keeps `task` as one that its caller submits while it hands another one over.
  pub(crate) fn keep_waiting(&self, task: Runnable) {
    let caller = OwnerRecord::caller();
    if !self.handing.lists(caller) {
      drop(self.handing.enter(caller, Runnable::new(|| {})));
    }
    assert!(self.handing.enter(caller, task).is_none(), "the task waits for the outermost call");
  }
}

fn inline() -> ExecutionContextExecutor {
  ExecutionContextExecutor::new(Arc::new(InlineTaskExecutor::new()), &SpinLockFactory)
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
    Runnable::new(move || trail.0.lock().push((name, effective_context_id(None))))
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
      (effective_context_id(None), seen.ran())
    });
    let (there, ran_at_return) = other.join().unwrap();
    assert_eq!(ran_at_return, [("theirs", there)], "the other caller runs its own task, and only that");
  });
  executor.execute(inside).unwrap();
  assert_eq!(trail.ran()[1..], [("mine", effective_context_id(None))], "the task that waited runs on its own caller");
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
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    let height = self.height.fetch_add(1, Ordering::AcqRel) + 1;
    self.highest.fetch_max(height, Ordering::AcqRel);
    task();
    self.height.fetch_sub(1, Ordering::AcqRel);
    Ok(())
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
  let executor = ExecutionContextExecutor::new(context, &SpinLockFactory);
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
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    let failure = self.0.lock().pop();
    match failure {
      | Some(failure) => panic_any(failure),
      | None => task(),
    }
    Ok(())
  }
}

/// `BatchingExecutor.scala:77-84, 91-95`: a batch submits what is left of it
/// again and then throws.
#[test]
fn a_panic_of_the_context_does_not_strand_the_tasks_behind_it() {
  let (failing, trail) = (Arc::new(Failing(Mutex::default())), Trail::default());
  let context: Arc<dyn TaskExecutor> = Arc::clone(&failing) as Arc<dyn TaskExecutor>;
  let executor = ExecutionContextExecutor::new(context, &SpinLockFactory);
  let (inner, seen) = (executor.clone(), trail.clone());
  let inside = Runnable::new(move || {
    failing.0.lock().extend(["the second panic", "the first panic"]);
    for name in ["lost", "lost as well", "behind them"] {
      inner.execute(seen.task(name)).unwrap();
    }
  });
  let failure = catch_unwind(|| executor.execute(inside)).expect_err("the panic reaches the outermost caller");
  assert_eq!(failure.downcast_ref::<&str>(), Some(&"the first panic"));
  assert_eq!(trail.ran(), [("behind them", effective_context_id(None))]);
  assert_eq!(listed(&executor), 0);
  executor.execute(trail.task("the next one")).unwrap();
  assert_eq!(trail.ran()[1..], [("the next one", effective_context_id(None))]);
}

/// Runs `test` on a host that catches nothing, as those of builds without the
/// standard library (`ExecutionHost::catch`): a panic of the context leaves
/// `execute` at once.
fn on_a_host_that_catches_nothing(test: impl FnOnce() + Send + 'static) {
  thread::Builder::new().name(String::from("catches-nothing")).spawn(test).unwrap().join().unwrap();
}

/// `BatchingExecutor.scala:77-84, 91-95`: what is left of the batch is
/// submitted again also when the panic leaves at once. The caller does not stay
/// listed either, or its next tasks would wait for ever.
#[test]
fn a_panic_that_the_host_does_not_catch_strands_no_task_behind_it() {
  on_a_host_that_catches_nothing(|| {
    let (failing, trail) = (Arc::new(Failing(Mutex::default())), Trail::default());
    let executor = ExecutionContextExecutor::new(Arc::clone(&failing) as Arc<dyn TaskExecutor>, &SpinLockFactory);
    let (inner, seen) = (executor.clone(), trail.clone());
    let inside = Runnable::new(move || {
      failing.0.lock().push("the context panics");
      inner.execute(seen.task("lost")).unwrap();
      let (nested, sees) = (inner.clone(), seen.clone());
      let submits_another = Runnable::new(move || {
        nested.execute(sees.task("from inside")).unwrap();
        sees.task("behind it").run();
      });
      inner.execute(submits_another).unwrap();
    });
    let failure = panic::catch_unwind(AssertUnwindSafe(|| executor.execute(inside))).expect_err("nobody caught it");
    assert_eq!(failure.downcast_ref::<&str>(), Some(&"the context panics"));
    assert_eq!(trail.ran(), [("behind it", effective_context_id(None)), ("from inside", effective_context_id(None))]);
    assert_eq!(listed(&executor), 0, "the unwind took the caller off the list");
    executor.execute(trail.task("the next one")).unwrap();
    assert_eq!(trail.ran()[2..], [("the next one", effective_context_id(None))], "it ran before `execute` returned");
    assert_eq!(listed(&executor), 0);
  });
}

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

/// Sends to each of its receivers, and then has the context panic at the first
/// run that it caused. An actor without receivers only counts.
struct Sends {
  receivers: Vec<ActorRef>,
  failing: Arc<Failing>,
  handled: Arc<AtomicUsize>,
}

impl Actor for Sends {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.handled.fetch_add(1, Ordering::AcqRel);
    for receiver in &self.receivers {
      context.tell(receiver, ());
    }
    if !self.receivers.is_empty() {
      self.failing.0.lock().push("the context panics");
    }
    Ok(())
  }
}

/// A mailbox submits no second run while one is submitted
/// (`Dispatcher.scala:146-171`, `Mailbox.scala:262-272`). So an actor whose
/// submitted run is dropped never handles a message again.
#[test]
fn an_actor_whose_run_waited_behind_an_uncaught_panic_handles_its_next_message() {
  on_a_host_that_catches_nothing(|| {
    let failing = Arc::new(Failing(Mutex::default()));
    let context = BootstrapSetup::new().with_default_execution_context(Arc::clone(&failing) as Arc<dyn TaskExecutor>);
    let prerequisites = DispatcherPrerequisites::new(Arc::new(CondvarSignals));
    // The actor that the context panics at never stops, so nothing waits for the
    // end of the system.
    let shutdown =
      CoordinatedShutdownConfig { close_actor_system_timeout: Duration::from_millis(1), ..Default::default() };
    let shutdown = CoordinatedShutdownSettings::try_from(shutdown).expect("a valid configuration");
    // The boundary has no threads for the internal dispatcher.
    let mut internal_is_default = DispatchSettings::new();
    internal_is_default.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
    let setup = ActorSystemSetup::empty()
      .with_setup(prerequisites)
      .with_setup(context)
      .with_setup(shutdown)
      .with_setup(internal_is_default);
    let mut system = ActorSystem::with_setup("UncaughtContextPanic", Arc::new(ChannelBoundary::new()), setup);
    let mut start = |receivers: Vec<ActorRef>| {
      let (handled, failing) = (Arc::new(AtomicUsize::new(0)), Arc::clone(&failing));
      let count = Arc::clone(&handled);
      let sends =
        move || Sends { receivers: receivers.clone(), failing: Arc::clone(&failing), handled: Arc::clone(&count) };
      (system.actor_of(Props::new(sends)), handled)
    };
    let (lost, never_handled) = start(Vec::new());
    let (behind, handled) = start(Vec::new());
    let (sender, _) = start([lost, behind.clone()].into());
    sender.tell((), system.dead_letters());
    behind.tell((), system.dead_letters());
    assert_eq!(never_handled.load(Ordering::Acquire), 0, "the context panicked at the first run that waited");
    assert_eq!(handled.load(Ordering::Acquire), 2, "it handled the message that waited, and the next one");
  });
}

/// A host that cannot tell contexts apart (`ExecutionHost::context_id`) has one
/// caller, whose tasks still do not nest.
#[test]
fn callers_without_a_name_are_one_caller() {
  let (handing, trail) = (Handing::new(&SpinLockFactory), Trail::default());
  let first = handing.enter(None, trail.task("the first")).expect("nobody hands over yet");
  assert!(handing.enter(None, trail.task("the second")).is_none());
  assert!(handing.enter(Some(1), trail.task("of a named caller")).is_some());
  assert!((handing.lists(None), handing.lists(Some(2))) == (true, false));
  first.run();
  handing.next(None).expect("the second waits").run();
  assert!(handing.next(None).is_none() && !handing.lists(None));
  assert_eq!(trail.ran().into_iter().map(|(name, _)| name).collect::<Vec<_>>(), ["the first", "the second"]);
}

/// Refuses as many tasks as the test says, and runs the others in place.
struct Refusing {
  left: AtomicUsize,
  reports: Mutex<Vec<Option<String>>>,
}

impl TaskExecutor for Refusing {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    if self.left.fetch_update(Ordering::AcqRel, Ordering::Acquire, |left| left.checked_sub(1)).is_ok() {
      return Err(RejectedExecution::new(Runnable::from_boxed(task)).into());
    }
    task();
    Ok(())
  }

  fn report_failure(&self, message: Option<&str>) {
    self.reports.lock().push(message.map(String::from));
  }
}

fn refusing(left: usize) -> (Arc<Refusing>, ExecutionContextExecutor) {
  let context = Arc::new(Refusing { left: AtomicUsize::new(left), reports: Mutex::default() });
  let executor = ExecutionContextExecutor::new(Arc::clone(&context) as Arc<dyn TaskExecutor>, &SpinLockFactory);
  (context, executor)
}

/// The exception of `ec.execute(command)` leaves the executor (`AbstractDispatcher.scala:618`),
/// and the dispatcher tries the task again (`Dispatcher.scala:153-158`).
#[test]
fn a_refusal_of_the_context_comes_back_with_the_task() {
  let ((context, executor), trail) = (refusing(1), Trail::default());
  let refused = executor.execute(trail.task("mine"));
  let Err(ExecutionFailure::Rejected(refused)) = refused else { panic!("the context refused the task") };
  assert!(trail.ran().is_empty() && context.reports.lock().is_empty());
  assert_eq!(listed(&executor), 0);

  executor.execute(refused.into_task()).unwrap();
  assert_eq!(trail.ran(), [("mine", effective_context_id(None))]);
}

/// The call that submitted a waiting task has returned, so nobody else tries it again.
#[test]
fn a_waiting_task_is_handed_over_once_more_and_then_reported() {
  for (refusals, ran, reports) in [(1, &["first", "second"][..], 0), (2, &["second"], 1)] {
    let ((context, executor), trail) = (refusing(0), Trail::default());
    let (inner, seen, armed) = (executor.clone(), trail.clone(), Arc::clone(&context));
    let inside = Runnable::new(move || {
      inner.execute(seen.task("first")).unwrap();
      inner.execute(seen.task("second")).unwrap();
      armed.left.store(refusals, Ordering::Release);
    });
    executor.execute(inside).unwrap();
    assert_eq!(trail.ran().into_iter().map(|(name, _)| name).collect::<Vec<_>>(), ran);
    assert_eq!(context.reports.lock().len(), reports);
    assert_eq!(listed(&executor), 0);
  }
}

/// Refuses what the first task submits, and panics for each refusal that it has to report.
#[derive(Default)]
struct RefusingBehindTheFirst(AtomicUsize);

impl TaskExecutor for RefusingBehindTheFirst {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    if self.0.fetch_add(1, Ordering::AcqRel) > 0 {
      return Err(RejectedExecution::new(Runnable::from_boxed(task)).into());
    }
    task();
    Ok(())
  }

  fn report_failure(&self, _message: Option<&str>) {
    panic_any(String::from("the log handler failed"));
  }
}

/// The batch submits what is left of it before the throw goes on (`BatchingExecutor.scala:77-84,91-95`).
#[test]
fn a_report_that_panics_leaves_the_outermost_call_behind_the_last_waiting_task() {
  let context = Arc::new(RefusingBehindTheFirst::default());
  let executor = ExecutionContextExecutor::new(Arc::clone(&context) as Arc<dyn TaskExecutor>, &SpinLockFactory);
  let (inner, trail) = (executor.clone(), Trail::default());
  let inside = Runnable::new(move || {
    inner.execute(trail.task("first")).unwrap();
    inner.execute(trail.task("second")).unwrap();
  });
  let left = report_that_leaves(|| executor.execute(inside).expect("the context takes the first task"));
  assert_eq!(left, "the log handler failed");
  assert_eq!(context.0.load(Ordering::Acquire), 5, "each waiting task was handed over twice");
  assert_eq!(listed(&executor), 0);
}
