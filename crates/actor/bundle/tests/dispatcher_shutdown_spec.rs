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

//! Ports `DispatcherShutdownSpec` (Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/dispatch/DispatcherShutdownSpec.scala`, #1513).
//!
//! The original counts the JVM's threads by name. The dispatchers here run
//! on executors whose threads the test made and can join, so a thread
//! counts as long as it has not finished (design doc §4.3 T8).

use std::sync::mpsc;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use crate::support::{JoinedThreadsFactory, THREADS};
use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_port::DispatcherExecutorFactory;
use fraktor_testkit::test_kit_extension::TestKitSettings;

fn pooled_system(name: &str, dispatchers: Dispatchers) -> ActorSystem {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

/// Waits at most `max` for `condition`, driving the system's scheduler while
/// it waits (`TestKit.awaitCond`).
fn await_cond(system: &mut ActorSystem, max: Duration, mut condition: impl FnMut() -> bool) -> bool {
  let settings = TestKitSettings::from_system(system);
  let deadline = Instant::now() + settings.dilated(max);
  loop {
    if condition() {
      return true;
    }
    if Instant::now() >= deadline {
      return false;
    }
    system.run_until_idle();
    thread::sleep(settings.dilated(Duration::from_millis(10)));
  }
}

// "pekko dispatcher" should "eventually shutdown when used after system terminate"
#[test]
fn eventually_shutdown_when_used_after_system_terminate() {
  let factory = Arc::new(JoinedThreadsFactory::default());
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(
      DEFAULT_DISPATCHER_ID,
      Arc::clone(&factory) as Arc<dyn DispatcherExecutorFactory>,
      Throughput::new(5),
    )
    .with_executor(
      INTERNAL_DISPATCHER_ID,
      Arc::clone(&factory) as Arc<dyn DispatcherExecutorFactory>,
      Throughput::new(5),
    );
  let prefixes = ["DispatcherShutdownSpec-pekko.actor.default", "DispatcherShutdownSpec-pekko.actor.internal"];
  let thread_count = || factory.running(&prefixes);

  let mut system = pooled_system("DispatcherShutdownSpec", dispatchers);
  assert!(thread_count() > 0, "the system starts its default dispatcher's threads");

  system.close().expect("the system closes");
  let (done, finished) = mpsc::channel();
  system
    .execution_context()
    .execute(Box::new(move || done.send("Done").unwrap()))
    .expect("the executor takes the task");
  let settings = TestKitSettings::from_system(&system);
  finished
    .recv_timeout(settings.dilated(Duration::from_secs(1)))
    .expect("a task runs on the dispatcher after the system terminated");

  assert!(await_cond(&mut system, Duration::from_secs(3), || thread_count() == 0), "threads left: {}", thread_count());
}

const POOL: &str = "myapp.kept-dispatcher";
const DROPPED_SYSTEM: &str = "DispatcherShutdownSpecDropped";

/// How the system of a kept dispatcher goes away.
#[derive(Clone, Copy, Debug)]
enum End {
  Dropped,
  TerminatedAndDropped,
}

/// A dispatcher whose system is gone, kept through its execution context, with
/// the threads it started and the settings the system had.
struct KeptDispatcher {
  context: Arc<dyn TaskExecutor>,
  factory: Arc<JoinedThreadsFactory>,
  settings: TestKitSettings,
}

impl KeptDispatcher {
  fn after(end: End, id: &str, register: fn(Dispatchers, Arc<dyn DispatcherExecutorFactory>) -> Dispatchers) -> Self {
    let factory = Arc::new(JoinedThreadsFactory::default());
    let registered = register(Dispatchers::with_defaults(), Arc::clone(&factory) as Arc<dyn DispatcherExecutorFactory>);
    let mut system = pooled_system(DROPPED_SYSTEM, registered);
    let settings = TestKitSettings::from_system(&system);
    let context = system.dispatcher_execution_context(id).expect("the dispatcher is configured");
    if let End::TerminatedAndDropped = end {
      system.close().expect("the system closes");
    }
    let ended = system.when_terminated();
    drop(system);
    let kept = Self { context, factory, settings };
    assert!(kept.comes_true(|| ended.is_completed()), "{end:?}: the system ends");
    assert!(kept.threads_end(), "{end:?}: the threads end with the system: {}", kept.threads());
    kept
  }

  fn threads(&self) -> usize {
    self.factory.running(&[DROPPED_SYSTEM])
  }

  fn threads_end(&self) -> bool {
    self.comes_true(|| self.threads() == 0)
  }

  fn comes_true(&self, condition: impl Fn() -> bool) -> bool {
    let deadline = Instant::now() + self.settings.dilated(Duration::from_secs(3));
    while !condition() {
      if Instant::now() >= deadline {
        return false;
      }
      thread::sleep(self.settings.dilated(Duration::from_millis(10)));
    }
    true
  }

  /// Runs a task on the dispatcher, on a thread that it starts for the task,
  /// and waits for the threads to end.
  fn runs_a_task_and_shuts_down(&self, end: End) {
    let (done, finished) = mpsc::channel();
    self
      .context
      .execute(Box::new(move || {
        done.send(thread::current().name().unwrap_or("").to_string()).unwrap();
      }))
      .expect("the executor takes the task");
    let ran_on = finished.recv_timeout(self.settings.dilated(Duration::from_secs(1))).expect("the task runs");
    assert!(ran_on.starts_with(DROPPED_SYSTEM), "{end:?}: ran on {ran_on}");
    assert!(self.threads_end(), "{end:?}: threads left: {}", self.threads());
  }
}

fn assert_runs_tasks_after_its_system(
  id: &str,
  register: fn(Dispatchers, Arc<dyn DispatcherExecutorFactory>) -> Dispatchers,
) {
  for end in [End::Dropped, End::TerminatedAndDropped] {
    let kept = KeptDispatcher::after(end, id, register);
    // Each task finds the executor of the one before it shut down.
    kept.runs_a_task_and_shuts_down(end);
    kept.runs_a_task_and_shuts_down(end);
  }
}

/// The dispatcher of the ported case, kept after its system is dropped (#2699).
/// A JVM reference keeps a `MessageDispatcher` whatever became of its system,
/// and the dispatcher makes its executor again for a task
/// (`AbstractDispatcher.scala:208-218,245-262`, `Dispatcher.scala:52-55,135-139`).
#[test]
fn a_registered_dispatcher_runs_a_task_after_its_system_is_dropped() {
  assert_runs_tasks_after_its_system(POOL, |dispatchers, factory| {
    dispatchers.with_executor(POOL, factory, Throughput::new(5))
  });
}

/// As above, for the default dispatcher (`system.dispatcher`) on an executor
/// that the setup registers (#2699).
#[test]
fn a_registered_default_dispatcher_runs_a_task_after_its_system_is_dropped() {
  assert_runs_tasks_after_its_system(DEFAULT_DISPATCHER_ID, |dispatchers, factory| {
    dispatchers.with_executor(DEFAULT_DISPATCHER_ID, factory, Throughput::new(5))
  });
}

/// As above, for a default dispatcher that is pinned: a `PinnedDispatcher` is a
/// `Dispatcher` and makes its thread again, too (`PinnedDispatcher.scala:29-43`,
/// #2699).
#[test]
fn a_pinned_default_dispatcher_runs_a_task_after_its_system_is_dropped() {
  assert_runs_tasks_after_its_system(DEFAULT_DISPATCHER_ID, |dispatchers, factory| {
    dispatchers.with_pinned(DEFAULT_DISPATCHER_ID, factory)
  });
}

/// A task keeps its dispatcher, as its `taskCleanup` refers to it
/// (`AbstractDispatcher.scala:208-218,262`): the executor shuts down once the
/// task has ended, though nobody else holds the dispatcher (#2699).
#[test]
fn a_running_task_keeps_a_dispatcher_that_nobody_else_holds() {
  let register: fn(Dispatchers, Arc<dyn DispatcherExecutorFactory>) -> Dispatchers =
    |dispatchers, factory| dispatchers.with_executor(POOL, factory, Throughput::new(5));
  let kept = KeptDispatcher::after(End::Dropped, POOL, register);
  let (begin, begun) = mpsc::channel::<()>();
  let (done, finished) = mpsc::channel();
  kept
    .context
    .execute(Box::new(move || {
      begun.recv().unwrap();
      done.send(()).unwrap();
    }))
    .expect("the executor takes the task");

  let KeptDispatcher { context, factory, settings } = kept;
  drop(context);
  thread::sleep(settings.dilated(Duration::from_millis(100)));
  assert_eq!(factory.running(&[DROPPED_SYSTEM]), THREADS, "the executor is up while the task runs");

  begin.send(()).unwrap();
  finished.recv_timeout(settings.dilated(Duration::from_secs(1))).expect("the task ends");
  let deadline = Instant::now() + settings.dilated(Duration::from_secs(3));
  while factory.running(&[DROPPED_SYSTEM]) > 0 {
    assert!(Instant::now() < deadline, "the executor shuts down after the task");
    thread::sleep(settings.dilated(Duration::from_millis(10)));
  }
}
