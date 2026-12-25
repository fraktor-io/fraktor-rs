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

//! The systems and the clock that the replays of a state machine share.

use std::any::Any;
use std::num::NonZeroUsize;
use std::ops::{Deref, DerefMut};
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::{attach_wait_driver, std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_adaptor_std::UnwindCatcher;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::logging::{LoggerSpec, LoggersSetup};
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_port::{Clock, DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};

use crate::test_actor_ref::CALLING_THREAD_DISPATCHER_ID;
use crate::test_kit_extension::TestTimeFactor;

/// A system that ends with the trace it plays.
pub(super) struct TracedSystem {
  system: ActorSystem,
  /// What runs the actors. Without it the replay drives them by hand.
  threads: Option<Arc<Threads>>,
}

impl TracedSystem {
  /// Defines the dispatcher of a `TestFsmRef`, as a `FraktorSpec` system does.
  pub(super) fn new(name: &str, setup: ActorSystemSetup) -> Self {
    let calling_thread =
      DispatcherConfig { id: CALLING_THREAD_DISPATCHER_ID.to_string(), kind: DispatcherKind::CallingThread };
    let system = start(name, setup.and(Dispatchers::new(vec![calling_thread])));
    attach_wait_driver(&system);
    Self { system, threads: None }
  }

  /// Runs every actor on `threads`. Nobody drives this system, so a message
  /// stays where it is when the kernel forgets to have its actor run.
  pub(super) fn on_threads(name: &str, setup: ActorSystemSetup, threads: &Arc<Threads>) -> Self {
    let executors = Arc::new(OnThreads(Arc::clone(threads)));
    // The guardians, which end the system, run on the internal dispatcher.
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, executors.clone(), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, executors, Throughput::new(5));
    let system = start(name, setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers));
    Self { system, threads: Some(Arc::clone(threads)) }
  }

  /// The dispatcher that a replay gives its machine.
  pub(super) fn dispatcher(&self) -> &'static str {
    if self.threads.is_some() {
      DEFAULT_DISPATCHER_ID
    } else {
      CALLING_THREAD_DISPATCHER_ID
    }
  }

  /// Returns when the actors have nothing left to do.
  pub(super) fn rest(&mut self) {
    match &self.threads {
      | Some(threads) => threads.tasks.rest(),
      | None => {
        self.system.run_until_idle();
      },
    }
  }
}

fn start(name: &str, setup: ActorSystemSetup) -> ActorSystem {
  let setup = setup
    .with_setup(DeadLetterSettings::new(DeadLetterLogLimit::Off, None))
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]));
  let boundary = Arc::new(ChannelBoundary::new());
  ActorSystem::with_setup_and_failure_catcher(name, boundary, setup, Arc::new(UnwindCatcher))
}

impl Deref for TracedSystem {
  type Target = ActorSystem;

  fn deref(&self) -> &ActorSystem {
    &self.system
  }
}

impl DerefMut for TracedSystem {
  fn deref_mut(&mut self) -> &mut ActorSystem {
    &mut self.system
  }
}

impl Drop for TracedSystem {
  /// An actor that nobody runs any more does not end, and neither does its
  /// system.
  fn drop(&mut self) {
    let end = self.system.terminate();
    self.rest();
    assert!(thread::panicking() || end.is_completed(), "the system of a trace ends with it");
  }
}

/// Two threads that run the actors of a system. They outlive the system of one
/// trace.
pub(super) struct Threads {
  pool: Box<dyn DispatcherExecutor>,
  tasks: Arc<Tasks>,
}

impl Threads {
  pub(super) fn new() -> Arc<Self> {
    let two = NonZeroUsize::new(2).expect("two threads");
    Arc::new(Self { pool: ForkJoinExecutorFactory::new(two).create("replay"), tasks: Arc::default() })
  }
}

/// How many tasks have not come to their end.
#[derive(Default)]
struct Tasks {
  unfinished: Mutex<usize>,
  none: Condvar,
}

impl Tasks {
  /// Waits for every task, with those that a task hands in as it runs.
  fn rest(&self) {
    let limit = TestTimeFactor::from_env().dilated(Duration::from_secs(20));
    let unfinished = self.unfinished.lock().unwrap();
    let (unfinished, waited) = self.none.wait_timeout_while(unfinished, limit, |tasks| *tasks > 0).unwrap();
    assert!(!waited.timed_out(), "{unfinished} tasks do not end");
  }
}

/// One task. Its drop is the end of the task, also when it fails or nobody runs
/// it.
struct Unfinished(Arc<Tasks>);

impl Unfinished {
  fn one_of(tasks: &Arc<Tasks>) -> Self {
    *tasks.unfinished.lock().unwrap() += 1;
    Self(Arc::clone(tasks))
  }
}

impl Drop for Unfinished {
  fn drop(&mut self) {
    let mut unfinished = self.0.unfinished.lock().unwrap();
    *unfinished -= 1;
    if *unfinished == 0 {
      self.0.none.notify_all();
    }
  }
}

/// The executor of a system's dispatcher that gives its tasks to the threads.
struct OnThreads(Arc<Threads>);

impl DispatcherExecutor for OnThreads {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    let unfinished = Unfinished::one_of(&self.0.tasks);
    self.0.pool.execute(Runnable::new(move || {
      task.run();
      drop(unfinished);
    }))
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for OnThreads {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Self(Arc::clone(&self.0)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    panic!("no replay pins an actor to a thread: {name}")
  }
}

/// A clock that the replay moves.
#[derive(Default)]
pub(super) struct ManualClock(Mutex<Duration>);

impl ManualClock {
  pub(super) fn move_to(&self, at: Duration) {
    let mut now = self.0.lock().unwrap();
    assert!(*now <= at, "a clock does not go back");
    *now = at;
  }
}

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    *self.0.lock().unwrap()
  }
}

/// The message of a handler that a replay makes fail.
pub(super) const HANDLER_FAILURE: &str = "the handler fails";

/// Names a failure as the specs do.
pub(super) fn failure_named(message: &str) -> &'static str {
  match message {
    | HANDLER_FAILURE => "handler",
    | message if message.contains("creating an infinite loop") => "zeroPeriod",
    | message if message.contains("which is too far in future") => "tooFar",
    | message => panic!("a failure that no spec names: {message}"),
  }
}

/// Makes a call on the machine, and names what it fails with. The name of no
/// failure is empty.
pub(super) fn failure_of(call: impl FnOnce()) -> &'static str {
  let text = |payload: &Box<dyn Any + Send>| {
    let text = payload.downcast_ref::<String>().map(String::as_str);
    text.or_else(|| payload.downcast_ref::<&str>().copied()).map(failure_named)
  };
  catch_unwind(AssertUnwindSafe(call)).map_or_else(|payload| text(&payload).expect("a panic with a message"), |()| "")
}
