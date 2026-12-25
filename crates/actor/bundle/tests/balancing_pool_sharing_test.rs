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

//! The routees of a `BalancingPool` share the work: while one routee is busy,
//! another one takes the next message (`dispatch/BalancingDispatcher.scala:100-125`).

use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::logging::LoggerSpec;
use fraktor_actor_kernel::kernel::actor::logging::LoggersSetup;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::routing::router_config::{PoolKind, RouterConfig};
use fraktor_actor_port::executor::ExecutorSettings;
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

/// How long a test waits before it gives a hung system up. No test decides
/// by it which routee took a message.
const HUNG: Duration = Duration::from_secs(30);

/// Holds the actors that wait at it until the test opens it.
#[derive(Default)]
struct Gate {
  open: Mutex<bool>,
  opened: Condvar,
}

impl Gate {
  fn open(&self) {
    *self.open.lock().unwrap() = true;
    self.opened.notify_all();
  }

  fn pass(&self) {
    let open = self.open.lock().unwrap();
    drop(self.opened.wait_while(open, |open| !*open).unwrap());
  }
}

/// Opens the gate when the test ends, so that a failed assertion leaves no
/// thread waiting.
struct OpenOnDrop(Arc<Gate>);

impl Drop for OpenOnDrop {
  fn drop(&mut self) {
    self.0.open();
  }
}

/// A message its routee keeps until the gate opens.
struct Hold;

/// A message its routee finishes at once.
struct Work;

/// Tells the test which message it took, and stays busy with a [`Hold`].
struct Worker {
  taken: mpsc::Sender<(&'static str, ActorRef)>,
  gate: Arc<Gate>,
}

impl Worker {
  /// A test that failed reads no more reports.
  fn report(&self, message: &'static str, context: &ActorContext<'_>) {
    drop(self.taken.send((message, context.self_ref())));
  }
}

impl Actor for Worker {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<Hold>() {
      self.report("hold", context);
      self.gate.pass();
    } else if message.is::<Work>() {
      self.report("work", context);
    }
    Ok(())
  }
}

type Taken = mpsc::Receiver<(&'static str, ActorRef)>;

fn balancing_pool(
  executor: Arc<dyn DispatcherExecutorFactory>,
  routees: usize,
) -> (ActorSystem, ActorRef, Taken, OpenOnDrop) {
  balancing_pool_with(executor, routees, ExecutorSettings::empty())
}

/// A pool whose dispatcher inherits `settings` from the default dispatcher.
fn balancing_pool_with(
  executor: Arc<dyn DispatcherExecutorFactory>,
  routees: usize,
  settings: ExecutorSettings,
) -> (ActorSystem, ActorRef, Taken, OpenOnDrop) {
  // The standard out logger is no actor, so the system starts without the
  // executor, which may keep every task until the test runs it.
  let mut dispatch = DispatchSettings::new();
  dispatch.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let setup = ActorSystemSetup::empty()
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatch)
    .with_setup(
      Dispatchers::with_defaults()
        .with_executor(DEFAULT_DISPATCHER_ID, executor, Throughput::new(5))
        .with_executor_settings(DEFAULT_DISPATCHER_ID, settings),
    );
  let mut system = ActorSystem::with_setup("BalancingPoolSharing", Arc::new(ChannelBoundary::new()), setup);
  let (sender, taken) = mpsc::channel();
  let sender = Mutex::new(sender);
  let gate = Arc::new(Gate::default());
  let worker_gate = Arc::clone(&gate);
  let props = Props::new(move || Worker { taken: sender.lock().unwrap().clone(), gate: Arc::clone(&worker_gate) });
  let pool = system.actor_of(props.with_router(RouterConfig::new(PoolKind::Balancing, routees)));
  (system, pool, taken, OpenOnDrop(gate))
}

type Tasks = Arc<Mutex<VecDeque<Runnable>>>;

/// An executor without threads, which keeps every task until the test runs it,
/// and says that it is full when told so. Once it is released, a task runs on
/// the thread that brings it.
#[derive(Clone, Default)]
struct StepExecutor(Tasks, Arc<AtomicBool>, Arc<AtomicBool>);

impl StepExecutor {
  fn next(&self) -> Option<Runnable> {
    self.0.lock().unwrap().pop_front()
  }

  fn run_all(&self) {
    while let Some(task) = self.next() {
      task.run();
    }
  }

  /// Keeps no task any more: the end of the system waits for its actors.
  fn release(&self) {
    self.2.store(true, Ordering::SeqCst);
    self.run_all();
  }
}

impl DispatcherExecutor for StepExecutor {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    if self.2.load(Ordering::SeqCst) {
      task.run();
      return Ok(());
    }
    self.0.lock().unwrap().push_back(task);
    Ok(())
  }

  fn is_at_full_throttle(&self) -> bool {
    self.1.load(Ordering::SeqCst)
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for StepExecutor {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

/// The test runs every task the executor has, so no clock decides here: a
/// message that nobody has taken then has no task that would take it.
#[test]
fn an_idle_routee_is_scheduled_for_a_message_that_arrives_while_the_first_one_is_busy() {
  let executor = StepExecutor::default();
  let (_system, pool, taken, gate) = balancing_pool(Arc::new(executor.clone()), 2);
  executor.run_all();

  pool.tell(Hold, pool.no_sender());
  let run = executor.next().expect("the message schedules a routee");
  let busy = thread::spawn(|| run.run());
  let hung = TestTimeFactor::from_env().dilated(HUNG);
  let (_, first) = taken.recv_timeout(hung).expect("a routee takes the first message");
  pool.tell(Work, pool.no_sender());
  executor.run_all();
  let second = taken.try_recv();
  gate.0.open();
  busy.join().unwrap();

  let (message, second) = second.expect("the idle routee takes the message while the first one is busy");
  assert_eq!(message, "work");
  assert_ne!(first, second, "a busy routee takes no second message");
  executor.release();
}

/// Sends a message to a busy routee, runs every task that brought, and returns
/// the messages that were taken before the busy routee was let go.
fn taken_beside_a_busy_routee(executor: &StepExecutor, settings: ExecutorSettings, full: bool) -> Vec<&'static str> {
  let (_system, pool, taken, gate) = balancing_pool_with(Arc::new(executor.clone()), 2, settings);
  executor.run_all();
  pool.tell(Hold, pool.no_sender());
  let run = executor.next().expect("the message schedules a routee");
  let busy = thread::spawn(|| run.run());
  let hung = TestTimeFactor::from_env().dilated(HUNG);
  let mut messages = vec![taken.recv_timeout(hung).expect("a routee takes the first message").0];
  executor.1.store(full, Ordering::SeqCst);
  pool.tell(Work, pool.no_sender());
  executor.run_all();
  messages.extend(taken.try_iter().map(|(message, _)| message));
  gate.0.open();
  busy.join().unwrap();
  executor.1.store(false, Ordering::SeqCst);
  executor.release();
  assert!(messages.len() == 2 || taken.try_recv().is_ok(), "the busy routee takes the message in the end");
  messages
}

#[test]
fn a_message_waits_for_the_busy_routee_while_the_executor_is_full() {
  let settings = ExecutorSettings::empty();
  assert_eq!(taken_beside_a_busy_routee(&StepExecutor::default(), settings, true), ["hold"]);
  assert_eq!(taken_beside_a_busy_routee(&StepExecutor::default(), settings, false), ["hold", "work"]);
}

/// `attempt-teamwork = off` (`reference.conf:627-630`).
#[test]
fn a_message_waits_for_the_busy_routee_without_teamwork() {
  let settings = ExecutorSettings::empty().with_attempt_teamwork(false);
  assert_eq!(taken_beside_a_busy_routee(&StepExecutor::default(), settings, false), ["hold"]);
}

/// Makes the executors of `factory`, and lets the test ask each one whether it
/// is full.
struct ObservedFactory {
  factory: Box<dyn DispatcherExecutorFactory>,
  made: Mutex<Vec<(String, ObservedExecutor)>>,
}

#[derive(Clone)]
struct ObservedExecutor(Arc<dyn DispatcherExecutor>);

impl ObservedFactory {
  fn new(factory: impl DispatcherExecutorFactory + 'static) -> Arc<Self> {
    Arc::new(Self { factory: Box::new(factory), made: Mutex::default() })
  }

  fn observed(&self, name: &str, executor: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    let executor = ObservedExecutor(Arc::from(executor));
    self.made.lock().unwrap().push((name.to_owned(), executor.clone()));
    Box::new(executor)
  }

  fn is_pool_full(&self) -> bool {
    let made = self.made.lock().unwrap();
    let pool = made.iter().find(|(name, _)| name.contains("BalancingPool-"));
    pool.expect("the pool has an executor").1.is_at_full_throttle()
  }

  /// Waits until the executor of the pool has an idle thread. A thread that has
  /// not ended the start of a routee yet counts as active, and a pool whose
  /// threads are all active wakes nobody, as in Pekko.
  fn await_idle_thread(&self) {
    let limit = Instant::now() + TestTimeFactor::from_env().dilated(HUNG);
    while self.is_pool_full() {
      assert!(Instant::now() < limit, "every thread of the pool stays active");
      thread::yield_now();
    }
  }
}

impl DispatcherExecutor for ObservedExecutor {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    self.0.execute(task)
  }

  fn is_at_full_throttle(&self) -> bool {
    self.0.is_at_full_throttle()
  }

  fn shutdown(&self) {
    self.0.shutdown();
  }
}

impl DispatcherExecutorFactory for ObservedFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.observed(name, self.factory.create(name))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.observed(name, self.factory.create_pinned(name))
  }
}

fn an_idle_routee_works_while_the_other_is_busy(factory: impl DispatcherExecutorFactory + 'static) {
  let executor = ObservedFactory::new(factory);
  let (_system, pool, taken, _gate) = balancing_pool(executor.clone(), 2);
  let hung = TestTimeFactor::from_env().dilated(HUNG);

  pool.tell(Hold, pool.no_sender());
  let (_, first) = taken.recv_timeout(hung).expect("a routee takes the first message");
  executor.await_idle_thread();
  pool.tell(Work, pool.no_sender());

  let (message, second) = taken.recv_timeout(hung).expect("the idle routee takes the message while the gate is shut");
  assert_eq!(message, "work");
  assert_ne!(first, second);
}

#[test]
fn an_idle_routee_works_while_the_other_is_busy_on_a_fork_join_pool() {
  an_idle_routee_works_while_the_other_is_busy(ForkJoinExecutorFactory::new(NonZeroUsize::new(4).unwrap()));
}

#[test]
fn an_idle_routee_works_while_the_other_is_busy_on_a_thread_pool() {
  an_idle_routee_works_while_the_other_is_busy(ThreadPoolExecutorFactory::new(NonZeroUsize::new(4).unwrap()));
}
