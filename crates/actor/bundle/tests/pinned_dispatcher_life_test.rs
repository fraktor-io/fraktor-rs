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

//! The life of the thread of a pinned dispatcher.
//!
//! A `PinnedDispatcher` is a `Dispatcher` with one thread (`PinnedDispatcher.scala:28-60`).
//! It takes the settings of its thread from its `thread-pool-executor` section
//! (`Dispatchers.scala:378-404`), makes the thread with the first task, and gives it up
//! `shutdown-timeout` after its actor has stopped (`Dispatcher.scala:52-66, 103-118, 135-139`,
//! `AbstractDispatcher.scala:196-305`). Pekko has no counted case for it.

use std::cell::RefCell;
use std::num::NonZeroUsize;
use std::sync::mpsc::{channel, Receiver, RecvTimeoutError, Sender};
use std::sync::{Arc, Mutex, OnceLock};
use std::thread::{self, ThreadId};
use std::thread_local;
use std::time::Duration;

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::condvar::CondvarSignalFactory;
use fraktor_actor_adaptor_std::thread_pool::{ForkJoinExecutorFactory, ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::{DeadLetterLogLimit, DeadLetterSettings};
use fraktor_actor_kernel::kernel::actor::logging::{LogEvent, Warning};
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const PINNED: &str = "pinned-dispatcher";
const LIMIT: Duration = Duration::from_secs(10);
/// Long enough to see that a thread stays which would end after [`SHORT`].
const QUIET: Duration = Duration::from_millis(400);
const SHORT: Duration = Duration::from_millis(50);

fn dilated(time: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(time)
}

fn arrives<T>(from: &Receiver<T>, what: &str) -> T {
  from.recv_timeout(dilated(LIMIT)).unwrap_or_else(|error| panic!("{what} does not arrive: {error}"))
}

/// A thread that a task has seen, which tells when it ends.
struct Seen {
  id: ThreadId,
  name: String,
  ended: Receiver<()>,
}

/// Notes the thread of the caller.
fn look() -> Seen {
  thread_local! {
    static LIFE: RefCell<Vec<Sender<()>>> = const { RefCell::new(Vec::new()) };
  }
  let (alive, ended) = channel();
  LIFE.with(|life| life.borrow_mut().push(alive));
  let current = thread::current();
  Seen { id: current.id(), name: current.name().unwrap_or_default().to_string(), ended }
}

impl Seen {
  fn await_end(&self, why: &str) {
    assert_eq!(self.ended.recv_timeout(dilated(LIMIT)), Err(RecvTimeoutError::Disconnected), "{why}");
  }

  fn assert_stays(&self, why: &str) {
    assert_eq!(self.ended.recv_timeout(dilated(QUIET)), Err(RecvTimeoutError::Timeout), "{why}");
  }
}

/// Hands out its dispatcher when it starts, and the thread of each message.
struct Watched {
  dispatcher: Sender<Arc<dyn TaskExecutor>>,
  threads: Sender<Seen>,
}

impl Actor for Watched {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.dispatcher.send(context.dispatcher()).expect("the test waits");
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.threads.send(look()).expect("the test waits");
    Ok(())
  }
}

/// A system with one pinned dispatcher, and the warnings about it.
struct Bench {
  system: ActorSystem,
  warnings: Arc<Mutex<Vec<(String, String)>>>,
}

impl Bench {
  fn new(name: &str, factory: Arc<dyn DispatcherExecutorFactory>, settings: ExecutorSettings) -> Self {
    let one = NonZeroUsize::new(1).expect("one thread");
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(ForkJoinExecutorFactory::new(one)), Throughput::new(5))
      .with_pinned(PINNED, factory)
      .with_executor_settings(PINNED, settings)
      .with_shutdown_timeout(PINNED, dilated(SHORT));
    let setup = ActorSystemSetup::empty()
      .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
      .with_setup(dispatchers);
    let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
    let warnings = Arc::new(Mutex::new(Vec::new()));
    let heard = Arc::clone(&warnings);
    let listener = system.function_ref("warnings", move |_, message| {
      let Some(warning) = message.downcast_ref::<Warning>() else { return };
      let text = warning.message().unwrap_or_default().to_string();
      heard.lock().unwrap().push((warning.log_source().to_string(), text));
    });
    assert!(system.event_stream().subscribe(Some(listener), EventClass::of::<Warning>()));
    Self { system, warnings }
  }

  fn on_thread_pool(name: &str, settings: ExecutorSettings) -> Self {
    let factory = ThreadPoolExecutorFactory::new(NonZeroUsize::new(4).expect("four threads"));
    Self::new(name, Arc::new(factory), settings)
  }

  /// Starts an actor on the pinned dispatcher.
  fn start(&mut self) -> Pinned {
    let ((dispatcher, given), (threads, seen)) = (channel(), channel());
    let senders = Mutex::new((dispatcher, threads));
    let props = Props::new(move || {
      let (dispatcher, threads) = senders.lock().unwrap().clone();
      Watched { dispatcher, threads }
    });
    let actor = self.system.actor_of(props.with_dispatcher(PINNED));
    let dispatcher = arrives(&given, "the dispatcher of the actor");
    Pinned { actor, dispatcher, seen, nobody: self.system.dead_letters() }
  }

  /// Stops `pinned` and waits until its thread is gone too.
  fn stop(&mut self, pinned: &Pinned) {
    let last = pinned.thread();
    self.system.stop(&pinned.actor);
    last.await_end("the dispatcher shuts its executor down after its shutdown-timeout");
  }

  fn warnings(&self) -> Vec<(String, String)> {
    self.warnings.lock().unwrap().clone()
  }
}

struct Pinned {
  actor: ActorRef,
  dispatcher: Arc<dyn TaskExecutor>,
  seen: Receiver<Seen>,
  nobody: ActorRef,
}

impl Pinned {
  /// Returns the thread that handles the next message.
  fn thread(&self) -> Seen {
    self.actor.tell("look", self.nobody.clone());
    arrives(&self.seen, "the thread of the actor")
  }

  /// Returns the thread that runs the next task of the dispatcher.
  fn thread_of_a_task(&self) -> Seen {
    let (send, seen) = channel();
    self
      .dispatcher
      .execute(Box::new(move || send.send(look()).expect("the test waits")))
      .expect("the executor takes the task");
    arrives(&seen, "the thread of the task")
  }
}

fn thread_pool(keep_alive: Duration, allow_core_timeout: Option<bool>) -> ExecutorSettings {
  ExecutorSettings {
    executor: Some(ExecutorKind::ThreadPool),
    keep_alive_time: Some(dilated(keep_alive)),
    allow_core_timeout,
    ..ExecutorSettings::empty()
  }
}

/// `threadPoolConfig.copy(corePoolSize = 1, maxPoolSize = 1)` keeps the other settings
/// (`Dispatchers.scala:383-385`, `PinnedDispatcher.scala:41`).
#[test]
fn an_idle_pinned_thread_ends_after_the_keep_alive_time_of_its_section() {
  let mut bench = Bench::on_thread_pool("PinnedKeepAlive", thread_pool(SHORT, None));
  let pinned = bench.start();

  let first = pinned.thread();
  first.await_end("allow-core-timeout is on by default");
  let second = pinned.thread();

  assert_ne!(first.id, second.id, "the next message gets a new thread");
  assert_eq!(bench.warnings(), [], "the executor is a thread pool");
}

#[test]
fn an_idle_pinned_thread_stays_when_its_section_forbids_the_core_timeout() {
  let mut bench = Bench::on_thread_pool("PinnedCoreStays", thread_pool(SHORT, Some(false)));
  let pinned = bench.start();

  let first = pinned.thread();
  first.assert_stays("allow-core-timeout is off");

  assert_eq!(first.id, pinned.thread().id);
}

/// The sizes of the section do not count: the actor always has one thread.
#[test]
fn a_pinned_dispatcher_ignores_the_pool_sizes_of_its_section() {
  let sizes = ExecutorSettings { core_pool_size_min: Some(3), core_pool_size_max: Some(3), ..thread_pool(LIMIT, None) };
  let mut bench = Bench::on_thread_pool("PinnedOneThread", sizes);
  let pinned = bench.start();

  let first = pinned.thread();

  assert_eq!([(); 4].map(|()| pinned.thread_of_a_task().id), [first.id; 4]);
}

/// `case other => prerequisites.eventStream.publish(Warning(...)); ThreadPoolConfig()`
/// (`Dispatchers.scala:386-393`). The configurator is made once for an id.
#[test]
fn a_pinned_dispatcher_on_another_executor_warns_once_and_keeps_its_thread() {
  let settings = ExecutorSettings { executor: Some(ExecutorKind::ForkJoin), ..thread_pool(SHORT, None) };
  let mut bench = Bench::on_thread_pool("PinnedOnForkJoin", settings);
  let (first, second) = (bench.start(), bench.start());

  first.thread().assert_stays("the settings of the section do not count");

  assert_ne!(first.thread().id, second.thread().id, "each actor has a thread of its own");
  let text = "PinnedDispatcher [pinned-dispatcher] not configured to use ThreadPoolExecutor, \
              falling back to default config.";
  assert_eq!(bench.warnings(), [("PinnedDispatcherConfigurator".to_string(), text.to_string())]);
}

/// `ActorContext.dispatcher` is the `PinnedDispatcher` itself (`ActorCell.scala:177`). It
/// takes tasks after its actor has stopped, on its own thread.
#[test]
fn a_late_task_of_a_stopped_pinned_actor_runs_on_a_new_thread_of_its_dispatcher() {
  let mut bench = Bench::on_thread_pool("PinnedLateTask", thread_pool(LIMIT, None));
  let pinned = bench.start();
  let own = pinned.thread();
  bench.stop(&pinned);

  let late = pinned.thread_of_a_task();

  assert_ne!(own.id, late.id, "the executor is a new one");
  assert!(late.name.starts_with("PinnedLateTask-pinned-dispatcher-"), "the late task ran on {}", late.name);
  late.await_end("the dispatcher is idle again after the late task");
  let again = pinned.thread_of_a_task();
  assert!(again.name.starts_with("PinnedLateTask-pinned-dispatcher-"), "the next task ran on {}", again.name);
}

/// Two actors never share the dispatcher, so the end of one leaves the other alone.
#[test]
fn a_late_task_does_not_run_on_the_thread_of_another_actor() {
  let mut bench = Bench::on_thread_pool("PinnedApart", thread_pool(LIMIT, None));
  let (stopped, other) = (bench.start(), bench.start());
  let kept = other.thread();
  bench.stop(&stopped);

  let late = stopped.thread_of_a_task();

  assert_ne!(late.id, kept.id);
  assert_eq!(other.thread().id, kept.id, "the other actor keeps its thread");
}

/// The dispatcher outlives its system for whoever holds it (#2699).
#[test]
fn a_late_task_runs_on_the_pinned_dispatcher_after_the_system_has_gone() {
  let mut bench = Bench::on_thread_pool("PinnedNoSystem", thread_pool(LIMIT, None));
  let pinned = bench.start();
  bench.system.close().expect("the system closes");
  drop(bench);

  let late = pinned.thread_of_a_task();

  assert!(late.name.starts_with("PinnedNoSystem-pinned-dispatcher-"), "the late task ran on {}", late.name);
}

/// A factory that looks dispatchers up before it says whether it makes a thread pool.
struct Asking {
  pools: ThreadPoolExecutorFactory,
  system: Arc<OnceLock<WeakActorSystem>>,
  answers: Sender<(bool, bool)>,
}

impl Asking {
  fn new() -> (Self, Arc<OnceLock<WeakActorSystem>>, Receiver<(bool, bool)>) {
    let ((answers, given), system) = (channel(), Arc::new(OnceLock::new()));
    let pools = ThreadPoolExecutorFactory::new(NonZeroUsize::new(4).expect("four threads"));
    (Self { pools, system: Arc::clone(&system), answers }, system, given)
  }
}

impl DispatcherExecutorFactory for Asking {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.pools.create(name)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.pools.create_pinned(name)
  }

  fn create_pinned_with_settings(&self, name: &str, settings: &ExecutorSettings) -> Box<dyn DispatcherExecutor> {
    self.pools.create_pinned_with_settings(name, settings)
  }

  fn makes_thread_pool(&self, settings: &ExecutorSettings) -> bool {
    if let Some(system) = self.system.get() {
      let has_context = system.dispatcher_execution_context(INTERNAL_DISPATCHER_ID).is_ok();
      self.answers.send((system.dispatcher_has_executor(PINNED), has_context)).expect("the test waits");
    }
    self.pools.makes_thread_pool(settings)
  }
}

/// `configureExecutor` runs while the configurator of the dispatcher is made, and the
/// lookup that makes it holds no lock (`Dispatchers.scala:159-179, 383-393`).
#[test]
fn an_executor_factory_may_look_up_dispatchers_while_a_pinned_actor_is_made() {
  let (factory, system, given) = Asking::new();
  let mut bench = Bench::new("PinnedAskingActor", Arc::new(factory), thread_pool(LIMIT, None));
  assert!(system.set(bench.system.downgrade()).is_ok());

  let pinned = bench.start();

  assert_eq!(arrives(&given, "the lookup"), (true, true));
  assert!(pinned.thread().name.starts_with("PinnedAskingActor-pinned-dispatcher-"));
}

#[test]
fn an_executor_factory_may_look_up_dispatchers_while_a_pinned_execution_context_is_made() {
  let (factory, system, given) = Asking::new();
  let bench = Bench::new("PinnedAskingContext", Arc::new(factory), thread_pool(LIMIT, None));
  let weak = bench.system.downgrade();
  assert!(system.set(weak.clone()).is_ok());

  let context = weak.dispatcher_execution_context(PINNED).expect("the dispatcher is configured");

  assert_eq!(arrives(&given, "the lookup"), (true, true));
  let (send, seen) = channel();
  context.execute(Box::new(move || send.send(look()).expect("the test waits"))).expect("the executor takes the task");
  assert!(arrives(&seen, "the thread of the task").name.starts_with("PinnedAskingContext-pinned-dispatcher-"));
}

/// The dead letter listener names no dispatcher, so it gets the default one.
#[test]
fn an_executor_factory_may_look_up_dispatchers_while_a_pinned_default_dispatcher_is_made() {
  let (factory, system, given) = Asking::new();
  let factory: Arc<dyn DispatcherExecutorFactory> = Arc::new(factory);
  let dispatchers =
    Dispatchers::with_defaults().with_pinned(DEFAULT_DISPATCHER_ID, Arc::clone(&factory)).with_pinned(PINNED, factory);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  let mut asked = ActorSystem::with_setup("PinnedAskingDefault", Arc::new(ChannelBoundary::new()), setup);
  assert!(system.set(asked.downgrade()).is_ok());

  asked.start_dead_letter_listener(DeadLetterSettings::new(DeadLetterLogLimit::Off, None));

  assert!(arrives(&given, "the lookup").0, "the other pinned dispatcher has an executor");
}
