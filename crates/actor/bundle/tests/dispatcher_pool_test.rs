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

//! A system whose dispatchers run their mailboxes on pools of threads (#256,
//! stage 5a of #234).

use std::{
  collections::VecDeque,
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread::ThreadId,
  time::Duration,
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::{
      coordinated_shutdown::{
        settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
        ActorSystemTerminateReason, CoordinatedShutdownId,
      },
      ActorSystem,
    },
    dead_letter::{DeadLetterLogLimit, DeadLetterSettings},
    deploy::{Deployer, DeploymentSection, NumberOfInstances, RouterSelection},
    dispatch_settings::{DispatchSettings, MailboxDefinition},
    logging::{Debug, EventSink, LogEvent},
    scheduler::{InlineTaskExecutor, TaskExecutor},
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::FailureCause,
    system_guardian::{RegisterTerminationHook, TerminationHook, TerminationHookDone},
    Actor, ActorContext, PoisonPill, Props,
  },
  dispatch::{
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID,
    INTERNAL_DISPATCHER_ID,
  },
  event::{EventClass, EventStream},
  message::Message,
};
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings};
use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable, WakeSignal,
  WakeSignalFactory,
};
use fraktor_testkit::test_kit_extension::{TestKitSettings, TestTimeFactor};

use core::future;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::supervision;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use std::any::Any;
use std::panic;
use std::sync::atomic;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;
const WAIT: Duration = Duration::from_secs(10);

/// Returns `duration` scaled by `FRAKTOR_TEST_TIME_FACTOR`, as the
/// original's waits are `dilated` (`TestKitSettings.scala`).
fn dilated(system: &ActorSystem, duration: Duration) -> Duration {
  TestKitSettings::from_system(system).dilated(duration)
}

/// Returns [`WAIT`], dilated.
fn dilated_wait(system: &ActorSystem) -> Duration {
  dilated(system, WAIT)
}

/// Reports the name of the thread each message runs on, as the original's
/// `ThreadNameEcho` (`DispatchersSpec.scala`) answers it.
struct ThreadNameEcho {
  names: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for ThreadNameEcho {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let name = thread::current().name().unwrap_or("").to_string();
    self.names.lock().unwrap().send(name).unwrap();
    Ok(())
  }
}

fn thread_name_echo(names: &mpsc::Sender<String>) -> Props {
  let names = Arc::new(Mutex::new(names.clone()));
  Props::new(move || ThreadNameEcho { names: Arc::clone(&names) })
}

fn pooled_system(name: &str, dispatchers: Dispatchers) -> ActorSystem {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

fn two_threads() -> Arc<ThreadPoolExecutorFactory> {
  Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()))
}

#[test]
fn a_message_runs_on_a_thread_of_the_default_dispatcher() {
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5));
  let mut system = pooled_system("PoolDefault", dispatchers);
  let wait = dilated_wait(&system);
  let (names, named) = mpsc::channel();
  let echo = system.actor_of(thread_name_echo(&names));
  echo.tell("what's the name?", system.dead_letters());
  let name = named.recv_timeout(wait).expect("the actor ran on the pool");
  assert!(name.starts_with("PoolDefault-pekko.actor.default-dispatcher-"), "ran on {name:?}");
}

#[test]
fn a_message_runs_on_a_thread_of_the_dispatcher_the_actor_names() {
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5))
    .with_executor("myapp.thread-pool-dispatcher", two_threads(), Throughput::new(5));
  let mut system = pooled_system("PoolNamed", dispatchers);
  let wait = dilated_wait(&system);
  let (names, named) = mpsc::channel();
  let echo = system.actor_of(thread_name_echo(&names).with_dispatcher("myapp.thread-pool-dispatcher"));
  echo.tell("what's the name?", system.dead_letters());
  let name = named.recv_timeout(wait).expect("the actor ran on the pool");
  assert!(name.starts_with("PoolNamed-myapp.thread-pool-dispatcher-"), "ran on {name:?}");
}

/// Keeps `token` alive for as long as the actor lives.
struct Holder {
  _token: Arc<()>,
  names: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for Holder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.names.lock().unwrap().send(String::from("received")).unwrap();
    Ok(())
  }
}

/// The tickets a pool runs hold the system only weakly, so dropping a system
/// whose mailboxes ran on a pool releases its actors (#256).
#[test]
fn dropping_a_pooled_system_releases_its_actors() {
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5));
  let mut system = pooled_system("PoolDrop", dispatchers);
  let wait = dilated_wait(&system);
  let poll = dilated(&system, Duration::from_millis(10));
  let token = Arc::new(());
  let weak = Arc::downgrade(&token);
  let (names, named) = mpsc::channel();
  let names = Arc::new(Mutex::new(names));
  let holder = system.actor_of(Props::new(move || Holder { _token: Arc::clone(&token), names: Arc::clone(&names) }));
  holder.tell("hello", system.dead_letters());
  named.recv_timeout(wait).expect("the actor ran on the pool");
  drop(holder);
  drop(system);
  let deadline = Instant::now() + wait;
  while weak.upgrade().is_some() {
    assert!(std::time::Instant::now() < deadline, "the dropped system still holds its actor");
    thread::sleep(poll);
  }
}

/// `terminate_and_run` drives the end on the caller's context, including the
/// stops of the actors whose mailboxes a pool runs, so the system has ended
/// when it returns (item 2226, S4).
#[test]
fn terminate_and_run_finishes_the_actors_a_pool_runs() {
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5));
  let mut system = pooled_system("PoolTerminateAndRun", dispatchers);
  let wait = dilated_wait(&system);
  let token = Arc::new(());
  let weak = Arc::downgrade(&token);
  let (names, named) = mpsc::channel();
  let names = Arc::new(Mutex::new(names));
  let holders: Vec<_> = (0..8)
    .map(|_| {
      let (token, names) = (Arc::clone(&token), Arc::clone(&names));
      system.actor_of(Props::new(move || Holder { _token: Arc::clone(&token), names: Arc::clone(&names) }))
    })
    .collect();
  drop(token);
  for holder in &holders {
    holder.tell("hello", system.dead_letters());
  }
  for _ in &holders {
    named.recv_timeout(wait).expect("the actor ran on the pool");
  }

  let end = system.terminate_and_run();

  assert!(end.is_completed(), "the end is complete when terminate_and_run returns");
  assert!(weak.upgrade().is_none(), "every actor the pool ran has stopped");
}

/// Runs each task on a new thread named `bootstrap-context`.
struct NamedThreads;

impl TaskExecutor for NamedThreads {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    thread::Builder::new().name(String::from("bootstrap-context")).spawn(task).unwrap();
    Ok(())
  }
}

/// A `BootstrapSetup` with a default execution context runs the default
/// dispatcher's mailboxes on it, as Pekko's `BootstrapSetup.defaultExecutionContext`.
#[test]
fn the_default_dispatcher_runs_on_the_execution_context_of_the_bootstrap_setup() {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(NamedThreads)));
  let mut system = ActorSystem::with_setup("PoolBootstrap", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let (names, named) = mpsc::channel();
  let echo = system.actor_of(thread_name_echo(&names));
  echo.tell("what's the name?", system.dead_letters());
  assert_eq!(named.recv_timeout(wait).expect("the actor ran on the context"), "bootstrap-context");
}

/// Reports the name and id of the thread it runs on.
struct ThreadEcho {
  threads: Arc<Mutex<mpsc::Sender<(String, thread::ThreadId)>>>,
}

impl Actor for ThreadEcho {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let current = thread::current();
    let name = current.name().unwrap_or("").to_string();
    self.threads.lock().unwrap().send((name, current.id())).unwrap();
    Ok(())
  }
}

/// Each actor of a pinned dispatcher runs on a thread of its own, named
/// after the dispatcher (`PinnedDispatcher`).
#[test]
fn each_actor_of_a_pinned_dispatcher_runs_on_its_own_thread() {
  let one = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(1).unwrap()));
  let dispatchers = Dispatchers::with_defaults().with_pinned("myapp.my-pinned-dispatcher", one);
  let mut system = pooled_system("PoolPinned", dispatchers);
  let wait = dilated_wait(&system);
  let (threads, ran) = mpsc::channel();
  let threads = Arc::new(Mutex::new(threads));
  let props =
    Props::new(move || ThreadEcho { threads: Arc::clone(&threads) }).with_dispatcher("myapp.my-pinned-dispatcher");
  let first = system.actor_of(props.clone());
  let second = system.actor_of(props);
  // The default dispatcher has no executor here, so the user guardian's
  // turns that start the two actors are driven by hand.
  system.run_until_idle();
  first.tell("which thread?", system.dead_letters());
  let (first_name, first_thread) = ran.recv_timeout(wait).expect("the first actor ran");
  second.tell("which thread?", system.dead_letters());
  let (second_name, second_thread) = ran.recv_timeout(wait).expect("the second actor ran");
  assert!(first_name.starts_with("PoolPinned-myapp.my-pinned-dispatcher-"), "ran on {first_name:?}");
  assert!(second_name.starts_with("PoolPinned-myapp.my-pinned-dispatcher-"), "ran on {second_name:?}");
  assert_ne!(first_thread, second_thread, "each pinned actor has a thread of its own");
  first.tell("again", system.dead_letters());
  assert_eq!(ran.recv_timeout(wait).expect("the first actor ran again").1, first_thread);
}

/// Sends itself `left` more messages, then reports on `done`.
struct SelfSender {
  left: usize,
  done: Arc<Mutex<mpsc::Sender<()>>>,
}

impl Actor for SelfSender {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    if self.left == 0 {
      self.done.lock().unwrap().send(()).unwrap();
      return Ok(());
    }
    self.left -= 1;
    let me = context.self_ref();
    me.tell(1_u32, me.clone());
    Ok(())
  }
}

/// An execution context that runs each task on the caller's thread hands
/// the next run of a mailbox over from inside the run before. The runs are
/// handed over one after another, so a long backlog does not nest them.
#[test]
fn an_execution_context_that_runs_tasks_inline_does_not_nest_the_runs() {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(InlineTaskExecutor)));
  let mut system = ActorSystem::with_setup("PoolInline", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let (done, finished) = mpsc::channel();
  let done = Arc::new(Mutex::new(done));
  let actor = system.actor_of(Props::new(move || SelfSender { left: 200_000, done: Arc::clone(&done) }));
  actor.tell(1_u32, system.dead_letters());
  finished.recv_timeout(wait).expect("the actor took all its messages");
}

/// Registering a dispatcher again as pinned or as a pool makes its kind
/// follow the registration.
#[test]
fn the_kind_of_a_dispatcher_follows_its_last_registration() {
  let pinned =
    Dispatchers::with_defaults().with_executor("x", two_threads(), Throughput::new(5)).with_pinned("x", two_threads());
  assert_eq!(pinned.kind_of("x"), Some(DispatcherKind::Pinned));
  let pooled = pinned.with_executor("x", two_threads(), Throughput::new(5));
  assert_eq!(pooled.kind_of("x"), Some(DispatcherKind::ForkJoin));
}

/// Records the thread id and thread name on which each log event is published.
struct RecordingThreadSink {
  events: Arc<Mutex<mpsc::Sender<(ThreadId, String)>>>,
}

impl EventSink for RecordingThreadSink {
  fn publish(&self, _event: &dyn LogEvent) {
    let current = thread::current();
    let name = current.name().unwrap_or("").to_string();
    drop(self.events.lock().unwrap().send((current.id(), name)));
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// Reports the thread id and thread name of each message it receives.
struct ThreadIdEcho {
  seen: Arc<Mutex<mpsc::Sender<(ThreadId, String)>>>,
}

impl Actor for ThreadIdEcho {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let current = thread::current();
    let name = current.name().unwrap_or("").to_string();
    self.seen.lock().unwrap().send((current.id(), name)).unwrap();
    Ok(())
  }
}

fn thread_id_echo(seen: &mpsc::Sender<(ThreadId, String)>) -> Props {
  let seen = Arc::new(Mutex::new(seen.clone()));
  Props::new(move || ThreadIdEcho { seen: Arc::clone(&seen) })
}

/// The default dispatcher can be registered as pinned (`Dispatchers.scala:270`),
/// reports `DispatcherKind::Pinned` from `kind_of`, restores `Default` when
/// re-registered as a shared pool, and runs user actors and internal actors
/// (dead letter listener and system actors) on distinct dedicated threads (#1566).
#[test]
fn the_default_dispatcher_can_be_pinned() {
  let pinned = Dispatchers::with_defaults().with_pinned(DEFAULT_DISPATCHER_ID, two_threads());
  assert_eq!(pinned.kind_of(DEFAULT_DISPATCHER_ID), Some(DispatcherKind::Pinned));
  let restored = pinned.clone().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5));
  assert_eq!(restored.kind_of(DEFAULT_DISPATCHER_ID), Some(DispatcherKind::Default));

  let mut system = pooled_system("DefaultPinned", pinned);
  let wait = dilated_wait(&system);
  assert_eq!(system.dispatcher().throughput(), Throughput::new(u32::MAX));

  let (sink_tx, sink_rx) = mpsc::channel();
  system.set_event_sink(Arc::new(RecordingThreadSink { events: Arc::new(Mutex::new(sink_tx)) }));
  let _listener = system.start_dead_letter_listener(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None));

  let (tx1, rx1) = mpsc::channel();
  let (tx2, rx2) = mpsc::channel();
  let (sys_tx, sys_rx) = mpsc::channel();
  let first = system.actor_of(thread_id_echo(&tx1));
  let second = system.actor_of(thread_id_echo(&tx2));
  let internal = system.system_actor_of(thread_id_echo(&sys_tx), "internal-pinned-probe").unwrap();

  let dead = system.dead_letters();
  first.tell("one", dead.clone());
  second.tell("two", dead.clone());
  internal.tell("three", dead.clone());
  dead.tell("undelivered", dead.clone());

  let (tid1, name1) = rx1.recv_timeout(wait).expect("first actor ran on its pinned thread");
  let (tid2, name2) = rx2.recv_timeout(wait).expect("second actor ran on its pinned thread");
  let (sys_tid, sys_name) = sys_rx.recv_timeout(wait).expect("internal actor ran on its pinned thread");
  let (dl_tid, dl_name) = sink_rx.recv_timeout(wait).expect("dead letter listener ran on its pinned thread");

  let prefix = format!("DefaultPinned-{DEFAULT_DISPATCHER_ID}-");
  for (label, name) in
    [("first", &name1), ("second", &name2), ("internal", &sys_name), ("deadLetterListener", &dl_name)]
  {
    assert!(name.starts_with(&prefix), "{label} ran on {name:?}");
  }
  let ids = [tid1, tid2, sys_tid, dl_tid];
  for i in 0..ids.len() {
    for j in (i + 1)..ids.len() {
      assert_ne!(ids[i], ids[j], "pinned default actors must each run on a dedicated thread");
    }
  }
  system.terminate_and_run();
  assert!(system.is_terminated());
}

/// An execution context that panics when it is next handed a task, and runs
/// every other task on the caller's thread.
struct PanicsOnce {
  armed: Arc<atomic::AtomicBool>,
  /// The tasks it runs now, on any thread.
  running: Arc<AtomicUsize>,
}

impl TaskExecutor for PanicsOnce {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    assert!(!self.armed.swap(false, std::sync::atomic::Ordering::SeqCst), "the context refuses this task");
    self.running.fetch_add(1, Ordering::SeqCst);
    task();
    self.running.fetch_sub(1, Ordering::SeqCst);
    Ok(())
  }
}

/// A context that unwinds out of `execute` leaves the default dispatcher
/// able to hand its next tasks over. The panic does not reach the sender:
/// `sendMessage` catches what `registerForExecution` lets through
/// (`Dispatcher.scala:146-171`, `dungeon/Dispatch.scala:172-179`).
#[test]
fn the_default_dispatcher_hands_tasks_over_after_its_context_panicked() {
  let armed = Arc::new(atomic::AtomicBool::new(false));
  let running = Arc::new(AtomicUsize::new(0));
  let context = PanicsOnce { armed: Arc::clone(&armed), running: Arc::clone(&running) };
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(context)))
    // The mailbox whose hand-over panicked stays scheduled, as nothing sets it
    // idle (`Dispatcher.scala:146-171`), so the system never ends.
    .with_setup(CoordinatedShutdownSettings::defaults().with_close_actor_system_timeout(Duration::from_millis(1)));
  let mut system = ActorSystem::with_setup("PoolContextPanic", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let (names, named) = mpsc::channel();
  let first = system.actor_of(thread_name_echo(&names));
  let sender = system.dead_letters();
  first.tell("warm", sender.clone());
  named.recv_timeout(wait).expect("first actor started before arming panic");
  // The answer comes from inside a run, on the thread of `/user` that started
  // the actor. Only a mailbox whose run is over is handed over again.
  let deadline = Instant::now() + wait;
  while running.load(Ordering::SeqCst) > 0 && Instant::now() < deadline {
    thread::yield_now();
  }
  assert_eq!(running.load(Ordering::SeqCst), 0, "the run that answered is over");
  armed.store(true, atomic::Ordering::SeqCst);
  first.tell("lost", sender.clone());
  assert!(!armed.load(atomic::Ordering::SeqCst), "the context panicked on the task it was handed");
  let (second_names, second_named) = mpsc::channel();
  let second = system.actor_of(thread_name_echo(&second_names));
  second.tell("after the panic", sender);
  second_named.recv_timeout(wait).expect("the dispatcher handed the next task over");
}

/// Forwards the text of each `Debug` event it gets.
struct DebugForward {
  texts: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for DebugForward {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(debug) = message.downcast_ref::<Debug>() {
      self.texts.lock().unwrap().send(debug.message().expect("the event carries a message").to_string()).unwrap();
    };
    Ok(())
  }
}

/// Runs each task on a thread of its own after a short delay, so that a
/// caller that hands it a task has returned before the task runs.
struct LateThreads;

impl TaskExecutor for LateThreads {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    thread::spawn(move || {
      thread::sleep(TestTimeFactor::from_env().dilated(Duration::from_millis(100)));
      task();
    });
    Ok(())
  }
}

/// The debug event of the event stream's unsubscriber is published by the
/// thread of the default dispatcher that delivers the notice, after the
/// caller that polled the notice from the boundary has returned.
#[test]
fn a_pool_thread_publishes_the_debug_event_of_the_unsubscriber() {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(LateThreads)));
  let mut system = ActorSystem::with_setup("PoolUnsubscriberDebug", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let stream = EventStream::new(system.downgrade(), true);
  stream.start_unsubscriber();
  let (texts, received) = mpsc::channel();
  let texts = Arc::new(Mutex::new(texts));
  let observer = system.actor_of(Props::new(move || DebugForward { texts: Arc::clone(&texts) }));
  assert!(stream.subscribe(Some(observer.clone()), EventClass::of::<Debug>()));
  system.run_one();
  let watching = format!("watching {observer} in order to unsubscribe from EventStream when it terminates");
  let deadline = Instant::now() + wait;
  loop {
    let left = deadline.saturating_duration_since(Instant::now());
    let text = received.recv_timeout(left).expect("the unsubscriber published its debug event");
    if text == watching {
      break;
    }
  }
}

/// An executor registered under the empty dispatcher id could never be
/// selected, as an actor that names the empty id runs on the default one.
#[test]
#[should_panic(expected = "non-empty dispatcher id")]
fn an_executor_needs_a_non_empty_dispatcher_id() {
  drop(Dispatchers::with_defaults().with_executor("", two_threads(), Throughput::new(5)));
}

/// Fails on `"fail"`, and reports on `restarts` when the guardian restarts
/// it.
struct FailsOnce {
  restarts: Arc<Mutex<mpsc::Sender<()>>>,
}

impl Actor for FailsOnce {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"fail") {
      panic::panic_any("the actor fails");
    };
    Ok(())
  }

  fn post_restart(&mut self, _context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.restarts.lock().unwrap().send(()).unwrap();
    Ok(())
  }
}

/// A top-level actor on another pool fails, and the user guardian, whose
/// dispatcher runs its tasks on the caller's thread, decides on the failure
/// once the actor's run has returned.
#[test]
fn the_guardian_on_an_inline_context_decides_on_a_failure_from_another_pool() {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(InlineTaskExecutor)))
    .with_setup(Dispatchers::with_defaults().with_executor("worker", two_threads(), Throughput::new(5)));
  let mut system = ActorSystem::with_setup("PoolInlineGuardian", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let (restarts, restarted) = mpsc::channel();
  let restarts = Arc::new(Mutex::new(restarts));
  let actor =
    system.actor_of(Props::new(move || FailsOnce { restarts: Arc::clone(&restarts) }).with_dispatcher("worker"));
  actor.tell("fail", system.dead_letters());
  restarted.recv_timeout(wait).expect("the guardian restarted the actor");
}

/// The dispatch settings that make the default dispatcher an alias of
/// `target`.
fn default_aliased_to(target: &str) -> DispatchSettings {
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher(DEFAULT_DISPATCHER_ID, target);
  settings
}

/// The default dispatcher is an alias of a dispatcher with no executor of
/// its own: the `BootstrapSetup`'s execution context runs the actors that
/// name no dispatcher, which run on that dispatcher (#1630).
#[test]
fn the_bootstrap_context_runs_the_dispatcher_the_default_one_leads_to() {
  let dispatchers =
    Dispatchers::new(vec![DispatcherConfig { id: "manual-target".into(), kind: DispatcherKind::ForkJoin }]);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(default_aliased_to("manual-target"))
    .with_setup(dispatchers)
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(NamedThreads)));
  let mut system = ActorSystem::with_setup("PoolAliasedBootstrap", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let (names, named) = mpsc::channel();
  let echo = system.actor_of(thread_name_echo(&names));
  echo.tell("what's the name?", system.dead_letters());
  assert_eq!(named.recv_timeout(wait).expect("the actor ran on the context"), "bootstrap-context");
}

/// The default dispatcher is an alias of a dispatcher with an executor: the
/// user guardian's turn that starts a top-level actor runs on that executor
/// too, with no caller driving the system by hand (#1630).
#[test]
fn the_guardian_runs_on_the_dispatcher_the_default_one_leads_to() {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(default_aliased_to("worker"))
    .with_setup(Dispatchers::with_defaults().with_executor("worker", two_threads(), Throughput::new(5)));
  let mut system = ActorSystem::with_setup("PoolAliasedWorker", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let (names, named) = mpsc::channel();
  let echo = system.actor_of(thread_name_echo(&names));
  echo.tell("what's the name?", system.dead_letters());
  let name = named.recv_timeout(wait).expect("the actor started and ran on the worker's executor");
  assert!(name.starts_with("PoolAliasedWorker-worker-"), "ran on {name:?}");
}

/// The default dispatcher can alias a pinned dispatcher, running user actors
/// and the dead letter listener on distinct dedicated pinned threads (#1566).
#[test]
fn the_default_dispatcher_can_lead_to_a_pinned_one() {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(default_aliased_to("pinned"))
    .with_setup(Dispatchers::with_defaults().with_pinned("pinned", two_threads()))
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(NamedThreads)));
  let mut system = ActorSystem::with_setup("PoolAliasedPinned", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  assert_eq!(system.dispatcher().throughput(), Throughput::new(u32::MAX));

  let (sink_tx, sink_rx) = mpsc::channel();
  system.set_event_sink(Arc::new(RecordingThreadSink { events: Arc::new(Mutex::new(sink_tx)) }));
  let _listener = system.start_dead_letter_listener(DeadLetterSettings::new(DeadLetterLogLimit::Unlimited, None));

  let (tx, rx) = mpsc::channel();
  let actor = system.actor_of(thread_id_echo(&tx));
  let dead = system.dead_letters();
  actor.tell("ping", dead.clone());
  dead.tell("undelivered", dead.clone());

  let (actor_tid, actor_name) = rx.recv_timeout(wait).expect("actor ran on aliased pinned executor");
  let (dl_tid, dl_name) = sink_rx.recv_timeout(wait).expect("dead letter listener ran on aliased pinned executor");
  assert!(actor_name.starts_with("PoolAliasedPinned-pinned-"), "actor ran on {actor_name:?}");
  assert!(dl_name.starts_with("PoolAliasedPinned-pinned-"), "dead letter listener ran on {dl_name:?}");
  assert_ne!(actor_tid, dl_tid, "actor and dead letter listener must use distinct pinned threads");
  system.terminate_and_run();
  assert!(system.is_terminated());
}

/// The default dispatcher cannot lead to the empty name, which names no
/// dispatcher: the system refuses to start, as Pekko's
/// `defaultGlobalDispatcher` throws `ConfigurationException` (#1630).
#[test]
#[should_panic(expected = "leads to the empty dispatcher name")]
fn the_default_dispatcher_cannot_lead_to_the_empty_name() {
  let mut settings = default_aliased_to("");
  settings.define_dispatcher("", MailboxDefinition::new(None, None));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(settings)
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(NamedThreads)));
  drop(ActorSystem::with_setup("PoolAliasedEmpty", Arc::new(ChannelBoundary::new()), setup));
}

/// The default dispatcher is an alias of a dispatcher with an executor of
/// its own: that dispatcher keeps its executor, and the `BootstrapSetup`'s
/// execution context does not take its place (#1630).
#[test]
fn a_dispatcher_with_its_own_executor_keeps_it_under_a_bootstrap_context() {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(default_aliased_to("worker"))
    .with_setup(Dispatchers::with_defaults().with_executor("worker", two_threads(), Throughput::new(5)))
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(NamedThreads)));
  let mut system = ActorSystem::with_setup("PoolAliasedOwnExecutor", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let (names, named) = mpsc::channel();
  let echo = system.actor_of(thread_name_echo(&names));
  echo.tell("what's the name?", system.dead_letters());
  let name = named.recv_timeout(wait).expect("the actor ran on the worker's executor");
  assert!(name.starts_with("PoolAliasedOwnExecutor-worker-"), "ran on {name:?}");
}

/// With no alias, the `BootstrapSetup`'s execution context runs the default
/// dispatcher even when `Dispatchers` registers an executor for it, as
/// before #1630.
#[test]
fn the_bootstrap_context_takes_the_default_dispatcher_over_its_registered_executor() {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5)))
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(NamedThreads)));
  let mut system = ActorSystem::with_setup("PoolBootstrapOverRegistered", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let (names, named) = mpsc::channel();
  let echo = system.actor_of(thread_name_echo(&names));
  echo.tell("what's the name?", system.dead_letters());
  assert_eq!(named.recv_timeout(wait).expect("the actor ran on the context"), "bootstrap-context");
}

/// A thread name starts with `<system>-<dispatcher>-` only on the dispatcher's own
/// executor, never on the given context.
fn runs_under_a_given_context(
  system_name: &str,
  dispatchers: Dispatchers,
  settings: DispatchSettings,
  dispatcher: &str,
) -> String {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(settings)
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(NamedThreads)));
  let mut system = ActorSystem::with_setup(system_name, Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let (names, named) = mpsc::channel();
  let echo = system.actor_of(thread_name_echo(&names).with_dispatcher(dispatcher));
  echo.tell("what's the name?", system.dead_letters());
  let actor = named.recv_timeout(wait).expect("the actor ran without a caller that drives it");
  // A task of the dispatcher runs where its actors do (`AbstractDispatcher.scala:208-218`).
  let context = system.dispatcher_execution_context(dispatcher).expect("the dispatcher runs tasks");
  let task = Box::new(move || names.send(thread::current().name().unwrap_or("").to_string()).unwrap());
  assert!(context.execute(task).is_ok());
  let task = named.recv_timeout(wait).expect("the task ran");
  let id = |thread: &str| thread.rsplit_once('-').map_or("", |(id, _)| id).to_string();
  assert_eq!(id(&task), id(&actor));
  system.terminate_and_run();
  actor
}

/// Pekko gives the `ExecutionContext` of the system to the `default-executor`
/// alone (`AbstractDispatcher.scala:441-446, 602-624`). A dispatcher whose
/// section names another executor runs on that one, whether the setup registers a
/// factory for it or the boundary has the only one, and whichever table names it.
#[test]
fn a_dispatcher_that_names_an_executor_does_not_run_on_the_given_context() {
  let fork_join =
    ExecutorSettings::empty().with_executor(ExecutorKind::ForkJoin).with_parallelism_min(2).with_parallelism_max(2);
  let mut names_default = DispatchSettings::new();
  names_default.set_dispatcher_executor_settings(DEFAULT_DISPATCHER_ID, fork_join);
  let registered =
    || Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5));
  let cases = [
    (
      "NamedByDispatchers",
      Dispatchers::with_defaults().with_executor_settings(DEFAULT_DISPATCHER_ID, fork_join),
      DispatchSettings::new(),
      DEFAULT_DISPATCHER_ID,
    ),
    ("NamedBySettings", Dispatchers::with_defaults(), names_default.clone(), DEFAULT_DISPATCHER_ID),
    ("NamedAndRegistered", registered(), names_default, DEFAULT_DISPATCHER_ID),
    (
      "NamedByAnother",
      Dispatchers::with_defaults().with_executor_settings("worker", fork_join),
      DispatchSettings::new(),
      "worker",
    ),
    (
      "NamedByAnotherOverRegistered",
      registered().with_executor_settings("worker", fork_join),
      DispatchSettings::new(),
      "worker",
    ),
  ];
  for (system, dispatchers, settings, dispatcher) in cases {
    let thread = runs_under_a_given_context(system, dispatchers, settings, dispatcher);
    assert!(thread.starts_with(&format!("{system}-{dispatcher}-")), "{system} ran on {thread:?}");
  }
}

/// A section that names the `default-executor`, or no executor, runs on the given
/// context, whatever else it sets (`AbstractDispatcher.scala:441-446`).
#[test]
fn a_dispatcher_on_the_default_executor_runs_on_the_given_context() {
  let default = ExecutorSettings::empty().with_executor(ExecutorKind::Default);
  let sized = ExecutorSettings::empty().with_parallelism_max(2);
  for (system, settings) in [("NamesDefaultExecutor", default), ("NamesNoExecutor", sized)] {
    for dispatcher in [DEFAULT_DISPATCHER_ID, "worker"] {
      let dispatchers = Dispatchers::with_defaults().with_executor_settings(dispatcher, settings);
      let thread = runs_under_a_given_context(system, dispatchers, DispatchSettings::new(), dispatcher);
      assert_eq!(thread, "bootstrap-context", "{system}, {dispatcher}");
    }
  }
}

/// When the default dispatcher is an alias of a dispatcher with an executor of
/// its own, config-only dispatchers inherit that resolved default's throughput
/// and factory rather than an overridden registration on `DEFAULT_DISPATCHER_ID`.
#[test]
fn fallback_follows_the_resolved_default_dispatcher_alias() {
  let dispatchers =
    Dispatchers::new(vec![DispatcherConfig { id: "balancing".into(), kind: DispatcherKind::Balancing }])
      .with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5))
      .with_executor("worker", two_threads(), Throughput::new(11));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(default_aliased_to("worker"))
    .with_setup(dispatchers);
  let system = ActorSystem::with_setup("PoolFallbackAlias", Arc::new(ChannelBoundary::new()), setup);
  let balancing = system.lookup_dispatcher("balancing").expect("balancing is configured");
  assert_eq!(balancing.throughput(), Throughput::new(11));
}

/// A config-only `Pinned` dispatcher without any executor factory stays manual,
/// so `lookup_dispatcher` reports `MANUAL_THROUGHPUT` (5), not `u32::MAX`.
#[test]
fn pinned_dispatcher_without_factory_reports_manual_throughput() {
  let dispatchers = Dispatchers::new(vec![DispatcherConfig { id: "my-pinned".into(), kind: DispatcherKind::Pinned }]);
  let setup = ActorSystemSetup::empty().with_setup(dispatchers);
  let system = ActorSystem::with_setup("PinnedManualLookup", Arc::new(ChannelBoundary::new()), setup);
  let dispatcher = system.lookup_dispatcher("my-pinned").expect("pinned is configured");
  assert_eq!(dispatcher.throughput(), Throughput::new(5));
}

/// `Manual` and `CallingThread` dispatchers do not inherit the default pool
/// fallback even when the default dispatcher has a thread pool executor.
#[test]
fn manual_and_calling_thread_dispatchers_do_not_inherit_pool_fallback() {
  let dispatchers = Dispatchers::new(vec![
    DispatcherConfig { id: "manual-disp".into(), kind: DispatcherKind::Manual },
    DispatcherConfig { id: "calling-disp".into(), kind: DispatcherKind::CallingThread },
  ])
  .with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(9));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("ManualExcluded", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let poll = dilated(&system, Duration::from_millis(5));
  assert_eq!(system.lookup_dispatcher("manual-disp").expect("manual").throughput(), Throughput::new(5));
  assert_eq!(system.lookup_dispatcher("calling-disp").expect("calling").throughput(), Throughput::new(5));

  let (names, named) = mpsc::channel();
  let manual_actor = system.actor_of(thread_name_echo(&names).with_dispatcher("manual-disp"));
  manual_actor.tell("ping", system.dead_letters());
  assert!(
    named.recv_timeout(dilated(&system, Duration::from_millis(50))).is_err(),
    "manual-disp must not run on a background pool"
  );
  let deadline = Instant::now() + wait;
  let manual_thread = loop {
    system.run_until_idle();
    match named.try_recv() {
      | Ok(name) => break name,
      | Err(mpsc::TryRecvError::Empty) => {
        assert!(std::time::Instant::now() < deadline, "manual-disp ran when driven manually");
        thread::sleep(poll);
      },
      | Err(mpsc::TryRecvError::Disconnected) => panic!("manual-disp sender disconnected"),
    }
  };
  assert!(!manual_thread.starts_with("ManualExcluded-manual-disp-"), "ran on pool {manual_thread:?}");

  let (names, named) = mpsc::channel();
  let calling_actor = system.actor_of(thread_name_echo(&names).with_dispatcher("calling-disp"));
  calling_actor.tell("ping", system.dead_letters());
  let deadline = Instant::now() + wait;
  let calling_thread = loop {
    system.run_until_idle();
    match named.try_recv() {
      | Ok(name) => break name,
      | Err(mpsc::TryRecvError::Empty) => {
        assert!(std::time::Instant::now() < deadline, "calling-disp ran without a dedicated pool");
        thread::sleep(poll);
      },
      | Err(mpsc::TryRecvError::Disconnected) => panic!("calling-disp sender disconnected"),
    }
  };
  assert!(!calling_thread.starts_with("ManualExcluded-calling-disp-"), "ran on pool {calling_thread:?}");
}

/// An alias pointing to a deployment `pool-dispatcher` resolves in both
/// verification and mailbox capacity lookup, and runs on the pool dispatcher.
#[test]
fn alias_to_deployment_pool_dispatcher_creates_and_runs_actor() {
  let pool_id = "pekko.actor.deployment./pool1.pool-dispatcher";
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher("pool-alias", pool_id);
  let deployer = Deployer::from_sections([(
    "/pool1".to_string(),
    DeploymentSection {
      router: RouterSelection::RandomPool.into(),
      nr_of_instances: NumberOfInstances::Value(2).into(),
      pool_dispatcher_given: true,
      ..DeploymentSection::empty()
    },
  )])
  .expect("the deployment is valid");
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(settings)
    .with_setup(dispatchers)
    .with_setup(deployer);
  let mut system = ActorSystem::with_setup("AliasPoolDisp", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let (names, named) = mpsc::channel();
  let actor = system
    .try_actor_of(thread_name_echo(&names).with_dispatcher("pool-alias"), None)
    .expect("alias to deployment pool-dispatcher is configured");
  actor.tell("ping", system.dead_letters());
  let name = named.recv_timeout(wait).expect("actor ran on deployment pool-dispatcher");
  assert!(name.starts_with(&format!("AliasPoolDisp-{pool_id}-")), "ran on {name:?}");
}

/// An executor that refuses every ticket once `refuse` is set, and counts in
/// `running` the tickets it took that have not ended yet.
struct Refusing {
  inner: Box<dyn DispatcherExecutor>,
  refuse: Arc<AtomicBool>,
  refused: Arc<AtomicUsize>,
  running: Arc<AtomicUsize>,
}

/// One ticket a [`Refusing`] took; it ends when the ticket returns, unwinds,
/// or is dropped without running.
struct RunningTicket(Arc<AtomicUsize>);

impl Drop for RunningTicket {
  fn drop(&mut self) {
    self.0.fetch_sub(1, Ordering::SeqCst);
  }
}

impl DispatcherExecutor for Refusing {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.refuse.load(Ordering::SeqCst) {
      self.refused.fetch_add(1, Ordering::SeqCst);
      return Err(RejectedExecution::new(task).into());
    }
    self.running.fetch_add(1, Ordering::SeqCst);
    let ticket = RunningTicket(Arc::clone(&self.running));
    self.inner.execute(Runnable::new(move || {
      let _ticket = ticket;
      task.run();
    }))
  }

  fn shutdown(&self) {
    self.inner.shutdown();
  }
}

struct RefusingFactory {
  refuse: Arc<AtomicBool>,
  refused: Arc<AtomicUsize>,
  running: Arc<AtomicUsize>,
}

impl DispatcherExecutorFactory for RefusingFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    let inner = ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).unwrap()).create(name);
    Box::new(Refusing {
      inner,
      refuse: Arc::clone(&self.refuse),
      refused: Arc::clone(&self.refused),
      running: Arc::clone(&self.running),
    })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// Counts the refusals it is told of, and holds the first until it is let
/// go.
struct HoldingSink {
  refusals: AtomicUsize,
  first: Mutex<mpsc::Sender<()>>,
  release: Mutex<mpsc::Receiver<()>>,
  wait: Duration,
}

impl EventSink for HoldingSink {
  fn publish(&self, event: &dyn LogEvent) {
    if event.message() != Some("registerForExecution was rejected twice!") {
      return;
    }
    if self.refusals.fetch_add(1, Ordering::SeqCst) == 0 {
      self.first.lock().unwrap().send(()).unwrap();
      self.release.lock().unwrap().recv_timeout(self.wait).expect("the test lets the first report go");
    }
  }

  fn as_any(&self) -> &(dyn Any + Send + Sync) {
    self
  }
}

/// Waits until `done` holds, failing with `what` once `within` has passed.
fn await_condition(within: Duration, what: &str, done: impl Fn() -> bool) {
  let deadline = Instant::now() + within;
  while !done() {
    assert!(Instant::now() < deadline, "{what}");
    thread::yield_now();
  }
}

/// A refusal met on another thread while one is being reported is reported
/// too, after it: only a refusal met while the report itself is delivered,
/// on the same thread, is not reported again (#1564).
#[test]
fn a_refusal_on_another_thread_during_a_report_is_reported_too() {
  let refuse = Arc::new(AtomicBool::new(false));
  let refused = Arc::new(AtomicUsize::new(0));
  let running = Arc::new(AtomicUsize::new(0));
  let factory =
    RefusingFactory { refuse: Arc::clone(&refuse), refused: Arc::clone(&refused), running: Arc::clone(&running) };
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5))
    .with_executor("refusing", Arc::new(factory), Throughput::new(5));
  let mut system = pooled_system("PoolRefusalReports", dispatchers);
  let wait = dilated_wait(&system);
  let (first_tx, first) = mpsc::channel();
  let (release, release_rx) = mpsc::channel();
  let sink = Arc::new(HoldingSink {
    refusals: AtomicUsize::new(0),
    first: Mutex::new(first_tx),
    release: Mutex::new(release_rx),
    wait,
  });
  system.set_event_sink(sink.clone());
  let (names, named) = mpsc::channel();
  let one = system.actor_of(thread_name_echo(&names).with_dispatcher("refusing"));
  let two = system.actor_of(thread_name_echo(&names).with_dispatcher("refusing"));
  for actor in [&one, &two] {
    actor.tell("started?", system.dead_letters());
    named.recv_timeout(wait).expect("the actor runs before the executor refuses");
  }
  // The name comes from inside `receive`, while the run still holds the
  // mailbox's scheduled bit: a message sent then is taken by that run and
  // never handed to the executor (`Dispatcher.registerForExecution` finds
  // the mailbox scheduled, `Mailbox.processMailbox` takes it within the
  // throughput). Each ticket ends only after its run has set the mailbox
  // idle, so both mailboxes are idle once no ticket runs.
  await_condition(wait, "the runs of the first messages end", || running.load(Ordering::SeqCst) == 0);
  refuse.store(true, Ordering::SeqCst);
  let sender = system.dead_letters();
  let reporting = thread::spawn({
    let sender = sender.clone();
    move || one.tell("refused", sender)
  });
  first.recv_timeout(wait).expect("the first refusal is being reported");
  let other = thread::spawn(move || two.tell("refused too", sender));
  // The other thread's ticket is refused twice and reported while the first
  // report is still held.
  await_condition(wait, "the other thread's refusal is reported during the first report", || {
    sink.refusals.load(Ordering::SeqCst) == 2
  });
  assert_eq!(refused.load(Ordering::SeqCst), 4, "each thread's ticket is refused twice");
  release.send(()).unwrap();
  reporting.join().unwrap();
  other.join().unwrap();
  assert_eq!(sink.refusals.load(Ordering::SeqCst), 2, "both refusals are reported");
  // The end of the system waits for each of its actors.
  refuse.store(false, Ordering::SeqCst);
}

/// Holds its system's permit while waiting on `release`.
struct PermitHolder {
  holding: Arc<Mutex<mpsc::Sender<()>>>,
  release: Arc<Mutex<mpsc::Receiver<()>>>,
  wait: Duration,
}

impl Actor for PermitHolder {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.holding.lock().unwrap().send(()).unwrap();
    self.release.lock().unwrap().recv_timeout(self.wait).expect("test releases permit holder");
    Ok(())
  }
}

/// Sends a message to `target` in another system and reports whether `tell` returned cleanly.
struct CrossSystemSender {
  target: ActorRef,
  sent: Arc<Mutex<mpsc::Sender<Result<(), String>>>>,
}

impl Actor for CrossSystemSender {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let target = self.target.clone();
    let sender = context.self_ref();
    let outcome = panic::catch_unwind(panic::AssertUnwindSafe(|| {
      target.tell("from-a", sender);
    }))
    .map_err(|payload| {
      payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("non-string panic")
        .to_string()
    });
    self.sent.lock().unwrap().send(outcome).unwrap();
    Ok(())
  }
}

/// Records when a message arrives.
struct DeliveryProbe {
  delivered: Arc<Mutex<mpsc::Sender<String>>>,
}

impl Actor for DeliveryProbe {
  fn receive(&mut self, _context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if let Some(text) = message.downcast_ref::<&str>() {
      self.delivered.lock().unwrap().send((*text).to_string()).unwrap();
    };
    Ok(())
  }
}

/// Sending from an actor of system A to an actor of system B whose default
/// #1630 / #1224: Telling an actor in system B whose default dispatcher runs on
/// an inline execution context from an actor running in system A delivers
/// immediately in parallel even while another actor in system B is busy on a
/// worker dispatcher.
#[test]
fn telling_an_inline_default_dispatcher_from_another_system_delivers_in_parallel() {
  let dispatchers_a =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5));
  let mut system_a = pooled_system("PoolCrossA", dispatchers_a);
  let wait = dilated_wait(&system_a);

  let setup_b = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(InlineTaskExecutor)))
    .with_setup(Dispatchers::with_defaults().with_executor("worker", two_threads(), Throughput::new(5)));
  let mut system_b = ActorSystem::with_setup("PoolCrossB", Arc::new(ChannelBoundary::new()), setup_b);

  let (holding_tx, holding_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let holding_tx = Arc::new(Mutex::new(holding_tx));
  let release_rx = Arc::new(Mutex::new(release_rx));
  let holder = system_b.actor_of(
    Props::new(move || PermitHolder { holding: Arc::clone(&holding_tx), release: Arc::clone(&release_rx), wait })
      .with_dispatcher("worker"),
  );

  let (delivered_tx, delivered_rx) = mpsc::channel();
  let delivered_tx = Arc::new(Mutex::new(delivered_tx));
  let target = system_b.actor_of(Props::new(move || DeliveryProbe { delivered: Arc::clone(&delivered_tx) }));

  let (sent_tx, sent_rx) = mpsc::channel();
  let sent_tx = Arc::new(Mutex::new(sent_tx));
  let target_for_a = target.clone();
  let sender_actor = system_a
    .actor_of(Props::new(move || CrossSystemSender { target: target_for_a.clone(), sent: Arc::clone(&sent_tx) }));

  target.tell("warmup", system_b.dead_letters());
  assert_eq!(delivered_rx.recv_timeout(wait).expect("warmup delivered"), "warmup");

  // Keep an unrelated actor in B busy on B's worker dispatcher.
  holder.tell("hold", system_b.dead_letters());
  holding_rx.recv_timeout(wait).expect("worker entered receive in B");

  // Tell target in B from an actor running in A; delivery must happen
  // immediately without waiting for the unrelated worker actor in B.
  sender_actor.tell("go", system_a.dead_letters());
  let tell_result = sent_rx.recv_timeout(wait).expect("sender in A completed without blocking on B");
  assert_eq!(tell_result, Ok(()), "cross-system tell must not panic while an unrelated actor in B runs");
  assert_eq!(
    delivered_rx.recv_timeout(wait).expect("message delivered in parallel while unrelated actor in B is busy"),
    "from-a"
  );

  release_tx.send(()).unwrap();
}

struct BarrierActor {
  barrier: Arc<Barrier>,
  done: Arc<Mutex<mpsc::Sender<()>>>,
}

impl Actor for BarrierActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), supervision::ActorError> {
    self.barrier.wait();
    self.done.lock().unwrap().send(()).unwrap();
    Ok(())
  }
}

/// #1224 / #2230: Physical proof of true multi-thread mailbox parallelism.
/// Two actors must be inside `receive` at the exact same instant to pass the
/// `Barrier(2)`; under a single system-wide permit this deadlocks.
#[test]
fn two_actors_run_in_parallel_across_barrier() {
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5));
  let mut system = pooled_system("PoolBarrierParallel", dispatchers);
  let wait = dilated_wait(&system);
  let barrier = Arc::new(Barrier::new(2));
  let (done_tx, done_rx) = mpsc::channel();
  let done_tx = Arc::new(Mutex::new(done_tx));
  let a = system.actor_of(Props::new({
    let barrier = Arc::clone(&barrier);
    let done = Arc::clone(&done_tx);
    move || BarrierActor { barrier: Arc::clone(&barrier), done: Arc::clone(&done) }
  }));
  let b = system.actor_of(Props::new({
    let barrier = Arc::clone(&barrier);
    let done = Arc::clone(&done_tx);
    move || BarrierActor { barrier: Arc::clone(&barrier), done: Arc::clone(&done) }
  }));
  a.tell("go", system.dead_letters());
  b.tell("go", system.dead_letters());
  done_rx.recv_timeout(wait).expect("first actor passed Barrier(2)");
  done_rx.recv_timeout(wait).expect("second actor passed Barrier(2)");
  let end = system.terminate_and_run();
  assert!(end.is_completed());
}

/// A config-only `Pinned` dispatcher does not inherit a `BootstrapSetup`
/// execution context, which cannot guarantee a dedicated thread per actor.
/// When the default dispatcher also has a `ThreadPoolExecutorFactory`, the
/// config-only `Pinned` dispatcher inherits that factory instead.
#[test]
fn pinned_dispatcher_does_not_inherit_bootstrap_execution_context() {
  let dispatchers = Dispatchers::new(vec![DispatcherConfig { id: "my-pinned".into(), kind: DispatcherKind::Pinned }]);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(NamedThreads)));
  let mut system = ActorSystem::with_setup("PinnedNoBootstrap", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let poll = dilated(&system, Duration::from_millis(5));
  assert_eq!(system.lookup_dispatcher("my-pinned").expect("pinned is configured").throughput(), Throughput::new(5));
  let (names, named) = mpsc::channel();
  let actor = system.actor_of(thread_name_echo(&names).with_dispatcher("my-pinned"));
  actor.tell("ping", system.dead_letters());
  assert!(
    named.recv_timeout(dilated(&system, Duration::from_millis(50))).is_err(),
    "config-only pinned dispatcher must not run on BootstrapSetup execution context"
  );
  let deadline = Instant::now() + wait;
  let thread_name = loop {
    system.run_until_idle();
    match named.try_recv() {
      | Ok(name) => break name,
      | Err(mpsc::TryRecvError::Empty) => {
        assert!(std::time::Instant::now() < deadline, "manual pinned actor ran when driven");
        thread::sleep(poll);
      },
      | Err(mpsc::TryRecvError::Disconnected) => panic!("pinned sender disconnected"),
    }
  };
  assert_ne!(thread_name, "bootstrap-context");
}

struct SendOnDrop(Option<mpsc::Sender<()>>);

impl Drop for SendOnDrop {
  fn drop(&mut self) {
    if let Some(tx) = self.0.take() {
      let _ = tx.send(());
    }
  }
}

struct ReleaseOnWaitSignal {
  inner: Box<dyn WakeSignal>,
  armed: Arc<AtomicBool>,
  reached_wait: Arc<AtomicBool>,
  release: Arc<Mutex<Option<mpsc::Sender<()>>>>,
}

impl WakeSignal for ReleaseOnWaitSignal {
  fn notify(&self) {
    self.inner.notify();
  }

  fn wait(&self, max: Duration) -> bool {
    if self.armed.load(Ordering::Acquire) {
      self.reached_wait.store(true, Ordering::Release);
      if let Some(tx) = self.release.lock().unwrap().take() {
        let _ = tx.send(());
      }
    }
    self.inner.wait(max)
  }
}

struct ReleaseOnWaitFactory {
  armed: Arc<AtomicBool>,
  reached_wait: Arc<AtomicBool>,
  release: Arc<Mutex<Option<mpsc::Sender<()>>>>,
}

impl WakeSignalFactory for ReleaseOnWaitFactory {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(ReleaseOnWaitSignal {
      inner: CondvarSignalFactory.new_signal(),
      armed: Arc::clone(&self.armed),
      reached_wait: Arc::clone(&self.reached_wait),
      release: Arc::clone(&self.release),
    })
  }
}

/// Deterministic regression for #2242: when a pool worker has popped the
/// `InternalTaskExecutor` task (emptying the queue) and is still executing
/// `CoordinatedShutdown::drive()` before `begin_termination()`,
/// `terminate_and_run()` must wait for that in-flight worker instead of
/// returning early with an incomplete `TerminationFuture`.
#[test]
fn terminate_and_run_waits_for_in_flight_internal_task_on_pool_worker() {
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let _cleanup = SendOnDrop(Some(release_tx.clone()));
  let wait_armed = Arc::new(AtomicBool::new(false));
  let reached_wait = Arc::new(AtomicBool::new(false));
  let release_slot = Arc::new(Mutex::new(Some(release_tx)));

  let signal_factory = Arc::new(ReleaseOnWaitFactory {
    armed: Arc::clone(&wait_armed),
    reached_wait: Arc::clone(&reached_wait),
    release: Arc::clone(&release_slot),
  });
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5));
  let setup =
    ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(signal_factory)).with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("PoolInFlightInternal", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);

  let entered_tx = Arc::new(Mutex::new(Some(entered_tx)));
  let release_rx = Arc::new(Mutex::new(Some(release_rx)));
  let shutdown = system.register_extension(&CoordinatedShutdownId).expect("coordinated shutdown extension");
  shutdown
    .add_task("service-stop", "pause-in-flight-worker", move || {
      if let Some(tx) = entered_tx.lock().unwrap().take() {
        let _ = tx.send(());
      }
      if let Some(rx) = release_rx.lock().unwrap().take() {
        rx.recv_timeout(wait).expect("test releases in-flight internal worker");
      }
      future::ready(Ok(()))
    })
    .expect("task registered");

  drop(shutdown.run(ActorSystemTerminateReason));
  entered_rx.recv_timeout(wait).expect("pool worker popped internal task and entered CoordinatedShutdown");
  assert!(!system.is_terminated());
  wait_armed.store(true, Ordering::Release);

  let end = system.terminate_and_run();

  assert!(reached_wait.load(Ordering::Acquire), "terminate_and_run must wait for the worker");
  assert!(end.is_completed(), "the end is complete when terminate_and_run returns");
}

/// Deterministic regression for #2242 (same pattern): when a pool worker has
/// finished `stop_all()` and dropped the permit to run `register_on_termination`
/// callbacks and `FinishOnDrop`, `terminate_and_run()` must wait until the
/// deferred completion finishes instead of returning an incomplete future.
#[test]
fn terminate_and_run_waits_for_deferred_termination_callbacks_on_pool_worker() {
  let (entered_tx, entered_rx) = mpsc::channel();
  let (release_tx, release_rx) = mpsc::channel();
  let _cleanup = SendOnDrop(Some(release_tx.clone()));
  let wait_armed = Arc::new(AtomicBool::new(false));
  let reached_wait = Arc::new(AtomicBool::new(false));
  let release_slot = Arc::new(Mutex::new(Some(release_tx)));

  let signal_factory = Arc::new(ReleaseOnWaitFactory {
    armed: Arc::clone(&wait_armed),
    reached_wait: Arc::clone(&reached_wait),
    release: Arc::clone(&release_slot),
  });
  let dispatchers =
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(5));
  let setup =
    ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(signal_factory)).with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("PoolDeferredCompletion", Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);

  let (names, named) = mpsc::channel();
  let actor = system.actor_of(thread_name_echo(&names));
  actor.tell("warmup", system.dead_letters());
  named.recv_timeout(wait).expect("actor ran on pool");

  let entered_tx = Mutex::new(Some(entered_tx));
  let release_rx = Mutex::new(Some(release_rx));
  system
    .register_on_termination(move || {
      if let Some(tx) = entered_tx.lock().unwrap().take() {
        let _ = tx.send(());
      }
      if let Some(rx) = release_rx.lock().unwrap().take() {
        rx.recv_timeout(wait).expect("test releases deferred termination callback");
      }
    })
    .expect("callback registered");

  let shutdown = system.register_extension(&CoordinatedShutdownId).expect("coordinated shutdown extension");
  drop(shutdown.run(ActorSystemTerminateReason));
  actor.tell("trigger-termination", system.dead_letters());
  entered_rx.recv_timeout(wait).expect("pool worker entered register_on_termination callback");
  wait_armed.store(true, Ordering::Release);

  let end = system.terminate_and_run();

  assert!(reached_wait.load(Ordering::Acquire), "terminate_and_run must wait for the worker");
  assert!(end.is_completed(), "the end is complete when terminate_and_run returns");
}

/// Queues each task the system hands its default executor. A helper thread
/// runs them, in the order handed, until the test takes them over with
/// [`take_over`](Self::take_over); from then on the test runs them, one at a
/// time, on its own thread.
#[derive(Default)]
struct QueuedTasks {
  tasks: Mutex<VecDeque<Runnable>>,
  taken_over: AtomicBool,
  helper_idle: AtomicBool,
}

impl QueuedTasks {
  /// Starts the helper thread that runs the tasks until the test takes over.
  fn start_helper(self: &Arc<Self>) {
    let queue = Arc::clone(self);
    thread::spawn(move || {
      while !queue.taken_over.load(Ordering::SeqCst) {
        let task = queue.tasks.lock().unwrap().pop_front();
        match task {
          | Some(task) => task.run(),
          | None => thread::yield_now(),
        }
      }
      queue.helper_idle.store(true, Ordering::SeqCst);
    });
  }

  /// Stops the helper thread once it has run what it took, and leaves the
  /// queued tasks to the test.
  fn take_over(&self, wait: Duration) {
    self.taken_over.store(true, Ordering::SeqCst);
    let deadline = Instant::now() + wait;
    while !self.helper_idle.load(Ordering::SeqCst) {
      assert!(Instant::now() < deadline, "the helper thread finishes its task");
      thread::yield_now();
    }
  }

  /// Runs the queued tasks, and those they hand over in turn, until none is
  /// left.
  fn run_all(&self) {
    loop {
      let task = self.tasks.lock().unwrap().pop_front();
      match task {
        | Some(task) => task.run(),
        | None => return,
      }
    }
  }
}

struct Queuing(Arc<QueuedTasks>);

impl DispatcherExecutor for Queuing {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.tasks.lock().unwrap().push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

struct QueuingFactory(Arc<QueuedTasks>);

impl DispatcherExecutorFactory for QueuingFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(Queuing(Arc::clone(&self.0)))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.create(name)
  }
}

/// A system whose default executor queues its tasks on `tasks`, with one
/// actor that has run, the tasks taken over by the test with none left, and
/// a termination callback that sets the returned flag.
fn queued_system(name: &str, tasks: &Arc<QueuedTasks>, setup: ActorSystemSetup) -> (ActorSystem, Arc<AtomicBool>) {
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(QueuingFactory(Arc::clone(tasks))), Throughput::new(5))
    .with_executor(INTERNAL_DISPATCHER_ID, Arc::new(QueuingFactory(Arc::clone(tasks))), Throughput::new(5));
  let setup = setup.with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory))).with_setup(dispatchers);
  tasks.start_helper();
  let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let wait = dilated_wait(&system);
  let (names, named) = mpsc::channel();
  let actor = system.actor_of(thread_name_echo(&names));
  actor.tell("warmup", system.dead_letters());
  named.recv_timeout(wait).expect("the actor ran on the queued executor");
  tasks.take_over(wait);
  tasks.run_all();
  let ended = Arc::new(AtomicBool::new(false));
  let flag = Arc::clone(&ended);
  system.register_on_termination(move || flag.store(true, Ordering::SeqCst)).expect("callback registered");
  (system, ended)
}

/// Regression for #2317: the last phase of a coordinated shutdown requests
/// the end from a task on a pool thread, after the actors' runs have settled.
/// The pool thread drives the end on once the task returns, as it does after
/// each run of an actor; before the fix nothing drove it, and the
/// termination callbacks never ran until a caller drove the system.
#[test]
fn the_pool_drives_the_end_a_coordinated_shutdown_task_requests() {
  let tasks = Arc::new(QueuedTasks::default());
  let (mut system, ended) = queued_system("PoolQueuedShutdown", &tasks, ActorSystemSetup::empty());
  let shutdown = system.register_extension(&CoordinatedShutdownId).expect("coordinated shutdown extension");

  drop(shutdown.run(ActorSystemTerminateReason));
  tasks.run_all();

  assert!(ended.load(Ordering::SeqCst), "the pool drove the end the shutdown requested and ran the callbacks");
}

/// Regression for #2317: `terminate` without a coordinated shutdown requests
/// the end and returns, and the pool's threads complete it, as Pekko's
/// dispatcher threads complete `terminate` (`ActorSystem.scala:1120-1148`).
/// Before the fix the request handed the pool nothing, and the end waited
/// for a caller to drive the system.
#[test]
fn the_pool_drives_the_end_terminate_requests() {
  let tasks = Arc::new(QueuedTasks::default());
  let shutdown_config = CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..Default::default() };
  let setup = ActorSystemSetup::empty()
    .with_setup(CoordinatedShutdownSettings::try_from(shutdown_config).expect("valid shutdown settings"));
  let (system, ended) = queued_system("PoolQueuedTerminate", &tasks, setup);

  drop(system.terminate());
  tasks.run_all();

  assert!(ended.load(Ordering::SeqCst), "the pool drove the end terminate requested and ran the callbacks");
}

/// Regression for #2543: `terminate` and the stop of `/user` are the same call in
/// Pekko (`ActorSystem.scala:970-979`, `:1143-1148`), so the pool completes both.
/// Before the fix the end of an empty `/user` that somebody stopped waited for
/// another call into the system.
#[test]
fn the_pool_drives_the_end_the_stop_of_an_empty_guardian_begins() {
  let tasks = Arc::new(QueuedTasks::default());
  let (mut system, ended) = queued_system("PoolQueuedStop", &tasks, ActorSystemSetup::empty());
  let guardian = system.guardian();
  let warmed_up = system.resolve_actor_ref(&guardian.path().with_child("$a"));
  warmed_up.tell(PoisonPill, system.dead_letters());
  tasks.run_all();
  assert!(system.is_actor_terminated(&warmed_up), "nothing is left below /user");

  system.stop(&guardian);
  tasks.run_all();

  assert!(ended.load(Ordering::SeqCst), "the pool drove the end the stop began and ran the callbacks");
}

/// A termination hook that answers `/system` at once.
struct AnsweringHook {
  system_guardian: ActorRef,
  hooked: Arc<AtomicBool>,
}

impl Actor for AnsweringHook {
  fn pre_start(&mut self, context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    context.tell(&self.system_guardian, RegisterTerminationHook);
    Ok(())
  }

  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.is::<TerminationHook>() {
      self.hooked.store(true, Ordering::SeqCst);
      context.tell(&self.system_guardian, TerminationHookDone);
    }
    Ok(())
  }
}

/// Regression for #2337: a termination hook answers `/system` through the
/// boundary, and the pool's threads deliver the answer and complete the end
/// that `terminate` requested, as Pekko's dispatcher threads do
/// (`ActorSystem.scala:1120-1148`). Before the fix no pool thread polled the
/// boundary, and the end waited at the hooks for a caller to drive the system.
#[test]
fn the_pool_delivers_the_answer_of_a_termination_hook() {
  let tasks = Arc::new(QueuedTasks::default());
  let shutdown_config = CoordinatedShutdownConfig { run_by_actor_system_terminate: false, ..Default::default() };
  let setup = ActorSystemSetup::empty()
    .with_setup(CoordinatedShutdownSettings::try_from(shutdown_config).expect("valid shutdown settings"));
  let (mut system, ended) = queued_system("PoolQueuedHookAnswer", &tasks, setup);
  let hooked = Arc::new(AtomicBool::new(false));
  let props = Props::new({
    let system_guardian = system.system_guardian();
    let hooked = Arc::clone(&hooked);
    move || AnsweringHook { system_guardian: system_guardian.clone(), hooked: Arc::clone(&hooked) }
  });
  system.system_actor_of(props, "hook").expect("hook started");
  // The caller drives the registration, which reaches `/system` through the
  // boundary, before the end is requested.
  for _ in 0..3 {
    tasks.run_all();
    system.run_until_idle();
  }
  tasks.run_all();

  let end = system.terminate();
  tasks.run_all();

  assert!(hooked.load(Ordering::SeqCst), "the hook was asked to run");
  assert!(ended.load(Ordering::SeqCst), "the pool delivered the hook's answer and ran the callbacks");
  assert!(end.is_completed(), "the end completed without the caller driving the system");
}

/// Answers every message to its sender, so two of them keep a pool busy.
struct Bouncer {
  hits: Arc<AtomicUsize>,
}

impl Actor for Bouncer {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.hits.fetch_add(1, Ordering::Relaxed);
    context.sender().tell(message, context.self_ref());
    Ok(())
  }
}

/// Regression for #2323: the end of a run settles without the executor's
/// lock until the end is asked for. `terminate` asked for from a thread
/// outside the pool, while both of the pool's threads end run after run,
/// still completes the end, as Pekko's dispatcher threads complete
/// `terminate` (`ActorSystem.scala:1120-1148`).
#[test]
fn a_terminate_from_outside_ends_a_pool_busy_with_runs() {
  for round in 0..10 {
    let dispatchers =
      Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, two_threads(), Throughput::new(1));
    let mut system = pooled_system(&format!("PoolBusyTerminate{round}"), dispatchers);
    let wait = dilated_wait(&system);
    let hits = Arc::new(AtomicUsize::new(0));
    let bouncer = |hits: &Arc<AtomicUsize>| {
      let hits = Arc::clone(hits);
      Props::new(move || Bouncer { hits: Arc::clone(&hits) })
    };
    let ping = system.actor_of(bouncer(&hits));
    let pong = system.actor_of(bouncer(&hits));
    ping.tell("ball", pong);
    await_condition(wait, "the actors bounce the ball on the pool", || hits.load(Ordering::Relaxed) > 200);

    let end = system.terminate();

    await_condition(wait, "the pool completes the end asked for from outside", || end.is_completed());
  }
}
