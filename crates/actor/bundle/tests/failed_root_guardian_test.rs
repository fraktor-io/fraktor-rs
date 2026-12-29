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

//! What a system still does after a failure of its root guardian, and what its
//! drop frees (#2688).
//!
//! In Pekko v2.0.0 a failure of `/` stops every actor and leaves
//! `whenTerminated` open (`ActorRefProvider.scala:462-468`, `:483-490`). The
//! termination callbacks run when it completes (`ActorSystem.scala:1340-1342`),
//! and the first of them stops the scheduler (`:1093`). So none of them runs,
//! and the scheduler and the dispatchers go on.
//!
//! A system of Pekko then lives as long as its process. A value in Rust frees
//! what it owns when it is dropped, and so does such a system.

use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::{ActorSystem, WeakActorSystem};
use fraktor_actor_kernel::kernel::actor::dead_letter::DeadLetter;
use fraktor_actor_kernel::kernel::actor::scheduler::FnSchedulerTask;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::ActorError;
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, Props, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::event::EventClass;
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::DispatcherExecutorFactory;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use crate::support::{JoinedThreadsFactory, THREADS};

const THREADED: &str = "failedRootThreaded";
const PINNED: &str = "myapp.pinned-dispatcher";

fn dilated(millis: u64) -> Duration {
  TestTimeFactor::from_env().dilated(Duration::from_millis(millis))
}

fn by_hand(name: &str) -> ActorSystem {
  ActorSystem::new(name, Arc::new(ChannelBoundary::new()))
}

/// A system with a pool and a pinned dispatcher. Neither ends its threads by
/// itself during a test, because the `shutdown-timeout` is too long for that.
fn threaded(threads: &Arc<JoinedThreadsFactory>) -> ActorSystem {
  let threads = || Arc::clone(threads) as Arc<dyn DispatcherExecutorFactory>;
  let long = dilated(60_000);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, threads(), Throughput::new(5))
    .with_shutdown_timeout(DEFAULT_DISPATCHER_ID, long)
    .with_pinned(PINNED, threads())
    .with_shutdown_timeout(PINNED, long);
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  ActorSystem::with_setup(THREADED, Arc::new(ChannelBoundary::new()), setup)
}

struct Idle;

impl Actor for Idle {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn root_of(system: &ActorSystem) -> ActorRef {
  system.resolve_actor_ref(&system.guardian().path().parent())
}

fn kill_the_root(system: &mut ActorSystem) {
  root_of(system).tell(Kill, system.dead_letters());
}

/// Lets `/` fail and waits until it has ended. A watcher outside hears of that, as the
/// watchers of every actor do (`dungeon/FaultHandling.scala:262`).
fn fail_the_root(system: &mut ActorSystem) {
  let (tell, heard) = mpsc::channel();
  let mut outside = by_hand("outside");
  let watcher = outside.function_ref("watcher", move |_: Option<&ActorRef>, message: Message| {
    if message.is::<Terminated>() {
      tell.send(()).unwrap_or(());
    }
  });
  let root = root_of(system);
  system.watch(&watcher, &root);
  kill_the_root(system);
  let deadline = Instant::now() + dilated(10_000);
  while heard.try_recv().is_err() {
    assert!(Instant::now() < deadline, "`/` ends");
    system.run_until_idle();
    thread::yield_now();
  }
}

/// Runs `work` on a thread of its own, so that a call that never returns fails the test.
fn assert_returns(work: impl FnOnce() + Send + 'static) {
  let (tell, heard) = mpsc::channel();
  thread::spawn(move || {
    work();
    tell.send(()).unwrap_or(());
  });
  heard.recv_timeout(dilated(10_000)).expect("the call returns");
}

fn wait_until(what: &str, holds: impl Fn() -> bool) {
  let deadline = Instant::now() + dilated(5_000);
  while !holds() {
    assert!(Instant::now() < deadline, "{what}");
    thread::sleep(dilated(10));
  }
}

#[test]
fn a_failed_system_keeps_its_scheduler_and_its_dispatcher() {
  let mut system = threaded(&Arc::default());
  fail_the_root(&mut system);

  let (tell, heard) = mpsc::channel();
  let task = FnSchedulerTask::new(move || tell.send(thread::current().name().map(String::from)).unwrap_or(()));
  let booked = system.scheduler().schedule_once(dilated(10), Arc::new(task), system.execution_context());

  assert!(booked.is_ok(), "the scheduler takes the task");
  let thread = heard.recv_timeout(dilated(5_000)).expect("the timer fires").expect("the thread has a name");
  assert!(thread.starts_with(&format!("{THREADED}-{DEFAULT_DISPATCHER_ID}")), "it ran on {thread}");
}

// `Children.attachChild` throws, because both guardians have ended
// (`dungeon/Children.scala:313-314`).
#[test]
fn a_failed_system_takes_no_more_actors() {
  let mut system = by_hand("failedRootTakesNone");
  fail_the_root(&mut system);

  let below_user = system.actor_of_named(Props::new(|| Idle), "late").expect_err("`/user` has ended");
  let below_system = system.system_actor_of(Props::new(|| Idle), "late").expect_err("`/system` has ended");

  let refusal = "cannot create children while terminating or terminated";
  assert_eq!([below_user.to_string(), below_system.to_string()], [refusal; 2]);
}

#[test]
fn a_message_to_a_guardian_of_a_failed_system_is_a_dead_letter() {
  let mut system = by_hand("failedRootDeadLetters");
  fail_the_root(&mut system);
  let (tell, heard) = mpsc::channel();
  let mut outside = by_hand("outside");
  let listener = outside.function_ref("listener", move |_: Option<&ActorRef>, message: Message| {
    if let Some(letter) = message.downcast_ref::<DeadLetter>() {
      tell.send(letter.recipient().clone()).unwrap_or(());
    }
  });
  system.event_stream().subscribe(Some(listener), EventClass::of::<DeadLetter>());
  // Drain the `DeadLetter` emitted when `subscribe` sends `Register` to the
  // already-terminated `/system/eventStreamUnsubscriber-*` actor.
  for _ in heard.try_iter() {}

  let guardian = system.guardian();
  guardian.tell("late", system.dead_letters());
  system.run_until_idle();

  assert_eq!(heard.try_iter().collect::<Vec<_>>(), [guardian]);
}

/// Starts a thread of each dispatcher, lets `fail` do its work, and drops the system.
fn assert_the_drop_ends_every_thread(fail: fn(&mut ActorSystem)) {
  let threads = Arc::new(JoinedThreadsFactory::default());
  let mut system = threaded(&threads);
  let pinned = system.dispatcher_execution_context(PINNED).expect("a registered dispatcher");
  let (tell, heard) = mpsc::channel();
  pinned.execute(Box::new(move || tell.send(()).unwrap_or(()))).expect("the executor takes the task");
  heard.recv_timeout(dilated(5_000)).expect("the task runs");
  fail(&mut system);
  let running = [DEFAULT_DISPATCHER_ID, PINNED].map(|id| threads.running(&[&format!("{THREADED}-{id}")]));
  assert_eq!(running, [THREADS; 2], "a failure of `/` ends no dispatcher");

  assert_returns(move || drop(system));

  wait_until("the drop ends every thread", || threads.running(&[THREADED]) == 0);
}

#[test]
fn dropping_a_failed_system_ends_the_threads_of_its_dispatchers() {
  assert_the_drop_ends_every_thread(fail_the_root);
}

#[test]
fn dropping_a_system_before_its_root_guardian_has_failed_ends_the_threads_of_its_dispatchers() {
  assert_the_drop_ends_every_thread(kill_the_root);
}

#[test]
fn dropping_a_failed_system_frees_it() {
  let boundary = Arc::new(ChannelBoundary::new());
  let left = Arc::downgrade(&boundary);
  let mut system = ActorSystem::new("failedRootFreed", boundary);
  system.actor_of(Props::new(|| Idle));
  fail_the_root(&mut system);

  assert_returns(move || drop(system));

  wait_until("nobody holds the system", || left.upgrade().is_none());
}

#[test]
fn dropping_a_failed_pooled_system_frees_it() {
  let threads = Arc::new(JoinedThreadsFactory::default());
  let boundary = Arc::new(ChannelBoundary::new());
  let left = Arc::downgrade(&boundary);
  let factory = || Arc::clone(&threads) as Arc<dyn DispatcherExecutorFactory>;
  let long = dilated(60_000);
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, factory(), Throughput::new(5))
    .with_shutdown_timeout(DEFAULT_DISPATCHER_ID, long);
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
  let mut system = ActorSystem::with_setup(THREADED, boundary, setup);
  system.actor_of(Props::new(|| Idle));
  fail_the_root(&mut system);

  assert_returns(move || drop(system));

  wait_until("the drop ends every thread", || threads.running(&[THREADED]) == 0);
  wait_until("nobody holds the pooled system", || left.upgrade().is_none());
}

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<&'static str>>>);

impl Log {
  fn note(&self, entry: &'static str) {
    self.0.lock().expect("log").push(entry);
  }

  fn entries(&self) -> Vec<&'static str> {
    self.0.lock().expect("log").clone()
  }
}

/// What a termination callback holds. When it is dropped it calls the system back, from
/// its own thread and from another one. A system that has closed and holds no lock
/// refuses both calls.
struct Capture {
  system: WeakActorSystem,
  log: Log,
}

impl Capture {
  /// Registers a callback that notes when it runs.
  fn register(system: &ActorSystem, log: &Log) {
    let capture = Self { system: system.downgrade(), log: log.clone() };
    system.register_on_termination(move || capture.run()).expect("a system that has not closed");
  }

  fn run(&self) {
    self.log.note("runs");
  }

  /// A weak handle panics when nothing is left of the system.
  fn is_refused(system: &WeakActorSystem) -> bool {
    catch_unwind(AssertUnwindSafe(|| system.register_on_termination(|| {}).is_err())).unwrap_or(false)
  }
}

impl Drop for Capture {
  fn drop(&mut self) {
    let system = self.system.clone();
    let elsewhere = thread::spawn(move || Self::is_refused(&system)).join().unwrap_or(false);
    let refused = elsewhere && Self::is_refused(&self.system);
    self.log.note(if refused { "dropped by the close" } else { "dropped otherwise" });
  }
}

#[test]
fn dropping_a_failed_system_drops_its_termination_callbacks_without_running_them() {
  let log = Log::default();
  let mut system = by_hand("failedRootCallbacks");
  Capture::register(&system, &log);
  fail_the_root(&mut system);
  Capture::register(&system, &log);
  assert_eq!(log.entries(), Vec::<&str>::new(), "the system keeps them");

  assert_returns(move || drop(system));

  assert_eq!(log.entries(), ["dropped by the close"; 2]);
}

/// Owns its system. While it handles a message it lets `/` fail and drops the system.
struct Owner {
  system: Arc<Mutex<Option<ActorSystem>>>,
  root: ActorRef,
}

impl Actor for Owner {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    context.tell(&self.root, Kill);
    let system = self.system.lock().expect("the system").take();
    drop(system);
    Ok(())
  }
}

// The drop cannot wait for the end, because the actor that drops the system has yet to
// stop. The system closes when the end has come to rest after that.
#[test]
fn a_failed_system_that_its_actor_drops_closes_once_the_actor_has_stopped() {
  let log = Log::default();
  let shared = Arc::new(Mutex::new(None));
  let mut system = by_hand("failedRootOwner");
  Capture::register(&system, &log);
  let (owned, root) = (Arc::clone(&shared), root_of(&system));
  let owner = system.actor_of(Props::new(move || Owner { system: Arc::clone(&owned), root: root.clone() }));
  owner.tell("drop the system", system.dead_letters());
  let (weak, end) = (system.downgrade(), system.when_terminated());
  *shared.lock().expect("the system") = Some(system);

  assert_returns(move || weak.run_until_idle());

  // A thread of the boundary ends the system, because the actor must not.
  wait_until("the system closes", || log.entries() == ["dropped by the close"]);
  assert_eq!(end.result(), None);
}
