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

//! Ports `ActorModelSpec` as `DispatcherModelSpec` and
//! `BalancingDispatcherModelSpec` run it (Pekko v2.0.0
//! `actor-tests/src/test/scala/org/apache/pekko/actor/dispatch/ActorModelSpec.scala`, #1750).
//! A case that both classes inherit runs on each [`DispatcherType`] in turn.
//! `CallingThreadDispatcherModelSpec` inherits the cases as well and runs
//! them in `calling_thread_dispatcher_model_spec.rs`.
//!
//! The original makes its dispatcher through a configurator that mixes
//! `MessageDispatcherInterceptor` into a `Dispatcher` (`:528-543`) or a
//! `BalancingDispatcher` (`:610-625`); here the system takes the interceptor
//! through `Dispatchers::with_interceptor`, and the counts it keeps are the
//! original's `InterceptorStats`. Each case builds a system of
//! its own, so each has a dispatcher of its own, as the original's numbered
//! `test-dispatcher-N` gives each case one. `awaitStarted` has no
//! counterpart: `actor_of` returns once the actor is attached to its
//! dispatcher.
//!
//! "not process messages for a suspended actor" suspends the actor through
//! `InternalActorRef.suspend`, an internal API. `DispatcherModelSpec` and
//! `BalancingDispatcherModelSpec` run it inside the kernel
//! (`crates/actor/kernel/src/kernel/dispatch/message_dispatcher_interceptor_test.rs`),
//! and `CallingThreadDispatcherModelSpec` runs it from here.
//! "continue to process messages without failure when a thread gets
//! interrupted and doesn't throw an exception" is excluded: a Rust thread has
//! no interrupt flag (`docs/pekko-differences/1750-thread-interrupt-flag.yaml`).

use std::collections::HashMap;
use std::error::Error;
use std::fmt;
use std::hint::black_box;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
use fraktor_actor_kernel::kernel::actor::supervision::{ActorError, FailureCause};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Props, Status, Terminated};
use fraktor_actor_kernel::kernel::dispatch::{
  DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, MessageDispatcherInterceptor, SystemMessage,
  Throughput, DEFAULT_DISPATCHER_ID, DEFAULT_SHUTDOWN_TIMEOUT,
};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_kernel::kernel::pattern::{AskError, AskFuture};
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

pub(super) const TEST_DISPATCHER: &str = "test-dispatcher";
const BOSS: &str = "boss";
/// The `DefaultTimeout` of the original's test kit.
const TIMEOUT: Duration = Duration::from_secs(5);

fn dilated(duration: Duration) -> Duration {
  TestTimeFactor::from_env().dilated(duration)
}

/// A `java.util.concurrent.CountDownLatch`.
struct CountDownLatch {
  count: Mutex<usize>,
  zero: Condvar,
}

impl CountDownLatch {
  fn new(count: usize) -> Arc<Self> {
    Arc::new(Self { count: Mutex::new(count), zero: Condvar::new() })
  }

  fn count_down(&self) {
    let mut count = self.count.lock().unwrap();
    if *count > 0 {
      *count -= 1;
      if *count == 0 {
        self.zero.notify_all();
      }
    }
  }

  fn count(&self) -> usize {
    *self.count.lock().unwrap()
  }

  /// Waits at most `max` for the count to reach zero.
  fn await_for(&self, max: Duration) -> bool {
    let count = self.count.lock().unwrap();
    let (count, _) = self.zero.wait_timeout_while(count, max, |count| *count > 0).unwrap();
    *count == 0
  }
}

fn assert_count_down(latch: &CountDownLatch, wait: Duration, hint: &str) {
  assert!(
    latch.await_for(wait),
    "Failed to count down within {} millis (count at {}). {hint}",
    wait.as_millis(),
    latch.count()
  );
}

/// `InterceptorStats`.
#[derive(Default)]
struct InterceptorStats {
  suspensions: AtomicU64,
  resumes: AtomicU64,
  registers: AtomicU64,
  unregisters: AtomicU64,
  msgs_received: AtomicU64,
  msgs_processed: AtomicU64,
  restarts: AtomicU64,
}

impl InterceptorStats {
  fn snapshot(&self) -> Counts {
    Counts {
      suspensions: self.suspensions.load(Ordering::SeqCst),
      resumes: self.resumes.load(Ordering::SeqCst),
      registers: self.registers.load(Ordering::SeqCst),
      unregisters: self.unregisters.load(Ordering::SeqCst),
      msgs_received: self.msgs_received.load(Ordering::SeqCst),
      msgs_processed: self.msgs_processed.load(Ordering::SeqCst),
      restarts: self.restarts.load(Ordering::SeqCst),
    }
  }
}

/// The counts `assertRefDefaultZero` compares, zero unless given.
#[derive(Default, Clone, Copy, PartialEq, Eq, Debug)]
struct Counts {
  suspensions: u64,
  resumes: u64,
  registers: u64,
  unregisters: u64,
  msgs_received: u64,
  msgs_processed: u64,
  restarts: u64,
}

/// `MessageDispatcherInterceptor`: the stats of each actor and the stops of
/// the dispatcher.
#[derive(Default)]
pub(super) struct Interceptor {
  stats: Mutex<HashMap<ActorRef, Arc<InterceptorStats>>>,
  stops: AtomicU64,
}

impl Interceptor {
  fn get_stats(&self, actor: &ActorRef) -> Arc<InterceptorStats> {
    Arc::clone(self.stats.lock().unwrap().entry(actor.clone()).or_default())
  }

  pub(super) fn stops(&self) -> u64 {
    self.stops.load(Ordering::SeqCst)
  }

  /// How many actors have registered, and how many have left again.
  pub(super) fn comings_and_goings(&self) -> (u64, u64) {
    let stats: Vec<Counts> = self.stats.lock().unwrap().values().map(|stats| stats.snapshot()).collect();
    (stats.iter().map(|counts| counts.registers).sum(), stats.iter().map(|counts| counts.unregisters).sum())
  }
}

impl MessageDispatcherInterceptor for Interceptor {
  fn register(&self, actor: &ActorRef) {
    self.get_stats(actor).registers.fetch_add(1, Ordering::SeqCst);
  }

  fn unregister(&self, actor: &ActorRef) {
    self.get_stats(actor).unregisters.fetch_add(1, Ordering::SeqCst);
  }

  fn dispatch(&self, receiver: &ActorRef) {
    self.get_stats(receiver).msgs_received.fetch_add(1, Ordering::SeqCst);
  }

  fn suspend(&self, actor: &ActorRef) {
    self.get_stats(actor).suspensions.fetch_add(1, Ordering::SeqCst);
  }

  fn resume(&self, actor: &ActorRef) {
    self.get_stats(actor).resumes.fetch_add(1, Ordering::SeqCst);
  }

  fn shutdown(&self) {
    self.stops.fetch_add(1, Ordering::SeqCst);
  }
}

/// The `dispatcherType` of the class that runs the inherited cases.
#[derive(Clone, Copy, Debug)]
pub(super) enum DispatcherType {
  /// `DispatcherModelSpec`: the settings of the default dispatcher, throughput 5.
  Dispatcher,
  /// `BalancingDispatcherModelSpec`: throughput 1 (`ActorModelSpec.scala:606`).
  BalancingDispatcher,
  /// `CallingThreadDispatcherModelSpec`: it has no executor.
  CallingThread,
}

impl DispatcherType {
  /// The types of the classes in the file of `ActorModelSpec` itself.
  const ALL: [Self; 2] = [Self::Dispatcher, Self::BalancingDispatcher];

  fn kind(self) -> DispatcherKind {
    match self {
      | Self::Dispatcher => DispatcherKind::ForkJoin,
      | Self::BalancingDispatcher => DispatcherKind::Balancing,
      | Self::CallingThread => DispatcherKind::CallingThread,
    }
  }

  /// The throughput of the thread pool of the type, when it has one.
  fn throughput(self) -> Option<Throughput> {
    match self {
      | Self::Dispatcher => Some(Throughput::new(5)),
      | Self::BalancingDispatcher => Some(Throughput::new(1)),
      | Self::CallingThread => None,
    }
  }
}

/// The original's test system: `test-dispatcher` is of the given type, and
/// `boss` is a pinned dispatcher.
pub(super) fn spec_system(dispatcher_type: DispatcherType, interceptor: &Arc<Interceptor>) -> ActorSystem {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(8).expect("eight threads")));
  let config = DispatcherConfig { id: TEST_DISPATCHER.to_string(), kind: dispatcher_type.kind() };
  let mut dispatchers =
    Dispatchers::new(vec![config]).with_executor(DEFAULT_DISPATCHER_ID, pool.clone(), Throughput::new(5));
  if let Some(throughput) = dispatcher_type.throughput() {
    dispatchers = dispatchers.with_executor(TEST_DISPATCHER, pool.clone(), throughput);
  }
  let dispatchers = dispatchers
    .with_interceptor(TEST_DISPATCHER, Arc::clone(interceptor) as Arc<dyn MessageDispatcherInterceptor>)
    .with_pinned(BOSS, pool);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::with_setup("ActorModelSpec", Arc::new(ChannelBoundary::new()), setup)
}

/// Waits at most `max` for `condition`, driving the system's scheduler while
/// it waits, as the original's `await` polls every 25 milliseconds.
fn await_cond(system: &mut ActorSystem, max: Duration, mut condition: impl FnMut() -> bool) -> bool {
  let deadline = Instant::now() + max;
  loop {
    if condition() {
      return true;
    }
    if Instant::now() >= deadline {
      return false;
    }
    system.run_until_idle();
    thread::sleep(dilated(Duration::from_millis(25)));
  }
}

/// `assertDispatcher`: the dispatcher shut down `stops` times, waiting up to
/// five shutdown timeouts.
pub(super) fn assert_dispatcher(system: &mut ActorSystem, interceptor: &Interceptor, stops: u64) {
  let waited = await_cond(system, dilated(DEFAULT_SHUTDOWN_TIMEOUT * 5), || interceptor.stops() == stops);
  assert!(waited, "actual: stops={} required: stops={stops}", interceptor.stops());
}

/// `assertRef` with every count not given at zero (`assertRefDefaultZero`).
fn assert_ref(system: &mut ActorSystem, interceptor: &Interceptor, actor: &ActorRef, required: Counts) {
  let stats = interceptor.get_stats(actor);
  let waited = await_cond(system, dilated(Duration::from_secs(1)), || stats.snapshot() == required);
  assert!(waited, "actual: {:?}, required: {required:?}", stats.snapshot());
}

/// `ActorInterruptedException`: the actor's thread was interrupted.
#[derive(Debug)]
struct ActorInterruptedException(InterruptedException);

impl fmt::Display for ActorInterruptedException {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "ActorInterruptedException: {}", self.0)
  }
}

impl Error for ActorInterruptedException {
  fn source(&self) -> Option<&(dyn Error + 'static)> {
    Some(&self.0)
  }
}

/// `java.lang.InterruptedException`.
#[derive(Debug)]
struct InterruptedException(&'static str);

impl fmt::Display for InterruptedException {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

impl Error for InterruptedException {}

/// An exception the actor throws: `IndexOutOfBoundsException` or
/// `RemoteException`.
#[derive(Debug, Clone, Copy)]
struct TestError(&'static str);

impl fmt::Display for TestError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(self.0)
  }
}

struct Reply(&'static str);
struct CountDown(Arc<CountDownLatch>);
struct Meet(Arc<CountDownLatch>, Arc<CountDownLatch>);
struct Wait(Duration);
struct WaitAck(Duration, Arc<CountDownLatch>);
struct CountDownNStop(Arc<CountDownLatch>);
struct Interrupt;
struct InterruptNicely(&'static str);
struct ThrowException(TestError);
struct DoubleStop;

/// `DispatcherActor`: acknowledges each message in the interceptor's stats
/// and fails when two messages overlap.
struct DispatcherActor {
  interceptor: Arc<Interceptor>,
  busy: bool,
}

impl DispatcherActor {
  fn props(interceptor: &Arc<Interceptor>) -> Props {
    let interceptor = Arc::clone(interceptor);
    Props::new(move || DispatcherActor { interceptor: Arc::clone(&interceptor), busy: false })
      .with_dispatcher(TEST_DISPATCHER)
  }

  fn ack(&mut self, context: &ActorContext<'_>) -> Result<(), ActorError> {
    if self.busy {
      return Err(ActorError::message("isolation violated"));
    }
    self.busy = true;
    self.interceptor.get_stats(&context.self_ref()).msgs_processed.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

impl Actor for DispatcherActor {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    self.ack(context)?;
    let self_ref = context.self_ref();
    if let Some(Meet(sign, wait)) = message.downcast_ref::<Meet>() {
      sign.count_down();
      wait.await_for(dilated(TIMEOUT * 4));
    } else if let Some(Wait(time)) = message.downcast_ref::<Wait>() {
      thread::sleep(*time);
    } else if let Some(WaitAck(time, latch)) = message.downcast_ref::<WaitAck>() {
      thread::sleep(*time);
      latch.count_down();
    } else if let Some(Reply(reply)) = message.downcast_ref::<Reply>() {
      context.sender().tell(*reply, self_ref);
    } else if let Some(CountDown(latch)) = message.downcast_ref::<CountDown>() {
      latch.count_down();
    } else if let Some(CountDownNStop(latch)) = message.downcast_ref::<CountDownNStop>() {
      latch.count_down();
      context.stop(&self_ref);
    } else if message.downcast_ref::<Interrupt>().is_some() {
      context.sender().tell(Status::failure(ActorInterruptedException(InterruptedException("Ping!"))), self_ref);
      self.busy = false;
      return Err(ActorError::custom(InterruptedException("Ping!")));
    } else if let Some(InterruptNicely(reply)) = message.downcast_ref::<InterruptNicely>() {
      context.sender().tell(*reply, self_ref);
    } else if let Some(ThrowException(exception)) = message.downcast_ref::<ThrowException>() {
      self.busy = false;
      return Err(ActorError::custom(*exception));
    } else if message.downcast_ref::<DoubleStop>().is_some() {
      context.stop(&self_ref);
      context.stop(&self_ref);
    }
    self.busy = false;
    Ok(())
  }

  fn post_restart(&mut self, context: &mut ActorContext<'_>, _reason: &FailureCause) -> Result<(), ActorError> {
    self.interceptor.get_stats(&context.self_ref()).restarts.fetch_add(1, Ordering::SeqCst);
    Ok(())
  }
}

fn new_test_actor(system: &mut ActorSystem, interceptor: &Arc<Interceptor>) -> ActorRef {
  system.actor_of(DispatcherActor::props(interceptor))
}

fn reply_text(message: Message) -> &'static str {
  message.downcast_ref::<&'static str>().copied().expect("a text reply")
}

fn run_tasks(context: &Arc<dyn TaskExecutor>) {
  for i in 1..=10_u32 {
    context
      .execute(Box::new(move || {
        black_box(i);
      }))
      .expect("the executor takes the task");
  }
}

// "A " + dispatcherType must: dynamically handle its own life cycle
#[test]
fn dynamically_handle_its_own_life_cycle() {
  DispatcherType::ALL.into_iter().for_each(check_dynamically_handle_its_own_life_cycle);
}

pub(super) fn check_dynamically_handle_its_own_life_cycle(dispatcher_type: DispatcherType) {
  let interceptor = Arc::new(Interceptor::default());
  let mut system = spec_system(dispatcher_type, &interceptor);
  let dispatcher = system.dispatcher_execution_context(TEST_DISPATCHER).expect("the test dispatcher");
  assert_dispatcher(&mut system, &interceptor, 0);
  let a = new_test_actor(&mut system, &interceptor);
  assert_dispatcher(&mut system, &interceptor, 0);
  system.stop(&a);
  assert_dispatcher(&mut system, &interceptor, 1);
  assert_ref(&mut system, &interceptor, &a, Counts { registers: 1, unregisters: 1, ..Counts::default() });

  run_tasks(&dispatcher);
  assert_dispatcher(&mut system, &interceptor, 2);

  let a2 = new_test_actor(&mut system, &interceptor);
  run_tasks(&dispatcher);

  assert_dispatcher(&mut system, &interceptor, 2);

  system.stop(&a2);
  assert_dispatcher(&mut system, &interceptor, 3);
}

// "A " + dispatcherType must: process messages one at a time
#[test]
fn process_messages_one_at_a_time() {
  DispatcherType::ALL.into_iter().for_each(check_process_messages_one_at_a_time);
}

pub(super) fn check_process_messages_one_at_a_time(dispatcher_type: DispatcherType) {
  let interceptor = Arc::new(Interceptor::default());
  let mut system = spec_system(dispatcher_type, &interceptor);
  let start = CountDownLatch::new(1);
  let one_at_a_time = CountDownLatch::new(1);
  let a = new_test_actor(&mut system, &interceptor);

  a.tell(CountDown(Arc::clone(&start)), system.dead_letters());
  assert_count_down(&start, dilated(Duration::from_secs(3)), "Should process first message within 3 seconds");
  assert_ref(
    &mut system,
    &interceptor,
    &a,
    Counts { registers: 1, msgs_received: 1, msgs_processed: 1, ..Counts::default() },
  );

  a.tell(Wait(dilated(Duration::from_millis(1000))), system.dead_letters());
  a.tell(CountDown(Arc::clone(&one_at_a_time)), system.dead_letters());
  assert_count_down(&one_at_a_time, dilated(Duration::from_millis(1500)), "Processed message when allowed");
  assert_ref(
    &mut system,
    &interceptor,
    &a,
    Counts { registers: 1, msgs_received: 3, msgs_processed: 3, ..Counts::default() },
  );

  system.stop(&a);
  assert_ref(
    &mut system,
    &interceptor,
    &a,
    Counts { registers: 1, unregisters: 1, msgs_received: 3, msgs_processed: 3, ..Counts::default() },
  );
}

// "A " + dispatcherType must: handle queueing from multiple threads
#[test]
fn handle_queueing_from_multiple_threads() {
  DispatcherType::ALL.into_iter().for_each(check_handle_queueing_from_multiple_threads);
}

pub(super) fn check_handle_queueing_from_multiple_threads(dispatcher_type: DispatcherType) {
  let interceptor = Arc::new(Interceptor::default());
  let mut system = spec_system(dispatcher_type, &interceptor);
  let counter = CountDownLatch::new(200);
  let a = new_test_actor(&mut system, &interceptor);

  let senders: Vec<_> = (0..10)
    .map(|_| {
      let (a, counter, dead_letters) = (a.clone(), Arc::clone(&counter), system.dead_letters());
      thread::spawn(move || {
        for _ in 0..20 {
          a.tell(WaitAck(dilated(Duration::from_millis(1)), Arc::clone(&counter)), dead_letters.clone());
        }
      })
    })
    .collect();
  assert_count_down(&counter, dilated(Duration::from_secs(3)), "Should process 200 messages");
  assert_ref(
    &mut system,
    &interceptor,
    &a,
    Counts { registers: 1, msgs_received: 200, msgs_processed: 200, ..Counts::default() },
  );

  system.stop(&a);
  senders.into_iter().for_each(|sender| sender.join().expect("the sending thread"));
}

/// Suspends the actor through the internal API that remoting hands system
/// messages on with. `DispatcherModelSpec` and `BalancingDispatcherModelSpec`
/// run the case inside the kernel (see the head of this file).
pub(super) fn check_not_process_messages_for_a_suspended_actor(dispatcher_type: DispatcherType) {
  let interceptor = Arc::new(Interceptor::default());
  let mut system = spec_system(dispatcher_type, &interceptor);
  let a = new_test_actor(&mut system, &interceptor);
  let done = CountDownLatch::new(1);
  assert!(matches!(a.send_system_message(SystemMessage::Suspend), Ok(true)), "the mailbox takes the message");
  a.tell(CountDown(Arc::clone(&done)), system.dead_letters());
  assert!(!done.await_for(dilated(Duration::from_secs(1))), "Should not process messages while suspended");
  let suspended = Counts { registers: 1, msgs_received: 1, suspensions: 1, ..Counts::default() };
  assert_ref(&mut system, &interceptor, &a, suspended);

  assert!(matches!(a.send_system_message(SystemMessage::Resume { cause: None }), Ok(true)), "the mailbox takes it");
  assert_count_down(&done, dilated(Duration::from_secs(3)), "Should resume processing of messages when resumed");
  let resumed = Counts { msgs_processed: 1, resumes: 1, ..suspended };
  assert_ref(&mut system, &interceptor, &a, resumed);
  system.stop(&a);
  assert_ref(&mut system, &interceptor, &a, Counts { unregisters: 1, ..resumed });
}

/// The `boss` of a wave: it starts `num` children on the test dispatcher,
/// watches them, sends each a `CountDownNStop`, and counts their ends down.
struct Boss {
  props: Props,
  num: usize,
  cached: Arc<CountDownLatch>,
  stop_latch: Arc<CountDownLatch>,
}

impl Actor for Boss {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message.downcast_ref::<&str>() == Some(&"run") {
      for _ in 0..self.num {
        let child = context.actor_of_anonymous(self.props.clone());
        context.watch(&child)?.tell(CountDownNStop(Arc::clone(&self.cached)), context.self_ref());
      }
    } else if message.downcast_ref::<Terminated>().is_some() {
      self.stop_latch.count_down();
    }
    Ok(())
  }
}

// "A " + dispatcherType must: handle waves of actors
#[test]
fn handle_waves_of_actors() {
  DispatcherType::ALL.into_iter().for_each(check_handle_waves_of_actors);
}

pub(super) fn check_handle_waves_of_actors(dispatcher_type: DispatcherType) {
  let interceptor = Arc::new(Interceptor::default());
  let mut system = spec_system(dispatcher_type, &interceptor);
  let dispatcher = system.dispatcher_execution_context(TEST_DISPATCHER).expect("the test dispatcher");
  let props = DispatcherActor::props(&interceptor);

  let flood = |system: &mut ActorSystem, num: usize| {
    let cached = CountDownLatch::new(num);
    let stop_latch = CountDownLatch::new(num);
    let keep_alive = CountDownLatch::new(1);
    let wait_time = dilated(Duration::from_secs(20));
    let boss_props = {
      let (props, cached, stop_latch) = (props.clone(), Arc::clone(&cached), Arc::clone(&stop_latch));
      Props::new(move || Boss {
        props: props.clone(),
        num,
        cached: Arc::clone(&cached),
        stop_latch: Arc::clone(&stop_latch),
      })
      .with_dispatcher(BOSS)
    };
    let boss = system.actor_of(boss_props);
    let keeper = {
      let (dispatcher, keep_alive) = (Arc::clone(&dispatcher), Arc::clone(&keep_alive));
      thread::spawn(move || {
        dispatcher
          .execute(Box::new(move || {
            keep_alive.await_for(wait_time);
          }))
          .expect("the executor takes the task");
      })
    };
    boss.tell("run", system.dead_letters());
    let counted = cached.await_for(wait_time);
    let stopped = counted && stop_latch.await_for(wait_time);
    keep_alive.count_down();
    system.stop(&boss);
    keeper.join().expect("the keep-alive thread");
    assert!(
      counted,
      "Failed to count down within {} millis (count at {}). Counting down from {num}",
      wait_time.as_millis(),
      cached.count()
    );
    assert!(
      stopped,
      "Failed to count down within {} millis (count at {}). Expected all children to stop",
      wait_time.as_millis(),
      stop_latch.count()
    );
  };
  for run in 1..=3 {
    flood(&mut system, 10_000);
    assert_dispatcher(&mut system, &interceptor, run);
  }
}

// "A " + dispatcherType must: continue to process messages when a thread gets interrupted and throws an exception
//
// A Rust thread cannot be interrupted, so the actor answers `Interrupt` as the
// original's does after the interrupt: it sends `Status.Failure` of an
// `ActorInterruptedException` whose cause says "Ping!", then fails, and its
// supervisor restarts it.
#[test]
fn continue_to_process_messages_when_a_thread_gets_interrupted_and_throws_an_exception() {
  DispatcherType::ALL
    .into_iter()
    .for_each(check_continue_to_process_messages_when_a_thread_gets_interrupted_and_throws_an_exception);
}

pub(super) fn check_continue_to_process_messages_when_a_thread_gets_interrupted_and_throws_an_exception(
  dispatcher_type: DispatcherType,
) {
  let interceptor = Arc::new(Interceptor::default());
  let mut system = spec_system(dispatcher_type, &interceptor);
  let a = new_test_actor(&mut system, &interceptor);
  let f1 = a.ask(Reply("foo"));
  let f2 = a.ask(Reply("bar"));
  let f3 = a.ask(Interrupt);
  let f4 = a.ask(Reply("foo2"));
  let f5 = a.ask(Interrupt);
  let f6 = a.ask(Reply("bar2"));

  let timeout = dilated(TIMEOUT);
  let interrupted = |future: &AskFuture| match future.try_await_result(timeout) {
    | Err(AskError::Failed(cause)) => {
      let exception = cause.downcast_ref::<ActorInterruptedException>().expect("an ActorInterruptedException");
      exception.source().map(ToString::to_string)
    },
    | other => panic!("expected an ActorInterruptedException, got {:?}", other.map(|message| format!("{message:?}"))),
  };
  assert_eq!(reply_text(f1.await_result(timeout)), "foo");
  assert_eq!(reply_text(f2.await_result(timeout)), "bar");
  assert_eq!(reply_text(f4.await_result(timeout)), "foo2");
  assert_eq!(interrupted(&f3).as_deref(), Some("Ping!"));
  assert_eq!(reply_text(f6.await_result(timeout)), "bar2");
  assert_eq!(interrupted(&f5).as_deref(), Some("Ping!"));
  let stats = interceptor.get_stats(&a);
  let restarted =
    await_cond(&mut system, dilated(Duration::from_secs(1)), || stats.restarts.load(Ordering::SeqCst) == 2);
  assert!(restarted, "each Interrupt fails the actor into a restart: {:?}", stats.snapshot());
}

// Auxiliary to "continue to process messages without failure when a thread
// gets interrupted and doesn't throw an exception": a Rust thread has no
// interrupt flag to leave set, so `InterruptNicely` only replies.
#[test]
fn interrupt_nicely_replies_without_a_restart() {
  DispatcherType::ALL.into_iter().for_each(check_interrupt_nicely_replies_without_a_restart);
}

pub(super) fn check_interrupt_nicely_replies_without_a_restart(dispatcher_type: DispatcherType) {
  let interceptor = Arc::new(Interceptor::default());
  let mut system = spec_system(dispatcher_type, &interceptor);
  let a = new_test_actor(&mut system, &interceptor);
  let f1 = a.ask(Reply("foo"));
  let f2 = a.ask(Reply("bar"));
  let f3 = a.ask(InterruptNicely("baz"));
  let f4 = a.ask(Reply("foo2"));
  let f5 = a.ask(InterruptNicely("baz2"));
  let f6 = a.ask(Reply("bar2"));

  let timeout = dilated(TIMEOUT);
  assert_eq!(reply_text(f1.await_result(timeout)), "foo");
  assert_eq!(reply_text(f2.await_result(timeout)), "bar");
  assert_eq!(reply_text(f3.await_result(timeout)), "baz");
  assert_eq!(reply_text(f4.await_result(timeout)), "foo2");
  assert_eq!(reply_text(f5.await_result(timeout)), "baz2");
  assert_eq!(reply_text(f6.await_result(timeout)), "bar2");
  assert_eq!(interceptor.get_stats(&a).restarts.load(Ordering::SeqCst), 0);
}

// "A " + dispatcherType must: continue to process messages when exception is thrown
#[test]
fn continue_to_process_messages_when_exception_is_thrown() {
  DispatcherType::ALL.into_iter().for_each(check_continue_to_process_messages_when_exception_is_thrown);
}

pub(super) fn check_continue_to_process_messages_when_exception_is_thrown(dispatcher_type: DispatcherType) {
  let interceptor = Arc::new(Interceptor::default());
  let mut system = spec_system(dispatcher_type, &interceptor);
  let a = new_test_actor(&mut system, &interceptor);
  let f1 = a.ask(Reply("foo"));
  let f2 = a.ask(Reply("bar"));
  let f3 = a.ask(ThrowException(TestError("IndexOutOfBoundsException")));
  let f4 = a.ask(Reply("foo2"));
  let f5 = a.ask(ThrowException(TestError("RemoteException")));
  let f6 = a.ask(Reply("bar2"));

  let timeout = dilated(TIMEOUT);
  assert_eq!(reply_text(f1.await_result(timeout)), "foo");
  assert_eq!(reply_text(f2.await_result(timeout)), "bar");
  assert_eq!(reply_text(f4.await_result(timeout)), "foo2");
  assert_eq!(reply_text(f6.await_result(timeout)), "bar2");
  assert!(!f3.is_completed());
  assert!(!f5.is_completed());
}

// "A " + dispatcherType must: not double-deregister
#[test]
fn not_double_deregister() {
  DispatcherType::ALL.into_iter().for_each(check_not_double_deregister);
}

pub(super) fn check_not_double_deregister(dispatcher_type: DispatcherType) {
  let interceptor = Arc::new(Interceptor::default());
  let mut system = spec_system(dispatcher_type, &interceptor);
  for _ in 0..1000 {
    system.actor_of(Props::empty());
  }
  let a = new_test_actor(&mut system, &interceptor);
  a.tell(DoubleStop, system.dead_letters());
  let stats = interceptor.get_stats(&a);
  let max = dilated(Duration::from_secs(3));
  assert!(await_cond(&mut system, max, || stats.registers.load(Ordering::SeqCst) == 1));
  assert!(await_cond(&mut system, max, || stats.unregisters.load(Ordering::SeqCst) == 1));
}

// A Dispatcher must: process messages in parallel
#[test]
fn process_messages_in_parallel() {
  check_process_messages_in_parallel(DispatcherType::Dispatcher);
}

// A Balancing Dispatcher must: process messages in parallel
#[test]
fn process_messages_in_parallel_on_a_balancing_dispatcher() {
  check_process_messages_in_parallel(DispatcherType::BalancingDispatcher);
}

fn check_process_messages_in_parallel(dispatcher_type: DispatcherType) {
  let interceptor = Arc::new(Interceptor::default());
  let mut system = spec_system(dispatcher_type, &interceptor);
  let mut probe_a = TestProbe::new(&mut system);
  let mut probe_b = TestProbe::new(&mut system);
  let a_start = CountDownLatch::new(1);
  let a_stop = CountDownLatch::new(1);
  let b_parallel = CountDownLatch::new(1);
  let a = new_test_actor(&mut system, &interceptor);
  let b = new_test_actor(&mut system, &interceptor);
  probe_a.watch(&a);
  probe_b.watch(&b);

  a.tell(Meet(Arc::clone(&a_start), Arc::clone(&a_stop)), system.dead_letters());
  assert_count_down(&a_start, dilated(Duration::from_secs(3)), "Should process first message within 3 seconds");

  b.tell(CountDown(Arc::clone(&b_parallel)), system.dead_letters());
  assert_count_down(&b_parallel, dilated(Duration::from_secs(3)), "Should process other actors in parallel");

  a_stop.count_down();

  system.stop(&a);
  system.stop(&b);

  assert_eq!(probe_a.expect_msg_terminated_within(Duration::from_secs(3)).target(), &a);
  assert_eq!(probe_b.expect_msg_terminated_within(Duration::from_secs(3)).target(), &b);

  let required = Counts { registers: 1, unregisters: 1, msgs_received: 1, msgs_processed: 1, ..Counts::default() };
  assert_ref(&mut system, &interceptor, &a, required);
  assert_ref(&mut system, &interceptor, &b, required);
}
