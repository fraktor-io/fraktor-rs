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

//! A dispatcher the system looks up by its id, used as an execution context
//! (#1750): `AbstractDispatcher.scala:142, 208-218` for a thread pool
//! dispatcher, `CallingThreadDispatcher.scala:248` for the calling-thread
//! dispatcher, and the interceptor a dispatcher without a thread pool cannot
//! take.

use std::{
  num::NonZeroUsize,
  sync::{
    atomic::{AtomicUsize, Ordering},
    mpsc, Arc,
  },
  thread::{self, ThreadId},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{actor_ref::ActorRef, actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, MessageDispatcherInterceptor, Throughput,
    DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
  },
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const POOLED: &str = "pooled-dispatcher";
const CALLING_THREAD: &str = "calling-thread-dispatcher";
const PINNED: &str = "pinned-dispatcher";

fn dispatchers() -> Dispatchers {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  Dispatchers::new(vec![DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread }])
    .with_executor(DEFAULT_DISPATCHER_ID, pool.clone(), Throughput::new(5))
    .with_executor(POOLED, pool.clone(), Throughput::new(5))
    .with_pinned(PINNED, pool)
}

fn system_with(name: &str, dispatchers: Dispatchers) -> Result<ActorSystem, String> {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers);
  ActorSystem::try_with_setup(name, Arc::new(ChannelBoundary::new()), setup).map_err(|error| error.to_string())
}

/// The error a system with `dispatchers` refuses to start with.
fn refusal(name: &str, dispatchers: Dispatchers) -> String {
  match system_with(name, dispatchers) {
    | Ok(_) => panic!("the system started"),
    | Err(error) => error,
  }
}

/// The name of the thread a task handed to the execution context of `id` runs on.
fn thread_of_a_task(system: &ActorSystem, id: &str) -> String {
  let context = system.dispatcher_execution_context(id).expect("an execution context");
  let (ran, on) = mpsc::channel();
  context
    .execute(Box::new(move || {
      ran.send(thread::current().name().unwrap_or_default().to_string()).expect("the test waits");
    }))
    .expect("the executor takes the task");
  on.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(3))).expect("the task ran")
}

#[test]
fn a_thread_pool_dispatcher_runs_its_tasks_on_its_own_threads() {
  let system = system_with("NamedContext", dispatchers()).expect("the system starts");
  let name = thread_of_a_task(&system, POOLED);
  assert!(name.starts_with("NamedContext-pooled-dispatcher"), "ran on {name}");
}

#[test]
fn the_calling_thread_dispatcher_runs_its_tasks_on_the_thread_that_hands_them_over() {
  let system = system_with("CallingContext", dispatchers()).expect("the system starts");
  let caller = thread::current().name().unwrap_or_default().to_string();
  assert_eq!(thread_of_a_task(&system, CALLING_THREAD), caller);
}

#[test]
fn a_pinned_dispatcher_runs_its_tasks_on_a_dedicated_single_thread_executor() {
  let system = system_with("PinnedContext", dispatchers()).expect("the system starts");
  let context = system.dispatcher_execution_context(PINNED).expect("a pinned execution context");
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(3));

  let (tx1, rx1) = mpsc::channel();
  context
    .execute(Box::new(move || {
      tx1.send((thread::current().id(), thread::current().name().unwrap_or_default().to_string())).expect("wait");
    }))
    .expect("the executor takes the task");
  let (first_id, first_name) = rx1.recv_timeout(timeout).expect("first task ran");
  assert!(first_name.starts_with("PinnedContext-pinned-dispatcher"), "ran on {first_name}");

  let (tx2, rx2) = mpsc::channel();
  context
    .execute(Box::new(move || {
      tx2.send(thread::current().id()).expect("wait");
    }))
    .expect("the executor takes the task");
  let second_id = rx2.recv_timeout(timeout).expect("second task ran");
  assert_eq!(first_id, second_id, "same pinned lookup reuses its single-thread executor while live");
}

#[test]
fn each_pinned_dispatcher_lookup_creates_a_distinct_executor() {
  let system = system_with("PinnedDistinct", dispatchers()).expect("the system starts");
  let first = system.dispatcher_execution_context(PINNED).expect("first pinned context");
  let second = system.dispatcher_execution_context(PINNED).expect("second pinned context");
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(3));

  let (hold_tx, hold_rx) = mpsc::channel();
  let (started_tx, started_rx) = mpsc::channel();
  let (id1_tx, id1_rx) = mpsc::channel();
  first
    .execute(Box::new(move || {
      started_tx.send(()).expect("signal started");
      id1_tx.send(thread::current().id()).expect("send id1");
      let _ = hold_rx.recv();
    }))
    .expect("the executor takes the task");
  started_rx.recv_timeout(timeout).expect("first task started");

  let (id2_tx, id2_rx) = mpsc::channel();
  second
    .execute(Box::new(move || {
      id2_tx.send(thread::current().id()).expect("send id2");
    }))
    .expect("the executor takes the task");
  let second_id: ThreadId = id2_rx.recv_timeout(timeout).expect("second task ran concurrently");
  hold_tx.send(()).expect("release");
  let first_id: ThreadId = id1_rx.recv_timeout(timeout).expect("first id");
  assert_ne!(first_id, second_id, "distinct pinned lookups must use distinct single-thread executors");
}

struct CountingPinnedFactory {
  inner: ThreadPoolExecutorFactory,
  created_shared: Arc<AtomicUsize>,
  created_pinned: Arc<AtomicUsize>,
  shutdowns: Arc<AtomicUsize>,
}

struct CountingExecutor {
  inner: Box<dyn DispatcherExecutor>,
  shutdowns: Arc<AtomicUsize>,
}

impl DispatcherExecutor for CountingExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.inner.execute(task)
  }

  fn shutdown(&self) {
    self.shutdowns.fetch_add(1, Ordering::AcqRel);
    self.inner.shutdown();
  }
}

impl DispatcherExecutorFactory for CountingPinnedFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.created_shared.fetch_add(1, Ordering::AcqRel);
    Box::new(CountingExecutor { inner: self.inner.create(name), shutdowns: Arc::clone(&self.shutdowns) })
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.created_pinned.fetch_add(1, Ordering::AcqRel);
    Box::new(CountingExecutor { inner: self.inner.create_pinned(name), shutdowns: Arc::clone(&self.shutdowns) })
  }
}

fn await_count(system: &mut ActorSystem, counter: &AtomicUsize, target: usize, timeout: Duration) -> bool {
  let deadline = Instant::now() + timeout;
  let step = TestTimeFactor::from_env().dilated(Duration::from_millis(10));
  while Instant::now() < deadline {
    system.run_until_idle();
    if counter.load(Ordering::Acquire) >= target {
      return true;
    }
    thread::sleep(step);
  }
  system.run_until_idle();
  counter.load(Ordering::Acquire) >= target
}

#[test]
fn a_pinned_execution_context_shuts_down_after_its_timeout_with_and_without_a_handle() {
  let created_shared = Arc::new(AtomicUsize::new(0));
  let created_pinned = Arc::new(AtomicUsize::new(0));
  let shutdowns = Arc::new(AtomicUsize::new(0));
  let counting = Arc::new(CountingPinnedFactory {
    inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")),
    created_shared: Arc::clone(&created_shared),
    created_pinned: Arc::clone(&created_pinned),
    shutdowns: Arc::clone(&shutdowns),
  });
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let shutdown_timeout = TestTimeFactor::from_env().dilated(Duration::from_millis(50));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5))
    .with_pinned(PINNED, counting)
    .with_shutdown_timeout(PINNED, shutdown_timeout);
  let mut system = system_with("PinnedLifecycle", dispatchers).expect("the system starts");
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(3));

  let context = system.dispatcher_execution_context(PINNED).expect("pinned context");
  assert_eq!(created_pinned.load(Ordering::Acquire), 0, "lookup alone must not create an executor");

  let (tx, rx) = mpsc::channel();
  context.execute(Box::new(move || tx.send(()).expect("ran"))).expect("the executor takes the task");
  rx.recv_timeout(timeout).expect("first task ran");
  assert_eq!(created_shared.load(Ordering::Acquire), 0, "pinned context must use create_pinned, not create");
  assert_eq!(created_pinned.load(Ordering::Acquire), 1);

  assert!(
    await_count(&mut system, &shutdowns, 1, timeout),
    "idle pinned executor must shut down after shutdown-timeout"
  );

  let (tx2, rx2) = mpsc::channel();
  context.execute(Box::new(move || tx2.send(()).expect("ran again"))).expect("the executor takes the task");
  rx2.recv_timeout(timeout).expect("second task recreated executor");
  assert_eq!(created_pinned.load(Ordering::Acquire), 2, "work after shutdown must recreate executor");
  assert!(
    await_count(&mut system, &shutdowns, 2, timeout),
    "recreated pinned executor must shut down again after shutdown-timeout"
  );

  let (tx3, rx3) = mpsc::channel();
  context.execute(Box::new(move || tx3.send(()).expect("ran without a handle"))).expect("the executor takes the task");
  drop(context);
  rx3.recv_timeout(timeout).expect("the task outlives the handle");
  assert!(
    await_count(&mut system, &shutdowns, 3, timeout),
    "shutdown-timeout must end the executor that no handle reaches any more"
  );
}

#[test]
fn a_dropped_pinned_execution_context_keeps_its_executor_until_the_system_terminates() {
  let created_pinned = Arc::new(AtomicUsize::new(0));
  let shutdowns = Arc::new(AtomicUsize::new(0));
  let counting = Arc::new(CountingPinnedFactory {
    inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")),
    created_shared: Arc::new(AtomicUsize::new(0)),
    created_pinned: Arc::clone(&created_pinned),
    shutdowns: Arc::clone(&shutdowns),
  });
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let long_timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(60));
  let dispatchers = Dispatchers::with_defaults()
    .with_executor(DEFAULT_DISPATCHER_ID, pool, Throughput::new(5))
    .with_pinned(PINNED, counting)
    .with_shutdown_timeout(PINNED, long_timeout);
  let mut system = system_with("PinnedCleanup", dispatchers).expect("the system starts");
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(3));

  for _ in 0..8 {
    let ephemeral = system.dispatcher_execution_context(PINNED).expect("ephemeral pinned context");
    let (tx, rx) = mpsc::channel();
    ephemeral.execute(Box::new(move || tx.send(()).expect("ran"))).expect("the executor takes the task");
    rx.recv_timeout(timeout).expect("ephemeral task ran");
    drop(ephemeral);
  }
  assert_eq!(created_pinned.load(Ordering::Acquire), 8);
  system.run_until_idle();
  assert_eq!(shutdowns.load(Ordering::Acquire), 0, "only shutdown-timeout ends an idle pinned executor");

  let held = system.dispatcher_execution_context(PINNED).expect("held pinned context");
  let (tx, rx) = mpsc::channel();
  held.execute(Box::new(move || tx.send(()).expect("ran"))).expect("the executor takes the task");
  rx.recv_timeout(timeout).expect("held task ran");
  assert_eq!(shutdowns.load(Ordering::Acquire), 0, "held context stays live before shutdown-timeout");

  let _termination = system.terminate();
  assert!(
    await_count(&mut system, &shutdowns, 9, timeout),
    "ActorSystem::terminate must shut down live pinned execution contexts"
  );
  drop(held);
}

#[test]
fn pinned_dispatcher_without_factory_has_no_execution_context() {
  let dispatchers = Dispatchers::new(vec![DispatcherConfig { id: PINNED.to_string(), kind: DispatcherKind::Pinned }]);
  let system = ActorSystem::try_with_setup(
    "PinnedNoFactory",
    Arc::new(ChannelBoundary::new()),
    ActorSystemSetup::empty().with_setup(dispatchers),
  )
  .expect("the system starts");
  let error = match system.dispatcher_execution_context(PINNED) {
    | Ok(_) => panic!("pinned dispatcher without factory should fail"),
    | Err(error) => error.to_string(),
  };
  assert!(error.contains("has no executor"), "{error}");
}

#[test]
fn a_weak_handle_finds_the_same_execution_contexts_and_refuses_an_unknown_id() {
  let system = system_with("WeakContext", dispatchers()).expect("the system starts");
  let weak = system.downgrade();
  for id in [POOLED, PINNED] {
    let context = weak.dispatcher_execution_context(id).expect("an execution context");
    let (ran, on) = mpsc::channel();
    context
      .execute(Box::new(move || {
        ran.send(thread::current().name().unwrap_or_default().to_string()).expect("the test waits");
      }))
      .expect("the executor takes the task");
    let name = on.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(3))).expect("the task ran");
    assert!(name.starts_with(&format!("WeakContext-{id}")), "ran on {name}");
  }
  let error = weak.dispatcher_execution_context("no-such-dispatcher").err().expect("an unknown id").to_string();
  assert!(error.contains("[no-such-dispatcher] not configured"), "{error}");
}

#[test]
fn an_unknown_dispatcher_has_no_execution_context() {
  let system = system_with("UnknownContext", dispatchers()).expect("the system starts");
  assert!(system.dispatcher_execution_context("no-such-dispatcher").is_err());
}

struct Silent;

impl MessageDispatcherInterceptor for Silent {
  fn register(&self, _actor: &ActorRef) {}
}

#[test]
fn a_system_refuses_an_interceptor_of_a_pinned_dispatcher() {
  let error = refusal("PinnedInterceptor", dispatchers().with_interceptor(PINNED, Arc::new(Silent)));
  assert!(error.contains(PINNED), "{error}");
}

#[test]
fn a_system_refuses_an_interceptor_of_a_dispatcher_without_an_executor() {
  let error = refusal("MissingInterceptor", dispatchers().with_interceptor("no-such-dispatcher", Arc::new(Silent)));
  assert!(error.contains("no-such-dispatcher"), "{error}");
}

#[test]
fn calling_thread_precedes_default_dispatcher_and_registered_executor() {
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let default_calling = Dispatchers::new(vec![DispatcherConfig {
    id: DEFAULT_DISPATCHER_ID.to_string(),
    kind: DispatcherKind::CallingThread,
  }]);
  let system = system_with("DefaultCalling", default_calling).expect("the system starts");
  let caller = thread::current().name().unwrap_or_default().to_string();
  assert_eq!(thread_of_a_task(&system, DEFAULT_DISPATCHER_ID), caller);

  let calling_with_slot =
    Dispatchers::new(vec![DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread }])
      .with_executor(DEFAULT_DISPATCHER_ID, pool.clone(), Throughput::new(5))
      .with_executor(CALLING_THREAD, pool, Throughput::new(5));
  let system = system_with("CallingWithSlot", calling_with_slot).expect("the system starts");
  assert_eq!(thread_of_a_task(&system, CALLING_THREAD), caller);
}

#[test]
fn builtin_dispatchers_resolve_through_dedicated_boundary_factories() {
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(Dispatchers::with_defaults());
  let system =
    ActorSystem::try_with_setup("BuiltinContext", Arc::new(ChannelBoundary::new()), setup).expect("the system starts");
  let internal = thread_of_a_task(&system, INTERNAL_DISPATCHER_ID);
  assert!(internal.starts_with("BuiltinContext-pekko.actor.internal-dispatcher"), "ran on {internal}");
  let blocking = thread_of_a_task(&system, DEFAULT_BLOCKING_IO_DISPATCHER_ID);
  assert!(blocking.starts_with("BuiltinContext-pekko.actor.default-blocking-io-dispatcher"), "ran on {blocking}");
}
