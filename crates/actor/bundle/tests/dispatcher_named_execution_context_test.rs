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
    atomic::{AtomicBool, AtomicUsize, Ordering},
    mpsc, Arc, Mutex,
  },
  thread::{self, ThreadId},
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::ChannelBoundary;
use fraktor_actor_adaptor_std::{condvar::CondvarSignalFactory, thread_pool::ThreadPoolExecutorFactory};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_ref::ActorRef, actor_system::ActorSystem, dispatch_settings::DispatchSettings, scheduler::TaskExecutor,
    setup::ActorSystemSetup, supervision::ActorError, Actor, ActorContext, Props,
  },
  dispatch::{
    DispatcherConfig, DispatcherKind, DispatcherPrerequisites, Dispatchers, MessageDispatcherInterceptor, Throughput,
    DEFAULT_BLOCKING_IO_DISPATCHER_ID, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
  },
  message::Message,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable};
use fraktor_testkit::test_kit_extension::TestTimeFactor;
use serde::Deserialize;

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
  context.execute(Box::new(move || {
    ran.send(thread::current().name().unwrap_or_default().to_string()).expect("the test waits");
  }));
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
  context.execute(Box::new(move || {
    tx1.send((thread::current().id(), thread::current().name().unwrap_or_default().to_string())).expect("wait");
  }));
  let (first_id, first_name) = rx1.recv_timeout(timeout).expect("first task ran");
  assert!(first_name.starts_with("PinnedContext-pinned-dispatcher"), "ran on {first_name}");

  let (tx2, rx2) = mpsc::channel();
  context.execute(Box::new(move || {
    tx2.send(thread::current().id()).expect("wait");
  }));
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
  first.execute(Box::new(move || {
    started_tx.send(()).expect("signal started");
    id1_tx.send(thread::current().id()).expect("send id1");
    let _ = hold_rx.recv();
  }));
  started_rx.recv_timeout(timeout).expect("first task started");

  let (id2_tx, id2_rx) = mpsc::channel();
  second.execute(Box::new(move || {
    id2_tx.send(thread::current().id()).expect("send id2");
  }));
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
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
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
fn pinned_execution_context_shuts_down_after_timeout_and_recreates() {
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
  context.execute(Box::new(move || tx.send(()).expect("ran")));
  rx.recv_timeout(timeout).expect("first task ran");
  assert_eq!(created_shared.load(Ordering::Acquire), 0, "pinned context must use create_pinned, not create");
  assert_eq!(created_pinned.load(Ordering::Acquire), 1);

  assert!(
    await_count(&mut system, &shutdowns, 1, timeout),
    "idle pinned executor must shut down after shutdown-timeout"
  );

  let (tx2, rx2) = mpsc::channel();
  context.execute(Box::new(move || tx2.send(()).expect("ran again")));
  rx2.recv_timeout(timeout).expect("second task recreated executor");
  assert_eq!(created_pinned.load(Ordering::Acquire), 2, "work after shutdown must recreate executor");
  assert!(
    await_count(&mut system, &shutdowns, 2, timeout),
    "recreated pinned executor must shut down again after shutdown-timeout"
  );
}

#[test]
fn pinned_execution_context_shuts_down_on_drop_and_system_termination() {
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
    ephemeral.execute(Box::new(move || tx.send(()).expect("ran")));
    rx.recv_timeout(timeout).expect("ephemeral task ran");
    drop(ephemeral);
  }
  assert_eq!(created_pinned.load(Ordering::Acquire), 8);
  assert!(await_count(&mut system, &shutdowns, 8, timeout), "dropping pinned context must shut down its executor");

  let held = system.dispatcher_execution_context(PINNED).expect("held pinned context");
  let (tx, rx) = mpsc::channel();
  held.execute(Box::new(move || tx.send(()).expect("ran")));
  rx.recv_timeout(timeout).expect("held task ran");
  assert_eq!(shutdowns.load(Ordering::Acquire), 8, "held context stays live before shutdown-timeout");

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
    context.execute(Box::new(move || {
      ran.send(thread::current().name().unwrap_or_default().to_string()).expect("the test waits");
    }));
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

#[derive(Deserialize, PartialEq, Debug, Clone)]
#[serde(rename_all = "camelCase")]
struct NamedContextState {
  action: String,
  last_id: String,
  last_target: String,
  pinned_context_live: bool,
  pinned_executor_live: bool,
  pinned_task_state: String,
  pinned_shutdowns: i64,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct NamedContextTraces {
  builtin_before_spawn_test: Vec<NamedContextState>,
  builtin_after_spawn_test: Vec<NamedContextState>,
  calling_thread_precedence_test: Vec<NamedContextState>,
  alias_and_unknown_test: Vec<NamedContextState>,
  pinned_dedicated_test: Vec<NamedContextState>,
  pinned_drop_idle_shuts_down_test: Vec<NamedContextState>,
  pinned_task_keeps_executor_alive_until_finish_test: Vec<NamedContextState>,
  pinned_queued_task_keeps_executor_alive_until_start_and_finish_test: Vec<NamedContextState>,
  pinned_queued_task_discard_after_drop_shuts_down_once_test: Vec<NamedContextState>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SkipBuiltinFactoryTrace {
  skip_builtin_factory_test: Vec<NamedContextState>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SlotBeforeCallingThreadTrace {
  slot_before_calling_thread_test: Vec<NamedContextState>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RejectPinnedTrace {
  reject_pinned_test: Vec<NamedContextState>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SkipPinnedDropShutdownTrace {
  skip_pinned_drop_shutdown_test: Vec<NamedContextState>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShutdownWhileTaskRunningTrace {
  shutdown_while_task_running_test: Vec<NamedContextState>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShutdownWhileTaskQueuedTrace {
  shutdown_while_task_queued_test: Vec<NamedContextState>,
}

type QueuedPinnedTask = (Arc<dyn DispatcherExecutor>, Runnable);

struct PinnedTaskGate {
  enabled: AtomicBool,
  queued: Mutex<Option<QueuedPinnedTask>>,
}

impl PinnedTaskGate {
  fn new() -> Self {
    Self { enabled: AtomicBool::new(false), queued: Mutex::new(None) }
  }

  fn set_enabled(&self, enabled: bool) {
    self.enabled.store(enabled, Ordering::Release);
  }

  fn enqueue(&self, executor: Arc<dyn DispatcherExecutor>, task: Runnable) {
    let previous = {
      let mut slot = self.queued.lock().expect("pinned task gate lock");
      slot.replace((executor, task))
    };
    assert!(previous.is_none(), "expected at most one queued pinned task");
  }

  fn take(&self) -> Option<QueuedPinnedTask> {
    self.queued.lock().expect("pinned task gate lock").take()
  }

  fn start(&self) {
    let (executor, task) = self.take().expect("queued pinned task");
    executor.execute(task).expect("start queued pinned task");
  }

  fn discard(&self) {
    if let Some((executor, task)) = self.take() {
      drop(executor);
      drop(task);
    }
  }
}

struct GatedPinnedExecutor {
  inner: Arc<dyn DispatcherExecutor>,
  shutdowns: Arc<AtomicUsize>,
  gate: Arc<PinnedTaskGate>,
}

impl DispatcherExecutor for GatedPinnedExecutor {
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    if self.gate.enabled.load(Ordering::Acquire) {
      self.gate.enqueue(Arc::clone(&self.inner), task);
      Ok(())
    } else {
      self.inner.execute(task)
    }
  }

  fn shutdown(&self) {
    self.shutdowns.fetch_add(1, Ordering::AcqRel);
    self.inner.shutdown();
  }
}

struct GatedPinnedFactory {
  inner: ThreadPoolExecutorFactory,
  created_pinned: Arc<AtomicUsize>,
  shutdowns: Arc<AtomicUsize>,
  gate: Arc<PinnedTaskGate>,
}

impl DispatcherExecutorFactory for GatedPinnedFactory {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.inner.create(name)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.created_pinned.fetch_add(1, Ordering::AcqRel);
    Box::new(GatedPinnedExecutor {
      inner: Arc::from(self.inner.create_pinned(name)),
      shutdowns: Arc::clone(&self.shutdowns),
      gate: Arc::clone(&self.gate),
    })
  }
}

struct NoopActor;

impl Actor for NoopActor {
  fn receive(&mut self, _ctx: &mut ActorContext<'_>, _msg: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

fn classify_context_result(system: &ActorSystem, id: &str, caller: &str) -> &'static str {
  match system.dispatcher_execution_context(id) {
    | Ok(context) => {
      let (tx, rx) = mpsc::channel();
      context.execute(Box::new(move || {
        tx.send(thread::current().name().unwrap_or_default().to_string()).expect("wait");
      }));
      let name = rx.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(3))).expect("ran");
      if name == caller {
        "calling_thread"
      } else if name.contains(INTERNAL_DISPATCHER_ID) || name.contains(DEFAULT_BLOCKING_IO_DISPATCHER_ID) {
        "builtin_slot"
      } else if name.contains(POOLED) {
        "pool_slot"
      } else if name.contains(PINNED) {
        "pinned_dedicated"
      } else {
        "default_context"
      }
    },
    | Err(err) => {
      let msg = err.to_string();
      if msg.contains("has no executor") {
        "no_executor"
      } else {
        "not_configured"
      }
    },
  }
}

fn replay_named_context(states: &[NamedContextState]) -> Option<(NamedContextState, NamedContextState)> {
  const CALLING_WITH_SLOT: &str = "calling-with-slot";
  const ALIAS_TO_POOLED: &str = "alias-to-pooled";
  let timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(3));
  let settle = TestTimeFactor::from_env().dilated(Duration::from_secs(1));
  let long_timeout = TestTimeFactor::from_env().dilated(Duration::from_secs(60));
  let created_pinned = Arc::new(AtomicUsize::new(0));
  let pinned_shutdowns = Arc::new(AtomicUsize::new(0));
  let pinned_gate = Arc::new(PinnedTaskGate::new());
  let counting_pinned = Arc::new(GatedPinnedFactory {
    inner: ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")),
    created_pinned: Arc::clone(&created_pinned),
    shutdowns: Arc::clone(&pinned_shutdowns),
    gate: Arc::clone(&pinned_gate),
  });
  let pool = Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::new(2).expect("two threads")));
  let dispatchers = Dispatchers::new(vec![
    DispatcherConfig { id: CALLING_THREAD.to_string(), kind: DispatcherKind::CallingThread },
    DispatcherConfig { id: CALLING_WITH_SLOT.to_string(), kind: DispatcherKind::CallingThread },
  ])
  .with_executor(POOLED, pool.clone(), Throughput::new(5))
  .with_executor(CALLING_WITH_SLOT, pool, Throughput::new(5))
  .with_pinned(PINNED, counting_pinned)
  .with_shutdown_timeout(PINNED, long_timeout);
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher(ALIAS_TO_POOLED, POOLED);
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(dispatchers)
    .with_setup(settings);
  let mut system = ActorSystem::try_with_setup("NamedMbt", Arc::new(ChannelBoundary::new()), setup).expect("starts");

  let default_calling_setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignalFactory)))
    .with_setup(Dispatchers::new(vec![DispatcherConfig {
      id: DEFAULT_DISPATCHER_ID.to_string(),
      kind: DispatcherKind::CallingThread,
    }]));
  let default_calling_system =
    ActorSystem::try_with_setup("NamedMbtCalling", Arc::new(ChannelBoundary::new()), default_calling_setup)
      .expect("starts");

  let caller = thread::current().name().unwrap_or_default().to_string();
  let mut last_id = String::new();
  let mut last_target = String::new();
  let mut pinned_ctx: Option<Arc<dyn TaskExecutor>> = None;
  let mut pinned_started: Option<mpsc::Receiver<()>> = None;
  let mut pinned_release: Option<mpsc::Sender<()>> = None;
  let mut pinned_done: Option<mpsc::Receiver<()>> = None;
  let mut pinned_task_state = "idle";
  let mut divergence = None;

  for state in states {
    match state.action.as_str() {
      | "init"
      | "initSkipBuiltinFactory"
      | "initSlotBeforeCallingThread"
      | "initRejectPinned"
      | "initSkipPinnedDropShutdown"
      | "initShutdownWhileTaskRunning"
      | "initShutdownWhileTaskQueued" => {},
      | "spawnOnBuiltin" => {
        let _a = system.actor_of(Props::new(|| NoopActor).with_dispatcher(INTERNAL_DISPATCHER_ID));
      },
      | "queryDefault" => {
        last_id = "default".to_string();
        last_target = classify_context_result(&system, DEFAULT_DISPATCHER_ID, &caller).to_string();
      },
      | "queryPooled" => {
        last_id = "pooled".to_string();
        last_target = classify_context_result(&system, POOLED, &caller).to_string();
      },
      | "queryAliasToPooled" => {
        last_id = "alias_to_pooled".to_string();
        last_target = classify_context_result(&system, ALIAS_TO_POOLED, &caller).to_string();
      },
      | "queryCalling" => {
        last_id = "calling".to_string();
        last_target = classify_context_result(&system, CALLING_THREAD, &caller).to_string();
      },
      | "queryCallingWithSlot" => {
        last_id = "calling_with_slot".to_string();
        last_target = classify_context_result(&system, CALLING_WITH_SLOT, &caller).to_string();
      },
      | "queryDefaultCalling" => {
        last_id = "default_calling".to_string();
        last_target = classify_context_result(&default_calling_system, DEFAULT_DISPATCHER_ID, &caller).to_string();
      },
      | "queryInternal" => {
        last_id = "internal".to_string();
        last_target = classify_context_result(&system, INTERNAL_DISPATCHER_ID, &caller).to_string();
      },
      | "queryBlockingIo" => {
        last_id = "blocking_io".to_string();
        last_target = classify_context_result(&system, DEFAULT_BLOCKING_IO_DISPATCHER_ID, &caller).to_string();
      },
      | "queryPinned" => {
        last_id = "pinned".to_string();
        pinned_gate.set_enabled(false);
        let before_created = created_pinned.load(Ordering::Acquire);
        last_target = classify_context_result(&system, PINNED, &caller).to_string();
        let target_shutdowns = before_created + 1;
        await_count(&mut system, &pinned_shutdowns, target_shutdowns, settle);
        created_pinned.store(0, Ordering::Release);
        pinned_shutdowns.store(0, Ordering::Release);
      },
      | "queryUnknown" => {
        last_id = "unknown".to_string();
        last_target = classify_context_result(&system, "no-such-dispatcher", &caller).to_string();
      },
      | "openPinnedContext" => {
        pinned_ctx = Some(system.dispatcher_execution_context(PINNED).expect("pinned context"));
      },
      | "submitPinnedTask" => {
        let (started_tx, started_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let (done_tx, done_rx) = mpsc::channel();
        pinned_gate.set_enabled(true);
        pinned_ctx.as_ref().expect("pinned context live").execute(Box::new(move || {
          started_tx.send(()).expect("signal started");
          let _ = release_rx.recv();
          let _ = done_tx.send(());
        }));
        pinned_gate.set_enabled(false);
        pinned_started = Some(started_rx);
        pinned_release = Some(release_tx);
        pinned_done = Some(done_rx);
        pinned_task_state = "queued";
      },
      | "startPinnedTask" => {
        pinned_gate.start();
        pinned_started.take().expect("pinned started receiver").recv_timeout(timeout).expect("pinned task started");
        pinned_task_state = "running";
      },
      | "dropPinnedContext" => {
        pinned_ctx = None;
        if pinned_task_state == "idle" {
          let created = created_pinned.load(Ordering::Acquire);
          await_count(&mut system, &pinned_shutdowns, created, settle);
        }
      },
      | "finishPinnedTask" => {
        pinned_release.take().expect("pinned release sender").send(()).expect("release pinned task");
        pinned_done.take().expect("pinned done receiver").recv_timeout(timeout).expect("pinned task finished");
        pinned_task_state = "idle";
        if pinned_ctx.is_none() {
          let created = created_pinned.load(Ordering::Acquire);
          await_count(&mut system, &pinned_shutdowns, created, settle);
        }
      },
      | "discardPinnedTask" => {
        pinned_gate.discard();
        pinned_started = None;
        pinned_release = None;
        pinned_done = None;
        pinned_task_state = "idle";
        if pinned_ctx.is_none() {
          let created = created_pinned.load(Ordering::Acquire);
          await_count(&mut system, &pinned_shutdowns, created, settle);
        }
      },
      | other => panic!("unexpected action {other}"),
    }
    let created = created_pinned.load(Ordering::Acquire);
    let shutdowns = pinned_shutdowns.load(Ordering::Acquire);
    let seen = NamedContextState {
      action: state.action.clone(),
      last_id: last_id.clone(),
      last_target: last_target.clone(),
      pinned_context_live: pinned_ctx.is_some(),
      pinned_executor_live: created > shutdowns,
      pinned_task_state: pinned_task_state.to_string(),
      pinned_shutdowns: i64::try_from(shutdowns).expect("small shutdown count"),
    };
    if &seen != state {
      divergence = Some((state.clone(), seen));
      break;
    }
  }
  pinned_gate.discard();
  if let Some(release) = pinned_release.take() {
    let _ = release.send(());
  }
  if let Some(done) = pinned_done.take() {
    let _ = done.recv_timeout(timeout);
  }
  divergence
}

#[test]
fn named_execution_context_replays_on_real_system() {
  let traces = itf::from_str::<NamedContextTraces>(include_str!("named_execution_context_traces.json"))
    .expect("decode named execution context traces");
  for (name, states) in [
    ("builtinBeforeSpawnTest", traces.builtin_before_spawn_test),
    ("builtinAfterSpawnTest", traces.builtin_after_spawn_test),
    ("callingThreadPrecedenceTest", traces.calling_thread_precedence_test),
    ("aliasAndUnknownTest", traces.alias_and_unknown_test),
    ("pinnedDedicatedTest", traces.pinned_dedicated_test),
    ("pinnedDropIdleShutsDownTest", traces.pinned_drop_idle_shuts_down_test),
    ("pinnedTaskKeepsExecutorAliveUntilFinishTest", traces.pinned_task_keeps_executor_alive_until_finish_test),
    (
      "pinnedQueuedTaskKeepsExecutorAliveUntilStartAndFinishTest",
      traces.pinned_queued_task_keeps_executor_alive_until_start_and_finish_test,
    ),
    (
      "pinnedQueuedTaskDiscardAfterDropShutsDownOnceTest",
      traces.pinned_queued_task_discard_after_drop_shuts_down_once_test,
    ),
  ] {
    if let Some((expected, seen)) = replay_named_context(&states) {
      panic!("{name}: expected {expected:?}, seen {seen:?}");
    }
  }
}

#[test]
fn named_execution_context_replay_rejects_broken_modes() {
  let skip_builtin =
    itf::from_str::<SkipBuiltinFactoryTrace>(include_str!("named_execution_context_skip_builtin_factory_traces.json"))
      .expect("decode skipBuiltinFactory traces");
  let (expected, seen) = replay_named_context(&skip_builtin.skip_builtin_factory_test).expect("must diverge");
  assert_eq!(expected.action, "queryInternal");
  assert_eq!((expected.last_target.as_str(), seen.last_target.as_str()), ("no_executor", "builtin_slot"));

  let slot_before_calling = itf::from_str::<SlotBeforeCallingThreadTrace>(include_str!(
    "named_execution_context_slot_before_calling_thread_traces.json"
  ))
  .expect("decode slotBeforeCallingThread traces");
  let (expected, seen) =
    replay_named_context(&slot_before_calling.slot_before_calling_thread_test).expect("must diverge");
  assert_eq!(expected.action, "queryCallingWithSlot");
  assert_eq!((expected.last_target.as_str(), seen.last_target.as_str()), ("pool_slot", "calling_thread"));

  let reject_pinned =
    itf::from_str::<RejectPinnedTrace>(include_str!("named_execution_context_reject_pinned_traces.json"))
      .expect("decode rejectPinned traces");
  let (expected, seen) = replay_named_context(&reject_pinned.reject_pinned_test).expect("must diverge");
  assert_eq!(expected.action, "queryPinned");
  assert_eq!((expected.last_target.as_str(), seen.last_target.as_str()), ("pinned_unsupported", "pinned_dedicated"));

  let skip_drop = itf::from_str::<SkipPinnedDropShutdownTrace>(include_str!(
    "named_execution_context_skip_pinned_drop_shutdown_traces.json"
  ))
  .expect("decode skipPinnedDropShutdown traces");
  let (expected, seen) = replay_named_context(&skip_drop.skip_pinned_drop_shutdown_test).expect("must diverge");
  assert_eq!(expected.action, "dropPinnedContext");
  assert_eq!((expected.pinned_executor_live, seen.pinned_executor_live), (true, false));
  assert_eq!((expected.pinned_shutdowns, seen.pinned_shutdowns), (0, 1));

  let shutdown_while_running = itf::from_str::<ShutdownWhileTaskRunningTrace>(include_str!(
    "named_execution_context_shutdown_while_task_running_traces.json"
  ))
  .expect("decode shutdownWhileTaskRunning traces");
  let (expected, seen) =
    replay_named_context(&shutdown_while_running.shutdown_while_task_running_test).expect("must diverge");
  assert_eq!(expected.action, "dropPinnedContext");
  assert_eq!((expected.pinned_executor_live, seen.pinned_executor_live), (false, true));
  assert_eq!((expected.pinned_shutdowns, seen.pinned_shutdowns), (1, 0));

  let shutdown_while_queued = itf::from_str::<ShutdownWhileTaskQueuedTrace>(include_str!(
    "named_execution_context_shutdown_while_task_queued_traces.json"
  ))
  .expect("decode shutdownWhileTaskQueued traces");
  let (expected, seen) =
    replay_named_context(&shutdown_while_queued.shutdown_while_task_queued_test).expect("must diverge");
  assert_eq!(expected.action, "dropPinnedContext");
  assert_eq!(seen.pinned_task_state, "queued");
  assert_eq!((expected.pinned_executor_live, seen.pinned_executor_live), (false, true));
  assert_eq!((expected.pinned_shutdowns, seen.pinned_shutdowns), (1, 0));
}
