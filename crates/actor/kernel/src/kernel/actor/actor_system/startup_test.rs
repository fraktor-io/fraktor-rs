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

//! Regression tests for [`ActorSystem`] startup initialization state.

use alloc::boxed::Box;
use alloc::format;
use alloc::string::{String, ToString};
use alloc::vec::Vec;
use core::result::Result as CoreResult;
use core::time::Duration;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::sync::Mutex as StdMutex;
use std::thread::{self, JoinHandle};

use fraktor_actor_port::scheduler::TickOutcome;
use fraktor_actor_port::supervision::{FailureCatcher, RunOutcome};
use fraktor_actor_port::thread::{NoThread, ThreadSpawner};
use fraktor_actor_port::{
  Clock, DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, ProcessExit, Runnable, WakeSignal,
  WakeSignalFactory,
};
use portable_atomic::{AtomicI32, AtomicU32, AtomicUsize, Ordering};

use crate::kernel::{
  actor::{
    actor_context::ActorContext,
    actor_system::{
      configuration::SchedulerSettings,
      coordinated_shutdown::settings::{CoordinatedShutdownConfig, CoordinatedShutdownSettings},
      ActorSystem,
    },
    deploy::{Deployer, DeploymentSection},
    dispatch_settings::DispatchSettings,
    extension::{Extension, ExtensionError, ExtensionId, ExtensionStartup},
    scheduler::{FnSchedulerTask, InlineTaskExecutor, LightArrayRevolverScheduler, Scheduler},
    setup::{ActorProtocol, ActorSystemSetup, BootstrapSetup, ClockSetup, SchedulerSetup},
    Actor, ActorError, Props,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
  message::{Envelope, Message},
  runtime_setup::BoundaryRuntimeSetup,
  sync::Arc,
  tests::{ChannelBoundary, CondvarSignal},
};

#[test]
fn default_protocol_is_fraktor_and_bootstrap_setup_overrides_to_pekko() {
  let default_system = ActorSystem::new("DefaultProtocol", Arc::new(ChannelBoundary::new()));
  assert_eq!(default_system.guardian().path().root().address().protocol(), "fraktor");
  assert_eq!(default_system.guardian().path().to_string(), "fraktor://DefaultProtocol/user");

  let pekko_setup = ActorSystemSetup::empty().with_setup(BootstrapSetup::new().with_protocol(ActorProtocol::Pekko));
  let pekko_system = ActorSystem::with_setup("PekkoCompat", Arc::new(ChannelBoundary::new()), pekko_setup);
  assert_eq!(pekko_system.guardian().path().root().address().protocol(), "pekko");
  assert_eq!(pekko_system.guardian().path().to_string(), "pekko://PekkoCompat/user");
}

#[test]
fn with_extensions_marks_actor_system_initialized() {
  let system =
    ActorSystem::with_extensions("InitWithExtensions", Arc::new(ChannelBoundary::new()), ExtensionStartup::new())
      .expect("actor system with empty extension startup must start");

  assert!(system.downgrade().is_initialized());
  system.downgrade().assert_initialized();
}

#[test]
fn new_and_try_with_setup_mark_actor_system_initialized() {
  let standard = ActorSystem::new("InitNew", Arc::new(ChannelBoundary::new()));
  assert!(standard.downgrade().is_initialized());
  standard.downgrade().assert_initialized();

  let configured =
    ActorSystem::try_with_setup("InitTryWithSetup", Arc::new(ChannelBoundary::new()), ActorSystemSetup::empty())
      .expect("actor system with empty setup must start");
  assert!(configured.downgrade().is_initialized());
  configured.downgrade().assert_initialized();
}

/// `if (!terminating) loadExtensions()` (`ActorSystem.scala:1103-1104`): the
/// system is handed over without its extensions, and goes on to end.
#[test]
fn a_system_told_to_end_while_it_starts_loads_no_extension() {
  let system = ActorSystem::start("ToldToEnd", Some(Arc::new(ChannelBoundary::new())), ActorSystemSetup::empty(), None);
  system.terminate();

  let mut is_loading = false;
  let started = system.try_with_library_extensions(|_| {
    is_loading = true;
    Ok(())
  });

  assert!(started.is_ok(), "the start fails");
  assert!(!is_loading, "the start goes on to the extensions");
}

const TICK: Duration = Duration::from_millis(10);

/// A clock that stands at zero for the given number of reads and then shows a
/// time ten ticks later.
struct JumpingClock {
  reads_left: AtomicI32,
}

impl JumpingClock {
  fn has_jumped(&self) -> bool {
    self.reads_left.load(Ordering::SeqCst) < 0
  }
}

impl Clock for JumpingClock {
  fn monotonic(&self) -> Duration {
    if self.reads_left.fetch_sub(1, Ordering::SeqCst) > 0 {
      Duration::ZERO
    } else {
      TICK * 10
    }
  }
}

/// Starts a system with one task on its scheduler. The task counts its runs in
/// `runs` and comes due once the system has read the clock `reads` times.
fn start_with_a_task(reads: i32, runs: &Arc<AtomicU32>) -> (ActorSystem, Arc<JumpingClock>) {
  let clock = Arc::new(JumpingClock { reads_left: AtomicI32::new(i32::MAX) });
  let (used, runs) = (Arc::clone(&clock), Arc::clone(runs));
  let setup = ActorSystemSetup::empty().with_setup(SchedulerSetup::new(move |_, _, _| {
    let wheel = LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), Arc::<JumpingClock>::clone(&used));
    let runs = Arc::clone(&runs);
    let task = FnSchedulerTask::new(move || {
      runs.fetch_add(1, Ordering::SeqCst);
    });
    wheel.schedule_once(TICK, Arc::new(task), Arc::new(InlineTaskExecutor::new())).expect("schedule a task");
    while wheel.next_tick() == TickOutcome::Advanced {}
    used.reads_left.store(reads, Ordering::SeqCst);
    Arc::new(wheel) as Arc<dyn Scheduler>
  }));
  (ActorSystem::with_setup("StartWithATask", Arc::new(ChannelBoundary::new()), setup), clock)
}

/// A system that starts drives itself until nothing is left. A task of its
/// scheduler that comes due meanwhile does not cut that short.
#[test]
fn a_task_that_comes_due_while_a_system_starts_leaves_no_work_behind() {
  let mut reads = 0;
  loop {
    let runs = Arc::new(AtomicU32::new(0));
    let (mut system, clock) = start_with_a_task(reads, &runs);
    if !clock.has_jumped() {
      break;
    }
    assert_eq!(runs.load(Ordering::SeqCst), 1, "the start did not run the task that came due at read {reads}");
    assert!(!system.run_one(), "the start left work behind when the task came due at read {reads}");
    reads += 1;
  }
  assert!(reads > 0, "the start read no clock");
}

/// Refuses every thread, and notes its name.
#[derive(Default)]
struct RefusedThreads(spin::Mutex<Vec<String>>);

impl ThreadSpawner for RefusedThreads {
  fn spawn(&self, name: &str, _task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    self.0.lock().push(String::from(name));
    Err(NoThread::new("no thread is left".into()))
  }
}

struct NoExit;

impl ProcessExit for NoExit {
  fn exit(&self, _exit_code: i32) {}
}

/// A boundary whose platform has no thread left.
struct ExhaustedBoundary {
  channel: ChannelBoundary,
  threads: Arc<RefusedThreads>,
}

impl ExhaustedBoundary {
  fn new() -> Self {
    Self { channel: ChannelBoundary::new(), threads: Arc::default() }
  }
}

impl ShardBoundary for ExhaustedBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.channel.monotonic_time()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::<RefusedThreads>::clone(&self.threads))
  }

  fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    Some(Arc::new(NoExit))
  }

  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.channel.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.channel.has_pending()
  }

  fn close(&self) {
    self.channel.close();
  }
}

/// `ActorSystem.scala:996`: the scheduler starts its thread while it is made
/// (`LightArrayRevolverScheduler.scala:373`), and an error of that start leaves
/// the constructor of the system. No system ends then. The coordinated shutdown
/// of one that did would ask for a thread as well, to end the process.
#[test]
fn a_refused_scheduler_thread_fails_the_start_and_leaves_no_system() {
  let boundary = Arc::new(ExhaustedBoundary::new());
  let config = CoordinatedShutdownConfig { exit_process: true, ..CoordinatedShutdownConfig::default() };
  let setup = ActorSystemSetup::empty().with_setup(CoordinatedShutdownSettings::try_from(config).expect("settings"));

  let failure = ActorSystem::try_with_setup("refused", Arc::<ExhaustedBoundary>::clone(&boundary), setup)
    .expect_err("the scheduler has no thread");

  assert_eq!(failure.to_string(), "unable to start the thread of the scheduler: no thread is left");
  let cause = failure.with_cause_ref::<NoThread, _>(|refused| refused.cause().to_string());
  assert_eq!(cause, Ok(Some(String::from("no thread is left"))));
  assert_eq!(*boundary.threads.0.lock(), ["refused-scheduler-1"], "nobody else asks for a thread");
  assert_eq!(Arc::strong_count(&boundary), 1, "the failed start leaves something behind");
}

#[test]
#[should_panic(expected = "unable to start the thread of the scheduler: no thread is left")]
fn a_refused_scheduler_thread_panics_out_of_a_constructor_without_a_result() {
  ActorSystem::new("refused", Arc::new(ExhaustedBoundary::new()));
}

/// A boundary that tells no time but offers threads, and notes who asks for one.
struct ClocklessBoundary {
  channel: ChannelBoundary,
  threads: Arc<RefusedThreads>,
}

impl ClocklessBoundary {
  fn new() -> Self {
    Self { channel: ChannelBoundary::new(), threads: Arc::default() }
  }
}

impl ShardBoundary for ClocklessBoundary {
  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::<RefusedThreads>::clone(&self.threads))
  }

  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.channel.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.channel.has_pending()
  }

  fn close(&self) {
    self.channel.close();
  }
}

const MISSING_CLOCK: &str = "unable to create the actor system: it has no monotonic clock";

/// No system of Pekko is without a clock: the scheduler, which is made first
/// (`ActorSystem.scala:996`), reads `System.nanoTime` or the override of a
/// subclass (`LightArrayRevolverScheduler.scala:103, 218`).
#[test]
fn a_system_without_a_clock_is_refused_and_leaves_nothing_behind() {
  let boundary = Arc::new(ClocklessBoundary::new());

  let failure =
    ActorSystem::try_with_setup("clockless", Arc::<ClocklessBoundary>::clone(&boundary), ActorSystemSetup::empty())
      .expect_err("the system has no clock");

  assert!(failure.to_string().starts_with(MISSING_CLOCK), "the error does not name the clock: {failure}");
  assert!(boundary.threads.0.lock().is_empty(), "the refused start asks for a thread");
  assert_eq!(Arc::strong_count(&boundary), 1, "the refused start leaves something behind");
}

#[test]
fn every_constructor_with_a_result_returns_the_missing_clock() {
  let boundary = || Arc::new(ClocklessBoundary::new());

  let extensions = ActorSystem::with_extensions("clockless", boundary(), ExtensionStartup::new())
    .expect_err("the system has no clock");
  assert!(extensions.message().starts_with(MISSING_CLOCK), "{extensions}");
  let mut is_initialized = false;
  let guardian = ActorSystem::try_with_guardian_init(
    "clockless",
    Some(boundary()),
    ActorSystemSetup::empty(),
    Props::empty(),
    |_| {
      is_initialized = true;
      Ok(())
    },
  )
  .expect_err("the system has no clock");
  assert!(guardian.message().starts_with(MISSING_CLOCK), "{guardian}");
  assert!(!is_initialized, "the refused start goes on to the extensions");
}

#[test]
#[should_panic(expected = "unable to create the actor system: it has no monotonic clock")]
fn a_missing_clock_panics_out_of_a_constructor_without_a_result() {
  ActorSystem::new("clockless", Arc::new(ClocklessBoundary::new()));
}

struct UnusedCatcher;

impl FailureCatcher for UnusedCatcher {
  fn run(&self, _body: &mut dyn FnMut()) -> RunOutcome {
    panic!("the refused system runs nothing");
  }
}

/// Pekko checks the name first in the constructor (`ActorSystem.scala:837-840`),
/// so it is the name that a caller with two mistakes hears about.
#[test]
fn a_constructor_with_a_boundary_refuses_the_name_before_a_second_runtime() {
  type Constructor = fn(&str, Arc<dyn ShardBoundary>, ActorSystemSetup) -> ActorSystem;
  let constructors: [Constructor; 3] = [
    ActorSystem::with_setup,
    |name, boundary, setup| ActorSystem::try_with_setup(name, boundary, setup).expect("no system is refused"),
    |name, boundary, setup| ActorSystem::with_setup_and_failure_catcher(name, boundary, setup, Arc::new(UnusedCatcher)),
  ];
  for (at, constructor) in constructors.into_iter().enumerate() {
    let second = BoundaryRuntimeSetup::new(Arc::new(ChannelBoundary::new()));
    let start = || constructor("not a name", Arc::new(ChannelBoundary::new()), second.into());
    let refusal = catch_unwind(AssertUnwindSafe(start)).expect_err("the name is refused");
    let text = refusal.downcast_ref::<String>().expect("a constructor panics with a text");
    assert!(text.starts_with("invalid ActorSystem name"), "constructor {at}: {text}");
  }
}

struct StandingClock;

impl Clock for StandingClock {
  fn monotonic(&self) -> Duration {
    Duration::ZERO
  }
}

#[test]
fn a_clock_from_the_boundary_or_a_setup_is_enough() {
  let channel: Arc<dyn ShardBoundary> = Arc::new(ChannelBoundary::new());
  let from_boundary = ActorSystem::try_with_setup("clock", channel, ActorSystemSetup::empty());
  assert!(from_boundary.is_ok(), "the clock of the boundary is not enough");

  let clock = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(StandingClock)));
  let from_clock_setup = ActorSystem::try_with_setup("clock", Arc::new(ClocklessBoundary::new()), clock);
  assert!(from_clock_setup.is_ok(), "a ClockSetup is not enough");

  let scheduler = ActorSystemSetup::empty().with_setup(SchedulerSetup::new(|_, _, _| {
    Arc::new(LightArrayRevolverScheduler::new(SchedulerSettings::new(TICK), Arc::new(StandingClock)))
      as Arc<dyn Scheduler>
  }));
  let from_scheduler_setup = ActorSystem::try_with_setup("clock", Arc::new(ClocklessBoundary::new()), scheduler);
  assert!(from_scheduler_setup.is_ok(), "a SchedulerSetup is not enough");
}

struct RecordingSpawner {
  events: Arc<StdMutex<Vec<String>>>,
  handles: Arc<StdMutex<Vec<JoinHandle<()>>>>,
}

impl ThreadSpawner for RecordingSpawner {
  fn spawn(&self, name: &str, task: Box<dyn FnOnce() + Send>) -> Result<(), NoThread> {
    self.events.lock().unwrap().push(format!("thread:{name}"));
    let handle =
      thread::Builder::new().name(name.to_string()).spawn(task).map_err(|error| NoThread::new(Box::new(error)))?;
    self.handles.lock().unwrap().push(handle);
    Ok(())
  }
}

struct RecordingBoundary {
  channel: ChannelBoundary,
  spawner: Arc<RecordingSpawner>,
}

impl RecordingBoundary {
  fn new(events: Arc<StdMutex<Vec<String>>>) -> (Self, Arc<StdMutex<Vec<JoinHandle<()>>>>) {
    let handles = Arc::new(StdMutex::new(Vec::new()));
    let spawner = Arc::new(RecordingSpawner { events, handles: Arc::clone(&handles) });
    (Self { channel: ChannelBoundary::new(), spawner }, handles)
  }
}

impl ShardBoundary for RecordingBoundary {
  fn monotonic_time(&self) -> Option<Duration> {
    self.channel.monotonic_time()
  }

  fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    Some(Arc::<RecordingSpawner>::clone(&self.spawner))
  }

  fn post(&self, envelope: Envelope) {
    self.channel.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.channel.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.channel.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.channel.has_pending()
  }

  fn close(&self) {
    self.channel.close();
  }
}

struct StartupCondvarSignals;

impl WakeSignalFactory for StartupCondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

struct NoopDispatcherExecutor;

impl DispatcherExecutor for NoopDispatcherExecutor {
  fn execute(&self, _task: Runnable) -> CoreResult<(), ExecutionFailure> {
    Ok(())
  }

  fn shutdown(&self) {}
}

struct RecordingPinnedFactory(Arc<StdMutex<Vec<String>>>);

impl DispatcherExecutorFactory for RecordingPinnedFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(NoopDispatcherExecutor)
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.0.lock().unwrap().push(format!("pinned:{name}"));
    Box::new(NoopDispatcherExecutor)
  }
}

/// `ActorSystem.scala:996-1017`: the scheduler thread starts before provider,
/// dispatcher, and guardian construction, so a pinned guardian factory runs
/// after the scheduler thread has already been spawned.
#[test]
fn the_scheduler_thread_starts_before_a_pinned_user_guardian_factory_runs() {
  let events = Arc::new(StdMutex::new(Vec::new()));
  let (boundary, handles) = RecordingBoundary::new(Arc::clone(&events));
  let dispatchers =
    Dispatchers::with_defaults().with_pinned("pinned-guardian", Arc::new(RecordingPinnedFactory(Arc::clone(&events))));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(StartupCondvarSignals)))
    .with_setup(dispatchers);
  let guardian = Props::empty().with_dispatcher("pinned-guardian");

  let system = ActorSystem::with_guardian("pinned-order", Arc::new(boundary), setup, guardian);
  assert_eq!(
    *events.lock().unwrap(),
    ["thread:pinned-order-scheduler-1", "pinned:pinned-order-pinned-guardian"],
    "the scheduler thread must start before guardian mailbox creation runs"
  );
  // `RecordingPinnedFactory` is a recording stub that never executes tasks.
  system.executor_for_test().force_release();
  drop(system);
  for handle in handles.lock().unwrap().drain(..) {
    handle.join().expect("scheduler thread exits cleanly");
  }
}

/// `ActorSystem.scala:1007-1011`: if guardian/provider construction throws
/// after the scheduler started, the scheduler is closed on unwind so its
/// thread exits cleanly.
#[test]
fn a_failed_guardian_install_closes_the_already_started_scheduler_thread() {
  let events = Arc::new(StdMutex::new(Vec::new()));
  let (boundary, handles) = RecordingBoundary::new(Arc::clone(&events));
  let setup = ActorSystemSetup::empty().with_setup(DispatcherPrerequisites::new(Arc::new(StartupCondvarSignals)));
  let guardian = Props::empty().with_mailbox("missing-mailbox");

  let outcome = catch_unwind(AssertUnwindSafe(|| {
    ActorSystem::with_guardian("failed-guardian", Arc::new(boundary), setup, guardian)
  }));

  assert!(outcome.is_err(), "unconfigured guardian mailbox must abort startup");
  assert_eq!(*events.lock().unwrap(), ["thread:failed-guardian-scheduler-1"]);
  let spawned: Vec<_> = handles.lock().unwrap().drain(..).collect();
  assert_eq!(spawned.len(), 1);
  for handle in spawned {
    handle.join().expect("scheduler thread must exit when startup unwinds");
  }
}

/// `Dispatchers.scala:136, 149-189` and `ActorSystem.scala:1029`: both
/// `internal-dispatcher` and `default-dispatcher` are looked up during system
/// construction; a broken alias fails `try_with_setup` with
/// `ConfigurationError` and panics in `with_setup`.
#[test]
fn try_with_setup_fails_when_internal_or_default_dispatcher_alias_is_unknown() {
  for id in [INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID] {
    let mut settings = DispatchSettings::new();
    settings.alias_dispatcher(id, "missing-dispatcher");
    let setup = ActorSystemSetup::empty().with_setup(settings);

    let error = ActorSystem::try_with_setup("BrokenAlias", Arc::new(ChannelBoundary::new()), setup)
      .expect_err("broken startup dispatcher alias must fail system start");
    assert!(error.to_string().contains("missing-dispatcher"), "{id}: unexpected error: {error}");

    let mut to_empty = DispatchSettings::new();
    to_empty.define_dispatcher("", Default::default()).alias_dispatcher(id, "");
    let error = ActorSystem::try_with_setup(
      "EmptyAlias",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(to_empty),
    )
    .expect_err("startup dispatcher alias to empty name must fail system start");
    assert!(error.to_string().contains("empty dispatcher name"), "{id}: unexpected error: {error}");
  }
}

#[test]
fn try_with_setup_fails_when_internal_or_default_dispatcher_alias_loops_or_exceeds_depth() {
  for id in [INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID] {
    let mut cycle = DispatchSettings::new();
    cycle.alias_dispatcher(id, "loop-a").alias_dispatcher("loop-a", id);
    let error = ActorSystem::try_with_setup(
      "AliasCycle",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(cycle),
    )
    .expect_err("cyclic startup dispatcher alias must fail system start");
    assert!(error.to_string().contains(id), "{id} cycle: unexpected error: {error}");

    let mut deep = DispatchSettings::new();
    deep.alias_dispatcher(id, "hop-0");
    for hop in 0..21 {
      deep.alias_dispatcher(&format!("hop-{hop}"), &format!("hop-{}", hop + 1));
    }
    let error = ActorSystem::try_with_setup(
      "AliasTooDeep",
      Arc::new(ChannelBoundary::new()),
      ActorSystemSetup::empty().with_setup(deep),
    )
    .expect_err("over-deep startup dispatcher alias must fail system start");
    assert!(error.to_string().contains(id), "{id} depth: unexpected error: {error}");
  }
}

#[test]
fn with_setup_panics_when_internal_or_default_dispatcher_alias_is_broken() {
  for id in [INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID] {
    let mut settings = DispatchSettings::new();
    settings.alias_dispatcher(id, "missing-dispatcher");
    let setup = ActorSystemSetup::empty().with_setup(settings);

    let outcome = catch_unwind(AssertUnwindSafe(|| {
      ActorSystem::with_setup("BrokenAliasPanic", Arc::new(ChannelBoundary::new()), setup)
    }));
    assert!(outcome.is_err(), "{id}: with_setup must panic on broken alias");
  }
}

#[test]
fn default_dispatcher_alias_to_deployer_pool_dispatcher_resolves_consistently() {
  const POOL_DISPATCHER_ID: &str = "pekko.actor.deployment./pool.pool-dispatcher";
  let section = DeploymentSection { pool_dispatcher_given: true, ..DeploymentSection::empty() };
  let deployer =
    Deployer::from_sections([("/pool".to_string(), section)]).expect("deployer with pool-dispatcher builds");
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher(DEFAULT_DISPATCHER_ID, POOL_DISPATCHER_ID);

  let setup = ActorSystemSetup::empty().with_setup(deployer).with_setup(settings);
  let system = ActorSystem::try_with_setup("AliasToPoolDispatcher", Arc::new(ChannelBoundary::new()), setup)
    .expect("default-dispatcher aliased to a Deployer pool-dispatcher must start consistently");

  let looked_up = system
    .lookup_dispatcher(DEFAULT_DISPATCHER_ID)
    .expect("default-dispatcher alias must resolve to the Deployer pool-dispatcher");
  assert_eq!(looked_up.id(), POOL_DISPATCHER_ID);
  assert_eq!(system.dispatcher().id(), POOL_DISPATCHER_ID);
  drop(system.terminate());
}

/// Proves #2875: on a manually driven `ActorSystem`, an extension that starts
/// an actor whose `pre_start` continuously reschedules itself (or schedules a
/// repeating timer) cannot prevent `ActorSystem::with_extensions` from
/// returning and reaching `mark_initialized()`.
#[test]
fn with_extensions_returns_and_marks_initialized_when_extension_actor_reschedules_itself() {
  struct SelfReschedulingActor {
    ticks: Arc<AtomicUsize>,
  }

  impl Actor for SelfReschedulingActor {
    fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
      ctx.self_ref().tell(Message::new(1_u32), ctx.self_ref().no_sender());
      Ok(())
    }

    fn receive(&mut self, ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      self.ticks.fetch_add(1, Ordering::SeqCst);
      ctx.self_ref().tell(Message::new(1_u32), ctx.self_ref().no_sender());
      Ok(())
    }
  }

  struct RepeatingTimerActor;

  impl Actor for RepeatingTimerActor {
    fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
      let self_ref = ctx.self_ref();
      let _ = ctx.system().scheduler().schedule_with_fixed_delay(
        Duration::from_millis(1),
        Duration::from_millis(1),
        Arc::new(FnSchedulerTask::new(move || {
          self_ref.tell(Message::new(1_u32), self_ref.no_sender());
        })),
        ctx.system().default_task_executor(),
      );
      Ok(())
    }

    fn receive(&mut self, _ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
      Ok(())
    }
  }

  struct BusyExtension;
  impl Extension for BusyExtension {}

  struct BusyExtensionId {
    ticks: Arc<AtomicUsize>,
  }
  impl ExtensionId for BusyExtensionId {
    type Ext = BusyExtension;
    fn create_extension(&self, system: &mut ActorSystem) -> Result<Self::Ext, ExtensionError> {
      let ticks = Arc::clone(&self.ticks);
      let _ = system.actor_of_named(Props::new(move || SelfReschedulingActor { ticks: Arc::clone(&ticks) }), "busy");
      let _ = system.actor_of_named(Props::new(|| RepeatingTimerActor), "timer-loop");
      Ok(BusyExtension)
    }
  }

  let ticks = Arc::new(AtomicUsize::new(0));
  let ext_id = BusyExtensionId { ticks: Arc::clone(&ticks) };
  let startup = ExtensionStartup::new().extension(ext_id);

  let system = ActorSystem::with_extensions("BoundedStartupDrain", Arc::new(ChannelBoundary::new()), startup)
    .expect("with_extensions must return promptly despite self-rescheduling extension actor");

  assert!(system.downgrade().is_initialized(), "mark_initialized() must be reached");
  system.downgrade().assert_initialized();
  assert_eq!(ticks.load(Ordering::SeqCst), 1, "only the run that handles `Create` may deliver a message");
}

/// Starts `on_start` in `pre_start` and `on_message` for each message.
struct StartupActor<S, R> {
  on_start: S,
  on_message: R,
}

impl<S, R> Actor for StartupActor<S, R>
where
  S: FnMut(&mut ActorContext<'_>) + Send + 'static,
  R: FnMut(&mut ActorContext<'_>) + Send + 'static,
{
  fn pre_start(&mut self, ctx: &mut ActorContext<'_>) -> Result<(), ActorError> {
    (self.on_start)(ctx);
    Ok(())
  }

  fn receive(&mut self, ctx: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    (self.on_message)(ctx);
    Ok(())
  }
}

fn tell_self(ctx: &mut ActorContext<'_>) {
  ctx.self_ref().tell(Message::new(1_u32), ctx.self_ref().no_sender());
}

/// An actor that sends itself a message for each message it handles.
fn busy_props() -> Props {
  Props::new(|| StartupActor { on_start: tell_self, on_message: tell_self })
}

/// An actor whose `pre_start` starts a child like itself, until `limit`
/// actors have started.
fn nested_props(started: Arc<AtomicUsize>, limit: Arc<AtomicUsize>) -> Props {
  Props::new(move || {
    let (started, limit) = (Arc::clone(&started), Arc::clone(&limit));
    StartupActor {
      on_start: move |ctx: &mut ActorContext<'_>| {
        let count = started.fetch_add(1, Ordering::SeqCst) + 1;
        if count < limit.load(Ordering::SeqCst) {
          ctx.actor_of(nested_props(Arc::clone(&started), Arc::clone(&limit)), "nested").expect("the name is free");
        }
      },
      on_message: |_: &mut ActorContext<'_>| {},
    }
  })
}

struct StartupExtension;
impl Extension for StartupExtension {}

struct StartupExtensionId<F>(F);
impl<F: Fn(&mut ActorSystem) + Send + Sync + 'static> ExtensionId for StartupExtensionId<F> {
  type Ext = StartupExtension;
  fn create_extension(&self, system: &mut ActorSystem) -> Result<Self::Ext, ExtensionError> {
    (self.0)(system);
    Ok(StartupExtension)
  }
}

fn start_with(name: &str, create: impl Fn(&mut ActorSystem) + Send + Sync + 'static) -> ActorSystem {
  let startup = ExtensionStartup::new().extension(StartupExtensionId(create));
  let system =
    ActorSystem::with_extensions(name, Arc::new(ChannelBoundary::new()), startup).expect("the system starts");
  assert!(system.downgrade().is_initialized(), "the start is complete");
  system
}

/// The start finishes a chain of children far longer than any fixed small
/// number of runs, also beside an actor that is never idle (#2875).
#[test]
fn with_extensions_finishes_a_long_chain_of_children_beside_a_busy_actor() {
  const DEPTH: usize = 200;
  let started = Arc::new(AtomicUsize::new(0));
  let counted = Arc::clone(&started);

  let _system = start_with("LongStartup", move |system| {
    system.actor_of_named(busy_props(), "busy").expect("the name is free");
    system
      .actor_of_named(nested_props(Arc::clone(&counted), Arc::new(AtomicUsize::new(DEPTH))), "chain")
      .expect("the name is free");
  });

  assert_eq!(started.load(Ordering::SeqCst), DEPTH, "actors started when `with_extensions` returns");
}

/// Startup work that never ends does not keep the system from starting: an
/// actor that sends itself messages starts, for each of them, a chain of
/// children without an end (#2875). The test ends the work once the system has
/// started, so that the system can stop.
#[test]
fn with_extensions_returns_when_the_startup_work_never_ends() {
  let started = Arc::new(AtomicUsize::new(0));
  let limit = Arc::new(AtomicUsize::new(usize::MAX));
  let (counted, endless) = (Arc::clone(&started), Arc::clone(&limit));

  let _system = start_with("EndlessStartup", move |system| {
    let (started, limit) = (Arc::clone(&counted), Arc::clone(&endless));
    let spawner = Props::new(move || {
      let (started, limit) = (Arc::clone(&started), Arc::clone(&limit));
      let mut handled = 0_u32;
      StartupActor {
        on_start: tell_self,
        on_message: move |ctx: &mut ActorContext<'_>| {
          handled += 1;
          let props = nested_props(Arc::clone(&started), Arc::clone(&limit));
          ctx.actor_of(props, &format!("chain-{handled}")).expect("the name is free");
          tell_self(ctx);
        },
      }
    });
    system.actor_of_named(spawner, "spawner").expect("the name is free");
  });
  limit.store(0, Ordering::SeqCst);

  assert!(started.load(Ordering::SeqCst) > 0, "the startup work has run");
}
