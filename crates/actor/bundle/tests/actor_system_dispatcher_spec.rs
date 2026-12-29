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

//! Pekko v2.0.0: `actor-tests/src/test/scala/org/apache/pekko/actor/ActorSystemDispatcherSpec.scala`.
//!
//! All seven cases of the original. Its configuration texts are the typed
//! setups of the port: a dispatcher alias is
//! [`DispatchSettings::alias_dispatcher`], and
//! `pekko.actor.default-dispatcher.executor` is the [`ExecutorKind`] of the
//! dispatcher's [`ExecutorSettings`].
//!
//! The original reads the dispatcher of `/user` by casting the guardian to its
//! cell (`ActorSystemDispatcherSpec.scala:100-103`). No public API gives it, in
//! Pekko or here, so the port reads the name of the thread that `/user` runs on,
//! which is `<system name>-<dispatcher id>-<number>`.

use std::num::NonZeroUsize;
use std::sync::{mpsc, Arc, Mutex};
use std::thread;
use std::time::Duration;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ForkJoinExecutorFactory;
use fraktor_actor_kernel::kernel::actor::actor_ref::ActorRef;
use fraktor_actor_kernel::kernel::actor::actor_system::ActorSystem;
use fraktor_actor_kernel::kernel::actor::dispatch_settings::DispatchSettings;
use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
use fraktor_actor_kernel::kernel::actor::scheduler::TaskExecutor;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, BootstrapSetup};
use fraktor_actor_kernel::kernel::actor::supervision::{
  ActorError, Directive, GuardianSupervisorStrategy, SupervisorStrategy,
};
use fraktor_actor_kernel::kernel::actor::{Actor, ActorContext, Kill, Props};
use fraktor_actor_kernel::kernel::dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID};
use fraktor_actor_kernel::kernel::message::Message;
use fraktor_actor_port::executor::{ExecutorKind, ExecutorSettings};
use fraktor_actor_port::ExecutionFailure;
use fraktor_testkit::fraktorspec::FraktorSpec;
use fraktor_testkit::test_actors::echo_actor_props;
use fraktor_testkit::test_kit::TestProbe;
use fraktor_testkit::test_kit_extension::TestTimeFactor;

const ONE_SECOND: Duration = Duration::from_secs(1);

/// The original's `ExecutionContexts.global()`: it runs every task on some
/// thread that is not the caller's.
struct GlobalExecutionContext;

impl TaskExecutor for GlobalExecutionContext {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    drop(thread::spawn(task));
    Ok(())
  }
}

/// Tells its probe about each task that it is given
/// (`ActorSystemDispatcherSpec.scala:29-40`).
struct SnitchingExecutionContext {
  test_actor: ActorRef,
  underlying: Arc<dyn TaskExecutor>,
}

impl SnitchingExecutionContext {
  fn new(probe: &TestProbe) -> Self {
    Self { test_actor: probe.ref_handle(), underlying: Arc::new(GlobalExecutionContext) }
  }
}

impl TaskExecutor for SnitchingExecutionContext {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    self.test_actor.tell("called", self.test_actor.no_sender());
    self.underlying.execute(task)
  }

  fn report_failure(&self, message: Option<&str>) {
    self.test_actor.tell("failed", self.test_actor.no_sender());
    self.underlying.report_failure(message);
  }
}

/// Answers `pong` to a `ping`.
struct Ponger;

impl Actor for Ponger {
  fn receive(&mut self, context: &mut ActorContext<'_>, message: Message) -> Result<(), ActorError> {
    if message == "ping" {
      context.tell(&context.sender(), "pong");
    }
    Ok(())
  }
}

fn spec() -> FraktorSpec {
  let mut settings = DispatchSettings::new();
  settings
    .alias_dispatcher("dispatcher-loop-1", "dispatcher-loop-2")
    .alias_dispatcher("dispatcher-loop-2", "dispatcher-loop-1");
  FraktorSpec::with_setup("ActorSystemDispatchersSpec", ActorSystemSetup::empty().with_setup(settings))
}

/// `ActorSystem(name, config, defaultExecutionContext = Some(context))`.
fn system_with_context(name: &str, config: ActorSystemSetup, context: Arc<dyn TaskExecutor>) -> ActorSystem {
  let bootstrap = BootstrapSetup::new().with_default_execution_context(context);
  let setup = config.with_setup(std_dispatcher_prerequisites()).with_setup(bootstrap);
  ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
}

/// The `fork-join-executor` on which the default dispatcher runs without a
/// given context (`reference.conf:398-400`).
fn fork_join_default() -> Dispatchers {
  let two_threads = ForkJoinExecutorFactory::new(NonZeroUsize::MIN.saturating_add(1));
  Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, Arc::new(two_threads), Throughput::new(5))
}

/// `pekko.actor.internal-dispatcher = pekko.actor.default-dispatcher`.
fn internal_is_default() -> DispatchSettings {
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  settings
}

/// Returns the id of the dispatcher that the thread `name` of `system` belongs to.
fn dispatcher_id(system: &str, thread: &str) -> String {
  let numbered = thread.strip_prefix(system).and_then(|rest| rest.strip_prefix('-'));
  let id = numbered.and_then(|rest| rest.rsplit_once('-')).map(|(id, _)| id);
  id.unwrap_or_else(|| panic!("the thread {thread:?} belongs to no dispatcher of {system}")).to_string()
}

fn wait_for_thread(threads: &mpsc::Receiver<String>) -> String {
  threads.recv_timeout(TestTimeFactor::from_env().dilated(Duration::from_secs(5))).expect("the guardian ran")
}

fn thread_name() -> String {
  thread::current().name().unwrap_or("").to_string()
}

/// Returns the id of the dispatcher of the built-in `/user` in a system with
/// `config`. `/user` decides on the failure of a top-level actor in a run of its
/// own mailbox (`dungeon/FaultHandling.scala:305-325`).
fn user_guardian_dispatcher(name: &str, config: ActorSystemSetup) -> String {
  let (sender, threads) = mpsc::channel();
  let sender = Arc::new(Mutex::new(sender));
  let strategy = GuardianSupervisorStrategy::new(move || {
    let sender = Arc::clone(&sender);
    SupervisorStrategy::one_for_one(0).with_decider(move |_, _| {
      sender.lock().unwrap().send(thread_name()).unwrap();
      Directive::Stop
    })
  });
  let setup = config.with_setup(std_dispatcher_prerequisites()).with_setup(fork_join_default()).with_setup(strategy);
  let mut system = ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup);
  let failing = system.actor_of(Props::empty());
  failing.tell(Kill, failing.no_sender());
  let thread = wait_for_thread(&threads);
  system.terminate_and_run();
  dispatcher_id(name, &thread)
}

// The ActorSystem must: "work with a passed in ExecutionContext"
#[test]
fn work_with_a_passed_in_execution_context() {
  let mut spec = spec();
  let mut ec_probe = TestProbe::new(spec.system_mut());
  let context = Arc::new(SnitchingExecutionContext::new(&ec_probe));
  let name = "ActorSystemDispatchersSpec-passed-in-ec";
  let mut system2 = system_with_context(name, ActorSystemSetup::empty(), context);

  let actor = system2.actor_of(Props::new(|| Ponger));
  let mut probe = TestProbe::new(spec.system_mut());
  probe.send(&actor, "ping");

  ec_probe.expect_msg_within(ONE_SECOND, "called");
  probe.expect_msg_within(ONE_SECOND, "pong");
  system2.terminate_and_run();
  spec.terminate();
}

// The ActorSystem must: "not use passed in ExecutionContext if executor is configured"
#[test]
fn not_use_passed_in_execution_context_if_executor_is_configured() {
  let mut spec = spec();
  let mut ec_probe = TestProbe::new(spec.system_mut());
  let context = Arc::new(SnitchingExecutionContext::new(&ec_probe));
  let executor = ExecutorSettings::empty().with_executor(ExecutorKind::ForkJoin);
  let dispatchers = fork_join_default().with_executor_settings(DEFAULT_DISPATCHER_ID, executor);
  let config = ActorSystemSetup::empty().with_setup(dispatchers);
  let mut system2 = system_with_context("ActorSystemDispatchersSpec-ec-configured", config, context);

  let actor = system2.actor_of(echo_actor_props());
  let mut probe = TestProbe::new(spec.system_mut());
  probe.send(&actor, "ping");

  let settings = spec.test_kit_settings();
  ec_probe.expect_no_message(settings.dilated(settings.expect_no_message_default_timeout()));
  probe.expect_msg_within(ONE_SECOND, "ping");
  system2.terminate_and_run();
  spec.terminate();
}

// The ActorSystem must: "provide a single place to override the internal dispatcher"
#[test]
fn provide_a_single_place_to_override_the_internal_dispatcher() {
  let config = ActorSystemSetup::empty().with_setup(internal_is_default());
  let id = user_guardian_dispatcher("ActorSystemDispatchersSpec-override-internal-disp", config);
  assert_eq!(id, "pekko.actor.default-dispatcher");
}

// The ActorSystem must: "provide internal execution context instance through BootstrapSetup"
#[test]
fn provide_internal_execution_context_instance_through_bootstrap_setup() {
  let mut spec = spec();
  let mut ec_probe = TestProbe::new(spec.system_mut());
  let context = Arc::new(SnitchingExecutionContext::new(&ec_probe));
  let config = ActorSystemSetup::empty().with_setup(internal_is_default());
  let name = "ActorSystemDispatchersSpec-passed-in-ec-for-internal";
  let mut system2 = system_with_context(name, config, context);

  let actor = system2.actor_of(Props::new(|| Ponger).with_dispatcher(INTERNAL_DISPATCHER_ID));
  let mut probe = TestProbe::new(spec.system_mut());
  probe.send(&actor, "ping");

  ec_probe.expect_msg_within(ONE_SECOND, "called");
  probe.expect_msg_within(ONE_SECOND, "pong");
  system2.terminate_and_run();
  spec.terminate();
}

// The ActorSystem must: "use an internal dispatcher for the guardian by default"
#[test]
fn use_an_internal_dispatcher_for_the_guardian_by_default() {
  let id = user_guardian_dispatcher("ActorSystemDispatchersSpec", ActorSystemSetup::empty());
  assert_eq!(id, "pekko.actor.internal-dispatcher");
}

/// Reports the thread that it starts on, as `Props.empty` cannot.
struct ThreadReporter(Arc<Mutex<mpsc::Sender<String>>>);

impl Actor for ThreadReporter {
  fn pre_start(&mut self, _context: &mut ActorContext<'_>) -> Result<(), ActorError> {
    self.0.lock().unwrap().send(thread_name()).unwrap();
    Ok(())
  }

  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

// The ActorSystem must: "use the default dispatcher by a user provided user guardian"
#[test]
fn use_the_default_dispatcher_by_a_user_provided_user_guardian() {
  let name = "ActorSystemDispatchersSpec-custom-user-guardian";
  let (sender, threads) = mpsc::channel();
  let sender = Arc::new(Mutex::new(sender));
  let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(fork_join_default());
  let guardian = Props::new(move || ThreadReporter(Arc::clone(&sender)));
  let mut system = ActorSystem::with_guardian(name, Arc::new(ChannelBoundary::new()), setup, guardian);

  assert_eq!(dispatcher_id(name, &wait_for_thread(&threads)), "pekko.actor.default-dispatcher");
  system.terminate_and_run();
}

// The ActorSystem must: "provide a good error on an dispatcher alias loop in the config"
#[test]
fn provide_a_good_error_on_an_dispatcher_alias_loop_in_the_config() {
  let mut spec = spec();
  let refused: Result<_, ConfigurationError> = spec.system().lookup_dispatcher("dispatcher-loop-1");
  let error = refused.expect_err("a loop of aliases leads to no dispatcher");
  assert!(error.to_string().contains("dispatcher-loop-"), "{error}");
  spec.terminate();
}
