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

//! Which executor a dispatcher gets in a system that was given an execution
//! context, as `MessageDispatcherConfigurator.configureExecutor` decides it
//! (`AbstractDispatcher.scala:410-449, 597-624`).

use std::{
  error::Error,
  iter::successors,
  num::NonZeroUsize,
  sync::{mpsc, Arc, Mutex},
  thread,
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_adaptor_std::thread_pool::ThreadPoolExecutorFactory;
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    dispatch_settings::DispatchSettings,
    error::ConfigurationError,
    scheduler::TaskExecutor,
    setup::{ActorSystemSetup, BootstrapSetup},
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{
    DispatcherConfig, DispatcherKind, Dispatchers, Throughput, DEFAULT_BLOCKING_IO_DISPATCHER_ID,
    DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID,
  },
  executor::ShardBoundary,
  message::Message,
};
use fraktor_actor_port::{
  executor::{ExecutorKind, ExecutorSettings},
  ExecutionFailure,
};
use fraktor_testkit::test_kit_extension::TestTimeFactor;

use super::support::NoCatcherBoundary;

const CONTEXT: &str = "bootstrap-context";
const WORKER: &str = "worker";
const OTHER: &str = "other";

/// Runs each task on a new thread named [`CONTEXT`].
struct NamedThreads;

impl TaskExecutor for NamedThreads {
  fn execute(&self, task: Box<dyn FnOnce() + Send>) -> Result<(), ExecutionFailure> {
    drop(thread::Builder::new().name(CONTEXT.into()).spawn(task).expect("a thread of the context"));
    Ok(())
  }
}

/// Answers each message with the name of the thread that runs it.
struct Reporter(Arc<Mutex<mpsc::Sender<String>>>);

impl Actor for Reporter {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    self.0.lock().unwrap().send(thread_name()).unwrap();
    Ok(())
  }
}

fn thread_name() -> String {
  thread::current().name().unwrap_or_default().to_string()
}

fn names(executor: ExecutorKind) -> ExecutorSettings {
  ExecutorSettings::empty().with_executor(executor).with_parallelism_min(1).with_parallelism_max(1)
}

fn one_thread() -> Arc<ThreadPoolExecutorFactory> {
  Arc::new(ThreadPoolExecutorFactory::new(NonZeroUsize::MIN))
}

fn aliased(id: &str, target: &str) -> DispatchSettings {
  let mut settings = DispatchSettings::new();
  settings.alias_dispatcher(id, target);
  settings
}

/// A platform that has no executor for any dispatcher.
fn threadless() -> Arc<dyn ShardBoundary> {
  Arc::new(NoCatcherBoundary::new())
}

fn start(
  name: &str,
  boundary: Arc<dyn ShardBoundary>,
  dispatchers: Dispatchers,
  settings: DispatchSettings,
) -> Result<ActorSystem, ConfigurationError> {
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(settings)
    .with_setup(BootstrapSetup::new().with_default_execution_context(Arc::new(NamedThreads)));
  ActorSystem::try_with_setup(name, boundary, setup)
}

/// Returns the thread on which an actor of `dispatcher` runs. A task of the
/// dispatcher runs on the same executor (`AbstractDispatcher.scala:208-218`).
fn runs_on(system: &mut ActorSystem, dispatcher: &str) -> String {
  let (sender, threads) = mpsc::channel();
  let wait = TestTimeFactor::from_env().dilated(Duration::from_secs(10));
  let reports = Arc::new(Mutex::new(sender.clone()));
  let actor = system.actor_of(Props::new(move || Reporter(Arc::clone(&reports))).with_dispatcher(dispatcher));
  actor.tell("where?", actor.no_sender());
  let thread = threads.recv_timeout(wait).expect("the actor ran without a caller that drives it");
  let context = system.dispatcher_execution_context(dispatcher).expect("the dispatcher runs tasks");
  assert!(context.execute(Box::new(move || sender.send(thread_name()).unwrap())).is_ok());
  let task = threads.recv_timeout(wait).expect("the task ran");
  let pool = |thread: &str| thread.rsplit_once('-').map(|(pool, _)| pool.to_string());
  assert_eq!(pool(&task), pool(&thread));
  thread
}

/// Asserts that `error` names the dispatcher `id` and the `executor` that nothing makes.
fn assert_unavailable(error: &(dyn Error + 'static), id: &str, executor: ExecutorKind) {
  let causes: Vec<String> = successors(Some(error), |error| (*error).source()).map(ToString::to_string).collect();
  let text = causes.join(": ");
  for part in [format!("[{id}]"), format!("[{executor:?}]")] {
    assert!(text.contains(&part), "{text:?} says {part:?}");
  }
}

/// `Dispatchers.scala:129, 136`: the default and the internal dispatcher are
/// looked up as the system starts, so an executor that nothing makes for one of
/// them fails the start (`AbstractDispatcher.scala:426-438, 447`).
#[test]
fn a_system_does_not_start_when_nothing_makes_the_executor_that_its_dispatcher_names() {
  for executor in [ExecutorKind::ForkJoin, ExecutorKind::ThreadPool, ExecutorKind::AffinityPool] {
    let internal_is_default = || aliased(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
    let mut in_settings = internal_is_default();
    in_settings.set_dispatcher_executor_settings(DEFAULT_DISPATCHER_ID, names(executor));
    let in_table = Dispatchers::with_defaults().with_executor_settings(DEFAULT_DISPATCHER_ID, names(executor));
    for (dispatchers, settings) in [(in_table, internal_is_default()), (Dispatchers::with_defaults(), in_settings)] {
      let started = start("NamedDefault", threadless(), dispatchers, settings);
      let Err(error) = started else { panic!("the default dispatcher has no executor, so the system does not start") };
      assert_unavailable(&error, DEFAULT_DISPATCHER_ID, executor);
    }

    let default_leads_to_worker = {
      let mut settings = aliased(DEFAULT_DISPATCHER_ID, WORKER);
      settings.alias_dispatcher(INTERNAL_DISPATCHER_ID, WORKER);
      settings
    };
    let worker = Dispatchers::with_defaults().with_executor_settings(WORKER, names(executor));
    let started = start("NamedByAlias", threadless(), worker, default_leads_to_worker);
    let Err(error) = started else { panic!("the dispatcher behind the alias has no executor") };
    assert_unavailable(&error, WORKER, executor);
  }
}

/// `reference.conf:641-651`: the internal dispatcher names the
/// `fork-join-executor` without any setting of the application.
#[test]
fn a_system_does_not_start_when_nothing_makes_the_executor_of_its_internal_dispatcher() {
  let started = start("NamedInternal", threadless(), Dispatchers::with_defaults(), DispatchSettings::new());
  let Err(error) = started else { panic!("the internal dispatcher has no executor, so the system does not start") };
  assert_unavailable(&error, INTERNAL_DISPATCHER_ID, ExecutorKind::ForkJoin);
}

/// Every other dispatcher is configured when it is first looked up
/// (`Dispatchers.scala:149, 159-198`), so only its lookups and its actors fail.
#[test]
fn a_lookup_fails_when_nothing_makes_the_executor_that_the_dispatcher_names() {
  let pinned = DispatcherConfig { id: OTHER.into(), kind: DispatcherKind::Pinned };
  let dispatchers = Dispatchers::new(vec![pinned])
    .with_executor_settings(WORKER, names(ExecutorKind::ForkJoin))
    .with_executor_settings(OTHER, names(ExecutorKind::ThreadPool));
  let settings = aliased(INTERNAL_DISPATCHER_ID, DEFAULT_DISPATCHER_ID);
  let mut system = start("NamedOther", threadless(), dispatchers, settings).expect("the context runs the system");
  for (id, executor) in [
    (WORKER, ExecutorKind::ForkJoin),
    (OTHER, ExecutorKind::ThreadPool),
    (DEFAULT_BLOCKING_IO_DISPATCHER_ID, ExecutorKind::ThreadPool),
  ] {
    let looked_up = system.lookup_dispatcher(id).err().unwrap_or_else(|| panic!("the lookup of {id} fails"));
    assert_unavailable(&looked_up, id, executor);
    let context = system.dispatcher_execution_context(id).err().unwrap_or_else(|| panic!("{id} runs no task"));
    assert_unavailable(&context, id, executor);
    let actor = system.try_actor_of(Props::empty().with_dispatcher(id), None);
    let refused = actor.err().unwrap_or_else(|| panic!("{id} takes no actor"));
    assert_unavailable(&refused, id, executor);
    assert!(!system.downgrade().dispatcher_has_executor(id), "{id}");
  }
  assert_eq!(runs_on(&mut system, DEFAULT_DISPATCHER_ID), CONTEXT);
  assert_eq!(runs_on(&mut system, INTERNAL_DISPATCHER_ID), CONTEXT);
  system.terminate_and_run();
}

/// `AbstractDispatcher.scala:441-446, 602-624`: the `default-executor` of a
/// section is the given context, whatever the default dispatcher runs on. A
/// configurator that is registered for the default dispatcher is no part of the
/// section that others fall back to (`Dispatchers.scala:212-213, 218-232`).
#[test]
fn a_dispatcher_on_the_default_executor_takes_the_context_beside_any_default_dispatcher() {
  let pinned = || Dispatchers::with_defaults().with_pinned(DEFAULT_DISPATCHER_ID, one_thread());
  let registered = || Dispatchers::with_defaults().with_executor(OTHER, one_thread(), Throughput::new(5));
  let pinned_other = || Dispatchers::with_defaults().with_pinned(OTHER, one_thread());
  let leads_to_other = || aliased(DEFAULT_DISPATCHER_ID, OTHER);
  for (name, dispatchers, settings, default) in [
    ("BesidePinned", pinned(), DispatchSettings::new(), DEFAULT_DISPATCHER_ID),
    ("BesideAliased", registered(), leads_to_other(), OTHER),
    ("BesideAliasedPinned", pinned_other(), leads_to_other(), OTHER),
  ] {
    let unnamed = "unnamed";
    let dispatchers = dispatchers
      .with_executor_settings(WORKER, names(ExecutorKind::Default))
      .with_executor_settings(unnamed, ExecutorSettings::empty().with_parallelism_max(1));
    let mut system = start(name, Arc::new(ChannelBoundary::new()), dispatchers, settings).expect("the system starts");
    assert_eq!(runs_on(&mut system, WORKER), CONTEXT, "{name}");
    assert_eq!(runs_on(&mut system, unnamed), CONTEXT, "{name}");
    let thread = runs_on(&mut system, DEFAULT_DISPATCHER_ID);
    assert!(thread.starts_with(&format!("{name}-{default}-")), "{name}: the default dispatcher ran on {thread:?}");
    system.terminate_and_run();
  }
}

/// The section of the dispatcher decides beside a pinned default dispatcher too:
/// one that names an executor gets threads of its own.
#[test]
fn a_dispatcher_that_names_an_executor_keeps_off_the_context_beside_a_pinned_default() {
  let dispatchers = Dispatchers::with_defaults()
    .with_pinned(DEFAULT_DISPATCHER_ID, one_thread())
    .with_executor_settings(WORKER, names(ExecutorKind::ForkJoin));
  let system = start("NamedBesidePinned", Arc::new(ChannelBoundary::new()), dispatchers, DispatchSettings::new());
  let mut system = system.expect("the system starts");
  let thread = runs_on(&mut system, WORKER);
  assert!(thread.starts_with("NamedBesidePinned-worker-"), "ran on {thread:?}");
  system.terminate_and_run();
}

/// The internal and the blocking dispatcher are sections like any other, so the
/// `default-executor` in them goes ahead of the one in `reference.conf:643, 655`.
#[test]
fn a_built_in_dispatcher_on_the_default_executor_takes_the_context() {
  for id in [INTERNAL_DISPATCHER_ID, DEFAULT_BLOCKING_IO_DISPATCHER_ID] {
    let dispatchers = Dispatchers::with_defaults().with_executor_settings(id, names(ExecutorKind::Default));
    let system = start("BuiltInOnContext", Arc::new(ChannelBoundary::new()), dispatchers, DispatchSettings::new());
    let mut system = system.expect("the system starts");
    assert_eq!(runs_on(&mut system, id), CONTEXT, "{id}");
    system.terminate_and_run();
  }
}
