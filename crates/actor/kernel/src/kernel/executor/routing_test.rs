// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Regression tests for pool router routee startup cleanup (#2883) and for the start of a
//! router head before its parent files it (#3141).

use alloc::{boxed::Box, collections::VecDeque, vec, vec::Vec};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::{
  sync::{Arc as StdArc, Mutex},
  thread,
};

use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, RejectedExecution, Runnable, WakeSignal,
  WakeSignalFactory,
};

use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, RejectedExecutionError},
    deploy::GroupKind,
    error::ActorCreationError,
    logging::{LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers},
  message::Message,
  routing::router_config::{GroupRouterConfig, PoolKind, RouterConfig},
  sync::Arc,
  tests::{ChannelBoundary, CondvarSignal},
};

const PINNED_REJECTING_DISPATCHER: &str = "pinned-rejecting";

struct CondvarSignals;

impl WakeSignalFactory for CondvarSignals {
  fn new_signal(&self) -> Box<dyn WakeSignal> {
    Box::new(CondvarSignal::new())
  }
}

struct PinnedRouteeRecord {
  shutdown_count: StdArc<AtomicUsize>,
  tasks: StdArc<Mutex<VecDeque<Runnable>>>,
}

/// Pinned executor factory that records each created routee's executor and
/// lets the test configure which routees reject execution.
#[derive(Clone)]
struct RecordingPinnedFactory {
  reject_from_index: usize,
  records: StdArc<Mutex<Vec<PinnedRouteeRecord>>>,
}

impl RecordingPinnedFactory {
  fn new(reject_from_index: usize) -> Self {
    Self { reject_from_index, records: StdArc::new(Mutex::new(Vec::new())) }
  }

  fn created_count(&self) -> usize {
    self.records.lock().unwrap().len()
  }

  fn shutdown_count(&self, index: usize) -> usize {
    self.records.lock().unwrap()[index].shutdown_count.load(Ordering::SeqCst)
  }

  fn drain_all(&self) {
    let queues: Vec<_> = self.records.lock().unwrap().iter().map(|record| StdArc::clone(&record.tasks)).collect();
    for queue in queues {
      while let Some(task) = queue.lock().unwrap().pop_front() {
        task.run();
      }
    }
  }
}

struct RecordingPinnedExecutor {
  reject: StdArc<AtomicBool>,
  shutdown_count: StdArc<AtomicUsize>,
  tasks: StdArc<Mutex<VecDeque<Runnable>>>,
}

impl DispatcherExecutor for RecordingPinnedExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    if self.reject.load(Ordering::SeqCst) {
      return Err(RejectedExecution::new(task).into());
    }
    self.tasks.lock().unwrap().push_back(task);
    Ok(())
  }

  fn shutdown(&self) {
    self.shutdown_count.fetch_add(1, Ordering::SeqCst);
  }
}

impl DispatcherExecutorFactory for RecordingPinnedFactory {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    panic!("pinned dispatcher must call create_pinned, not create")
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    let mut records = self.records.lock().unwrap();
    let index = records.len();
    let reject = StdArc::new(AtomicBool::new(index >= self.reject_from_index));
    let shutdown_count = StdArc::new(AtomicUsize::new(0));
    let tasks = StdArc::new(Mutex::new(VecDeque::new()));
    records.push(PinnedRouteeRecord { shutdown_count: StdArc::clone(&shutdown_count), tasks: StdArc::clone(&tasks) });
    Box::new(RecordingPinnedExecutor { reject, shutdown_count, tasks })
  }
}

struct NoopActor;

impl Actor for NoopActor {
  fn receive(&mut self, _context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    Ok(())
  }
}

type SpawnOutcome = StdArc<Mutex<Option<(Result<ActorRef, ActorCreationError>, bool)>>>;

struct PoolSpawner {
  nr_of_instances: usize,
  outcome: SpawnOutcome,
}

impl Actor for PoolSpawner {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let router_props = Props::new(|| NoopActor)
      .with_dispatcher(PINNED_REJECTING_DISPATCHER)
      .with_router(RouterConfig::new(PoolKind::RoundRobin, self.nr_of_instances));
    let result = context.actor_of(router_props, "pool");
    let name_free = context.child("pool").is_none();
    *self.outcome.lock().unwrap() = Some((result, name_free));
    Ok(())
  }
}

fn run_pinned_pool_early_rejection(nr_of_instances: usize, reject_from_index: usize) {
  let pinned_factory = RecordingPinnedFactory::new(reject_from_index);
  let dispatchers =
    Dispatchers::with_defaults().with_pinned(PINNED_REJECTING_DISPATCHER, Arc::new(pinned_factory.clone()));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("PinnedPoolRejection", Arc::new(ChannelBoundary::new()), setup);
  let outcome: SpawnOutcome = StdArc::new(Mutex::new(None));
  let parent = system.actor_of(Props::new({
    let outcome = StdArc::clone(&outcome);
    move || PoolSpawner { nr_of_instances, outcome: StdArc::clone(&outcome) }
  }));
  parent.tell("spawn", system.dead_letters());
  system.run_until_idle();

  let (result, name_free) = outcome.lock().unwrap().take().expect("parent must record pool spawn outcome");
  let has_rejection_cause = match result {
    | Err(ActorCreationError::Configuration(err)) => {
      err.with_cause_ref::<RejectedExecutionError, _>(|_| ()).expect("cause lock").is_some()
    },
    | other => panic!("expected Configuration(RejectedExecutionError), got {other:?}"),
  };
  assert!(has_rejection_cause, "ConfigurationError must carry RejectedExecutionError");
  assert!(name_free, "failed router name must be released");
  // A pinned dispatcher makes its executor with its first run (`Dispatcher.scala:52-66`),
  // so the prepared routees after the rejected one never get a thread.
  assert_eq!(pinned_factory.created_count(), reject_from_index + 1, "a routee that never started has no executor");

  // The routees that started before the rejection go on, each on its own executor
  // (`RoutedActorCell.scala:114-130`, #3031), until the system ends.
  pinned_factory.drain_all();
  system.run_until_idle();
  for index in 0..reject_from_index {
    assert_eq!(pinned_factory.shutdown_count(index), 0, "started routee {index} must keep its pinned executor");
  }
  system.executor_for_test().force_release();
  for index in 0..reject_from_index {
    assert_eq!(
      pinned_factory.shutdown_count(index),
      1,
      "the end of the system must shut down the pinned executor of started routee {index} once"
    );
  }
}

#[test]
fn pinned_pool_closes_remaining_prepared_routees_when_first_routee_is_rejected() {
  run_pinned_pool_early_rejection(3, 0);
}

#[test]
fn pinned_pool_closes_remaining_prepared_routees_when_middle_routee_is_rejected() {
  run_pinned_pool_early_rejection(3, 1);
}

const HEAD_DISPATCHER: &str = "looks-up-the-head";

type LookUp = Box<dyn Fn() -> bool + Send>;

/// What the dispatcher of the head sees when it is asked for the first run of the head.
#[derive(Clone)]
struct HeadLookups {
  /// Says whether others find the head at this moment.
  look_up: StdArc<Mutex<Option<LookUp>>>,
  found: StdArc<Mutex<Vec<bool>>>,
  refuses: bool,
}

impl DispatcherExecutor for HeadLookups {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    let look_up = self.look_up.lock().unwrap().take().expect("the parent says what to look up");
    // Another thread may look the head up at any time, also at this moment.
    let (look_up, found) = thread::spawn(move || {
      let found = look_up();
      (look_up, found)
    })
    .join()
    .unwrap();
    *self.look_up.lock().unwrap() = Some(look_up);
    self.found.lock().unwrap().push(found);
    if self.refuses {
      Err(RejectedExecution::new(task).into())
    } else {
      Ok(())
    }
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for HeadLookups {
  fn create(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    panic!("pinned dispatcher must call create_pinned, not create")
  }

  fn create_pinned(&self, _name: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}

struct HeadSpawner {
  router: Props,
  lookups: HeadLookups,
  outcome: SpawnOutcome,
}

impl Actor for HeadSpawner {
  fn receive(&mut self, context: &mut ActorContext<'_>, _message: Message) -> Result<(), ActorError> {
    let (system, path) = (context.system(), context.self_ref().path().with_child("router"));
    let look_up: LookUp = Box::new(move || !system.resolve_actor_ref(&path).is_terminated());
    *self.lookups.look_up.lock().unwrap() = Some(look_up);
    let result = context.actor_of(self.router.clone(), "router");
    let name_free = context.child("router").is_none();
    *self.outcome.lock().unwrap() = Some((result, name_free));
    Ok(())
  }
}

/// Lets a parent create `router`, and returns whether others found the head each time its
/// dispatcher was asked to run it, with the outcome of the creation.
fn look_up_starting_head(router: Props, refuses: bool) -> (Vec<bool>, Result<ActorRef, ActorCreationError>, bool) {
  let lookups =
    HeadLookups { look_up: StdArc::new(Mutex::new(None)), found: StdArc::new(Mutex::new(Vec::new())), refuses };
  let dispatchers = Dispatchers::with_defaults().with_pinned(HEAD_DISPATCHER, Arc::new(lookups.clone()));
  let setup = ActorSystemSetup::empty()
    .with_setup(DispatcherPrerequisites::new(Arc::new(CondvarSignals)))
    .with_setup(LoggersSetup::defaults().with_loggers(vec![LoggerSpec::standard_out_logger()]))
    .with_setup(dispatchers);
  let mut system = ActorSystem::with_setup("HeadStartOrder", Arc::new(ChannelBoundary::new()), setup);
  let outcome: SpawnOutcome = StdArc::new(Mutex::new(None));
  let parent = system.actor_of(Props::new({
    let (lookups, outcome) = (lookups.clone(), StdArc::clone(&outcome));
    move || HeadSpawner { router: router.clone(), lookups: lookups.clone(), outcome: StdArc::clone(&outcome) }
  }));
  parent.tell("spawn", system.dead_letters());
  system.run_until_idle();
  let (result, name_free) = outcome.lock().unwrap().take().expect("the parent records the outcome");
  let found = lookups.found.lock().unwrap().clone();
  system.executor_for_test().force_release();
  (found, result, name_free)
}

fn routers() -> [(&'static str, Props); 2] {
  let pool = RouterConfig::new(PoolKind::RoundRobin, 2).with_router_dispatcher(HEAD_DISPATCHER);
  let group = GroupRouterConfig::new(GroupKind::RoundRobin, Vec::new()).with_router_dispatcher(HEAD_DISPATCHER);
  [("pool", Props::new(|| NoopActor).with_router(pool)), ("group", Props::new(|| NoopActor).with_group_router(group))]
}

// Pekko v2.0.0 `RepointableActorRef.scala:130-131`, `dungeon/Children.scala:348` (#3141).
#[test]
fn a_router_head_is_found_only_after_its_dispatcher_took_its_start() {
  for (kind, router) in routers() {
    let (found, result, name_free) = look_up_starting_head(router, false);
    assert_eq!(found, [false], "{kind}: nobody finds a head that has not started");
    assert!(result.is_ok(), "{kind}: {result:?}");
    assert!(!name_free, "{kind}: its parent finds a head that has started");
  }
}

// Pekko v2.0.0 `RepointableActorRef.scala:130-131`, `dungeon/Children.scala:335-337, 348` (#3141).
#[test]
fn a_router_head_whose_dispatcher_refuses_its_start_is_never_found() {
  for (kind, router) in routers() {
    let (found, result, name_free) = look_up_starting_head(router, true);
    assert_eq!(found, [false, false], "{kind}: nobody finds a head whose start is refused");
    assert!(matches!(result, Err(ActorCreationError::Configuration(_))), "{kind}: {result:?}");
    assert!(name_free, "{kind}: the name of a refused head is free");
  }
}
