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

//! Regression tests for pool router routee startup cleanup (#2883).

use alloc::{boxed::Box, collections::VecDeque, vec, vec::Vec};
use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc as StdArc, Mutex};

use fraktor_actor_port::{
  DispatcherExecutor, DispatcherExecutorFactory, RejectedExecution, Runnable, WakeSignal, WakeSignalFactory,
};

use crate::kernel::{
  actor::{
    actor_ref::ActorRef,
    actor_system::{ActorSystem, RejectedExecutionException},
    error::ActorCreationError,
    logging::{LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
    supervision::ActorError,
    Actor, ActorContext, Props,
  },
  dispatch::{DispatcherPrerequisites, Dispatchers},
  message::Message,
  routing::router_config::{PoolKind, RouterConfig},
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
  fn execute(&self, task: Runnable) -> Result<(), RejectedExecution> {
    if self.reject.load(Ordering::SeqCst) {
      return Err(RejectedExecution::new(task));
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
      err.with_cause_ref::<RejectedExecutionException, _>(|_| ()).expect("cause lock").is_some()
    },
    | other => panic!("expected Configuration(RejectedExecutionException), got {other:?}"),
  };
  assert!(has_rejection_cause, "ConfigurationException must carry RejectedExecutionException");
  assert!(name_free, "failed router name must be released");
  assert_eq!(pinned_factory.created_count(), nr_of_instances);

  // Remaining prepared routees after the rejected one must already have their
  // mailboxes closed and pinned executors shut down before actor_of returns,
  // while the ActorSystem is still alive.
  for index in (reject_from_index + 1)..nr_of_instances {
    assert_eq!(
      pinned_factory.shutdown_count(index),
      1,
      "remaining prepared routee {index} must have its pinned executor shut down immediately"
    );
  }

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
