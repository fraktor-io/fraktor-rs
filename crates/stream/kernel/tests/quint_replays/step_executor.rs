// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A dispatcher whose mailbox runs a test takes one at a time.

use std::{
  collections::VecDeque,
  sync::{Arc, Mutex},
  thread,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput},
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};

use super::drive::drive_until;

/// Queues every mailbox run. With a throughput of one, a run handles at most one message.
#[derive(Clone, Default)]
pub(crate) struct StepExecutor(Arc<Mutex<VecDeque<Runnable>>>);

impl StepExecutor {
  /// Starts a system whose dispatcher `id` is `executor`, for every pair.
  pub(crate) fn system(name: &str, executors: &[(&'static str, &Self)]) -> ActorSystem {
    Self::system_with(name, executors, ActorSystemSetup::empty())
  }

  /// Does the same as [`system`](Self::system) for a system that takes the rest of its parts from `setup`.
  pub(crate) fn system_with(name: &str, executors: &[(&'static str, &Self)], setup: ActorSystemSetup) -> ActorSystem {
    let dispatchers = executors.iter().fold(Dispatchers::with_defaults(), |all, (id, executor)| {
      all.with_executor(id, Arc::new((*executor).clone()), Throughput::new(1))
    });
    let setup = setup.with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), setup)
  }

  /// Takes the oldest run and returns whether there was one.
  pub(crate) fn step(&self) -> bool {
    let task = self.0.lock().unwrap().pop_front();
    task.map(Runnable::run).is_some()
  }

  /// Waits until each of `executors` has a run queued.
  pub(crate) fn await_runs(system: &mut ActorSystem, executors: &[&Self]) {
    let queued = |executor: &&Self| !executor.0.lock().unwrap().is_empty();
    assert!(drive_until(system, |_| executors.iter().all(queued)), "every actor has a run queued");
  }

  /// Terminates `system` and takes the turns that its actors have left on `executors`: the end of
  /// the system waits for them, and nobody else runs these dispatchers.
  pub(crate) fn end(system: &mut ActorSystem, executors: &[&Self]) {
    drop(system.terminate());
    let ended = drive_until(system, |system| {
      while executors.iter().any(|executor| executor.step()) {}
      system.is_terminated()
    });
    assert!(ended || thread::panicking(), "the system ends");
  }

  /// Takes runs, and the work of the other dispatchers of `system`, until none is left.
  pub(crate) fn settle(&self, system: &mut ActorSystem) {
    system.run_until_idle();
    while self.step() {
      system.run_until_idle();
    }
  }
}

impl DispatcherExecutor for StepExecutor {
  fn execute(&self, task: Runnable) -> Result<(), ExecutionFailure> {
    self.0.lock().unwrap().push_back(task);
    Ok(())
  }

  fn shutdown(&self) {}
}

impl DispatcherExecutorFactory for StepExecutor {
  fn create(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }

  fn create_pinned(&self, _: &str) -> Box<dyn DispatcherExecutor> {
    Box::new(self.clone())
  }
}
