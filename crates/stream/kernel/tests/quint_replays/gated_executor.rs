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

//! A thread-backed dispatcher executor whose work a test can hold back.

use std::{
  mem,
  sync::{Arc, Mutex},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    logging::{LoggerSpec, LoggersSetup},
    setup::ActorSystemSetup,
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_port::{DispatcherExecutor, DispatcherExecutorFactory, ExecutionFailure, Runnable};

type HeldRun = (Arc<dyn DispatcherExecutor>, Runnable);

#[derive(Default)]
struct Gate {
  closed: bool,
  held: Vec<HeldRun>,
}

/// Runs work on the threads of the platform's internal dispatcher, except while it is held.
#[derive(Clone)]
pub(crate) struct GatedExecutor {
  threads: Arc<dyn DispatcherExecutorFactory>,
  gate: Arc<Mutex<Gate>>,
}

impl GatedExecutor {
  pub(crate) fn new() -> Self {
    let threads = ChannelBoundary::new().internal_dispatcher_executor_factory().expect("std has threads");
    Self { threads, gate: Arc::default() }
  }

  /// Starts a system on threads whose internal dispatcher is this executor.
  pub(crate) fn start_system(&self, name: &str) -> ActorSystem {
    ActorSystem::with_setup(name, Arc::new(ChannelBoundary::new()), self.setup())
  }

  /// The setup of a system on threads whose internal dispatcher is this executor.
  pub(crate) fn setup(&self) -> ActorSystemSetup {
    self.setup_without_prerequisites().with_setup(std_dispatcher_prerequisites())
  }

  /// [`setup`](Self::setup) for a host that supplies the `DispatcherPrerequisites` itself. It has no
  /// logger actor, because the start of a system waits for each of them as well.
  pub(crate) fn setup_without_prerequisites(&self) -> ActorSystemSetup {
    ActorSystemSetup::empty()
      .with_setup(self.dispatchers())
      .with_setup(LoggersSetup::default().with_loggers(vec![LoggerSpec::standard_out_logger()]))
  }

  /// The dispatchers of a system on threads, of which the internal one is this executor.
  pub(crate) fn dispatchers(&self) -> Dispatchers {
    let default = ChannelBoundary::new().default_dispatcher_executor_factory().expect("std has threads");
    Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, default, Throughput::new(5)).with_executor(
      INTERNAL_DISPATCHER_ID,
      Arc::new(self.clone()),
      Throughput::new(5),
    )
  }

  /// Keeps every run that comes from now on, until [`release`](Self::release).
  pub(crate) fn hold(&self) {
    self.gate.lock().unwrap().closed = true;
  }

  /// Hands the runs that were kept to the threads, and every later one at once.
  pub(crate) fn release(&self) {
    let held = {
      let mut gate = self.gate.lock().unwrap();
      gate.closed = false;
      mem::take(&mut gate.held)
    };
    for (threads, run) in held {
      threads.execute(run).expect("the threads take a run that was held");
    }
  }

  fn gated(&self, threads: Box<dyn DispatcherExecutor>) -> Box<dyn DispatcherExecutor> {
    Box::new(GatedThreads { threads: Arc::from(threads), gate: Arc::clone(&self.gate) })
  }
}

impl DispatcherExecutorFactory for GatedExecutor {
  fn create(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.gated(self.threads.create(name))
  }

  fn create_pinned(&self, name: &str) -> Box<dyn DispatcherExecutor> {
    self.gated(self.threads.create_pinned(name))
  }
}

struct GatedThreads {
  threads: Arc<dyn DispatcherExecutor>,
  gate: Arc<Mutex<Gate>>,
}

impl DispatcherExecutor for GatedThreads {
  fn execute(&self, run: Runnable) -> Result<(), ExecutionFailure> {
    {
      let mut gate = self.gate.lock().unwrap();
      if gate.closed {
        gate.held.push((Arc::clone(&self.threads), run));
        return Ok(());
      }
    }
    self.threads.execute(run)
  }

  fn shutdown(&self) {
    self.threads.shutdown();
  }
}
