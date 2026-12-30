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

//! A host of stream actors that run only when a test lets them, on its own thread or on the threads of a
//! dispatcher.

use std::sync::Arc;

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{actor_system::ActorSystem, setup::ActorSystemSetup},
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_stream_kernel::kernel::{materializer::StreamMaterializer, stage_actor::StreamSupervisor};

use crate::{
  drive::drive_until, gated_executor::GatedExecutor, resting_system::RestingSystem,
  started_supervisor::await_supervisor,
};

/// A system whose stream actors run on the threads of a dispatcher that is held between two steps.
pub(crate) struct HeldThreads {
  system: ActorSystem,
  gate: GatedExecutor,
  materializer: StreamMaterializer,
}

impl HeldThreads {
  fn start() -> Self {
    let gate = GatedExecutor::new();
    let internal = ChannelBoundary::new().internal_dispatcher_executor_factory().expect("std has threads");
    let dispatchers = Dispatchers::with_defaults()
      .with_executor(DEFAULT_DISPATCHER_ID, Arc::new(gate.clone()), Throughput::new(5))
      .with_executor(INTERNAL_DISPATCHER_ID, internal, Throughput::new(5));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    let mut system = ActorSystem::with_setup("HeldThreads", Arc::new(ChannelBoundary::new()), setup);
    let supervisor = StreamSupervisor::start(&system).expect("supervisor");
    let materializer = StreamMaterializer::defaults().with_supervisor(&supervisor);
    await_supervisor(&mut system, &materializer);
    let held = Self { system, gate, materializer };
    held.run_actors();
    held
  }

  /// Lets the threads run until the actors have nothing left to do, and holds them again. A run that is
  /// held when all earlier ones have ended is new work.
  fn run_actors(&self) {
    self.gate.release();
    self.gate.hold();
    while self.gate.held_runs() > 0 {
      self.gate.release();
      self.gate.hold();
    }
  }
}

impl Drop for HeldThreads {
  fn drop(&mut self) {
    self.gate.release();
    self.materializer.shutdown();
    drop(self.system.terminate());
    drive_until(&mut self.system, ActorSystem::is_terminated);
  }
}

/// Where the actors of a stream run. Between two calls of [`run_actors`](Self::run_actors) none does.
pub(crate) enum Host {
  ThisThread(RestingSystem),
  Threads(HeldThreads),
}

impl Host {
  pub(crate) fn on_this_thread() -> Self {
    Self::ThisThread(RestingSystem::on_this_thread())
  }

  pub(crate) fn on_threads() -> Self {
    Self::Threads(HeldThreads::start())
  }

  /// An island was created, and nothing has started it. A test on the thread of the test sees that by
  /// itself.
  pub(crate) fn assert_start_waits(&self) {
    if let Self::Threads(held) = self {
      assert!(held.gate.held_runs() > 0, "the start of the island waits for its thread");
    }
  }

  pub(crate) const fn materializer(&self) -> &StreamMaterializer {
    match self {
      | Self::ThisThread(resting) => &resting.materializer,
      | Self::Threads(held) => &held.materializer,
    }
  }

  pub(crate) fn run_actors(&mut self) {
    match self {
      | Self::ThisThread(resting) => resting.rest(),
      | Self::Threads(held) => held.run_actors(),
    }
  }
}
