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

//! The systems that run the entities of the four-phase replays.

use std::{
  sync::Arc,
  thread,
  time::{Duration, Instant},
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::setup::ActorSystemSetup,
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID},
  executor::ShardBoundary,
};
use fraktor_actor_typed_kernel::{
  actor_ref::ActorRef,
  actor_system::ActorSystem,
  adapter::typed::TypedActorRefOps,
  behavior::{Behavior, Behaviors},
};
use fraktor_persistence_kernel::extension::PersistenceSetup;
use fraktor_persistence_testkit::dilated;
use fraktor_testkit_typed::ManualTime;

use crate::aggregate_fixture::{run_until_idle, test_kit_with_setup, TestKit};

/// How long a system with threads of its own may take for one step.
pub(crate) const PATIENCE: Duration = Duration::from_secs(10);

/// Starts a system whose default dispatcher has threads of its own.
pub(crate) fn system_on_threads<T: Send + 'static>(
  guardian: Behavior<T>,
  name: &str,
  persistence: PersistenceSetup,
) -> ActorSystem<T> {
  let boundary = ChannelBoundary::new();
  let threads = boundary.default_dispatcher_executor_factory().expect("the boundary runs dispatchers");
  let dispatchers = Dispatchers::with_defaults().with_executor(DEFAULT_DISPATCHER_ID, threads, Throughput::new(5));
  let setup = ActorSystemSetup::empty()
    .with_setup(std_dispatcher_prerequisites())
    .with_setup(dispatchers)
    .with_setup(persistence);
  ActorSystem::with_setup(guardian, name, Arc::new(boundary), setup)
}

/// What runs the entities.
pub(crate) enum Host {
  /// The test runs every message and moves the clock.
  Driven { kit: Box<TestKit>, time: ManualTime },
  /// Threads run the messages and the clock is real. The test only sends, and looks at the result. It
  /// uses neither `ActorTestKit` nor `ManualTime`, because both run messages while they wait.
  Threads(Box<ActorSystem<()>>),
}

impl Host {
  pub(crate) fn driven(persistence: PersistenceSetup) -> Self {
    let kit = Box::new(test_kit_with_setup("FourPhaseMbt", ManualTime::config().with_setup(persistence)));
    let time = ManualTime::from_system(kit.system());
    Self::Driven { kit, time }
  }

  pub(crate) fn threads(persistence: PersistenceSetup) -> Self {
    Self::Threads(Box::new(system_on_threads(Behaviors::empty(), "PooledFourPhaseMbt", persistence)))
  }

  pub(crate) fn system(&self) -> &ActorSystem<()> {
    match self {
      | Self::Driven { kit, .. } => kit.system(),
      | Self::Threads(system) => system,
    }
  }

  pub(crate) fn spawn<M: Send + 'static>(&self, behavior: Behavior<M>, name: &str) -> ActorRef<M> {
    match self {
      | Self::Driven { kit, .. } => kit.spawn_named(behavior, name),
      | Self::Threads(system) => system.system_actor_of(behavior, name).expect("start an actor"),
    }
  }

  /// Runs what the last stimulus started. Threads need no help.
  pub(crate) fn settle(&self) {
    if let Self::Driven { kit, .. } = self {
      run_until_idle(kit);
    }
  }

  /// Moves the clock of a driven system. With threads the time passes by itself.
  pub(crate) fn time_passes(&self, amount: Duration) {
    if let Self::Driven { time, .. } = self {
      time.time_passes(amount);
    }
    self.settle();
  }

  pub(crate) fn is_terminated<M: 'static>(&self, actor: &ActorRef<M>) -> bool {
    let classic = actor.to_classic().expect("classic");
    self.system().classic().is_actor_terminated(&classic)
  }

  pub(crate) fn wait_for_end<M: 'static>(&self, actor: &ActorRef<M>) {
    self.settle();
    let deadline = Instant::now() + dilated(PATIENCE);
    while !self.is_terminated(actor) {
      assert!(Instant::now() < deadline, "the actor did not end");
      thread::yield_now();
    }
  }
}

impl Drop for Host {
  fn drop(&mut self) {
    if let Self::Threads(system) = self {
      drop(system.terminate());
    }
  }
}
