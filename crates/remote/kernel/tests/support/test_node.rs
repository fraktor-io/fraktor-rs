// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Actor systems for the replays of the remote kernel: one whose clock the test moves, and one that
//! runs on threads of its own.

use std::{
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor::adaptor::{std_dispatcher_prerequisites, ChannelBoundary};
use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    setup::{ActorSystemSetup, ClockSetup},
  },
  dispatch::{Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
  executor::ShardBoundary,
  message::Envelope,
};
use fraktor_actor_port::{supervision::FailureCatcher, Clock};

#[derive(Clone, Default)]
struct ManualClock(Arc<AtomicU64>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
  }
}

/// A [`ChannelBoundary`] that offers no threads. The scheduler of a system that can start a thread moves
/// itself in real time, whatever clock the system has.
#[derive(Default)]
struct ThreadlessBoundary(ChannelBoundary);

impl ShardBoundary for ThreadlessBoundary {
  fn post(&self, envelope: Envelope) {
    self.0.post(envelope);
  }

  fn poll(&self) -> Option<Envelope> {
    self.0.poll()
  }

  fn poll_within(&self, max: Duration) -> Option<Envelope> {
    self.0.poll_within(max)
  }

  fn has_pending(&self) -> bool {
    self.0.has_pending()
  }

  fn close(&self) {
    self.0.close();
  }

  fn is_closed(&self) -> bool {
    self.0.is_closed()
  }

  fn failure_catcher(&self) -> Option<Arc<dyn FailureCatcher>> {
    self.0.failure_catcher()
  }
}

/// The actor system of a replay.
pub(crate) struct TestNode {
  pub(crate) system: ActorSystem,
  /// The clock of a system that the test drives. `None` when threads run the system in real time.
  clock: Option<ManualClock>,
}

impl TestNode {
  /// A system that runs only while the test drives it.
  pub(crate) fn driven(name: &str) -> Self {
    let clock = ManualClock::default();
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(clock.clone())));
    Self { system: ActorSystem::with_setup(name, Arc::new(ThreadlessBoundary::default()), setup), clock: Some(clock) }
  }

  /// A system whose dispatchers and scheduler run on threads. The test never drives it.
  pub(crate) fn threaded(name: &str) -> Self {
    let boundary = Arc::new(ChannelBoundary::new());
    let executors = [
      (DEFAULT_DISPATCHER_ID, boundary.default_dispatcher_executor_factory().expect("default")),
      (INTERNAL_DISPATCHER_ID, boundary.internal_dispatcher_executor_factory().expect("internal")),
    ];
    let dispatchers = executors
      .into_iter()
      .fold(Dispatchers::with_defaults(), |all, (id, factory)| all.with_executor(id, factory, Throughput::new(5)));
    let setup = ActorSystemSetup::empty().with_setup(std_dispatcher_prerequisites()).with_setup(dispatchers);
    Self { system: ActorSystem::with_setup(name, boundary, setup), clock: None }
  }

  /// Lets `amount` pass on the clock of a driven system, and runs everything that is due then.
  pub(crate) fn advance(&mut self, amount: Duration) {
    let nanos = u64::try_from(amount.as_nanos()).expect("a short time");
    self.clock.as_ref().expect("a driven system").0.fetch_add(nanos, Ordering::SeqCst);
    self.system.run_until_idle();
  }
}
