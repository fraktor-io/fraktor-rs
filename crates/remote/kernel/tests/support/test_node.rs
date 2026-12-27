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

use fraktor_actor_kernel::kernel::{
  actor::{
    actor_system::ActorSystem,
    setup::{ActorSystemSetup, ClockSetup},
  },
  dispatch::{DispatcherPrerequisites, Dispatchers, Throughput, DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID},
};
use fraktor_actor_port::Clock;

use super::test_host::{TestBoundary, TestSignals};

#[derive(Clone, Default)]
struct ManualClock(Arc<AtomicU64>);

impl Clock for ManualClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::SeqCst))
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
    Self::driven_with(name, ActorSystemSetup::empty())
  }

  /// A driven system with additional components, such as an observed scheduler.
  pub(crate) fn driven_with(name: &str, setup: ActorSystemSetup) -> Self {
    let clock = ManualClock::default();
    let setup = setup.with_setup(ClockSetup::new(Arc::new(clock.clone())));
    Self { system: ActorSystem::with_setup(name, Arc::new(TestBoundary::threadless()), setup), clock: Some(clock) }
  }

  /// A system whose dispatchers and scheduler run on threads. The test never drives it.
  pub(crate) fn threaded(name: &str) -> Self {
    let dispatchers =
      [DEFAULT_DISPATCHER_ID, INTERNAL_DISPATCHER_ID].into_iter().fold(Dispatchers::with_defaults(), |all, id| {
        all.with_executor(id, TestBoundary::dispatcher_threads(), Throughput::new(5))
      });
    let prerequisites = DispatcherPrerequisites::new(Arc::new(TestSignals));
    let setup = ActorSystemSetup::empty().with_setup(prerequisites).with_setup(dispatchers);
    Self { system: ActorSystem::with_setup(name, Arc::new(TestBoundary::threaded()), setup), clock: None }
  }

  /// Lets `amount` pass on the clock of a driven system, and runs everything that is due then.
  pub(crate) fn advance(&mut self, amount: Duration) {
    let nanos = u64::try_from(amount.as_nanos()).expect("a short time");
    self.clock.as_ref().expect("a driven system").0.fetch_add(nanos, Ordering::SeqCst);
    self.system.run_until_idle();
  }
}
