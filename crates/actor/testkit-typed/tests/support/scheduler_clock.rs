// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2017-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A clock that a test moves by hand for the real scheduler of a test kit.

use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use std::{
  sync::{
    atomic::{AtomicU64, Ordering},
    Arc,
  },
  time::Duration,
};

use fraktor_actor_port::{scheduler::TickOutcome, Clock};
use fraktor_testkit_typed::actor_test_kit::ActorTestKit;

/// The tick of the scheduler's wheel.
pub(crate) const SCHEDULER_TICK: Duration = Duration::from_millis(10);

/// The clock of a system whose scheduler moves only in [`Self::elapse`].
///
/// The system keeps its own scheduler, unlike with `ManualTime`, so a test
/// still runs the reservations and cancellations of the real one.
#[derive(Default)]
pub(crate) struct SchedulerClock(AtomicU64);

impl Clock for SchedulerClock {
  fn monotonic(&self) -> Duration {
    Duration::from_nanos(self.0.load(Ordering::Relaxed))
  }
}

impl SchedulerClock {
  /// Creates an `ActorTestKit` whose system uses this manual clock from startup.
  pub(crate) fn kit(name: &str) -> (ActorTestKit, Arc<Self>) {
    let clock = Arc::new(Self::default());
    let setup = ActorSystemSetup::empty().with_setup(ClockSetup::new(clock.clone()));
    (ActorTestKit::with_setup(name, setup), clock)
  }

  /// Moves the clock by `remaining`, a tick at a time, and runs the
  /// reservations that come due. The actors do not run.
  pub(crate) fn elapse(&self, kit: &ActorTestKit, mut remaining: Duration) {
    let system = kit.system().classic();
    loop {
      while let TickOutcome::Advanced = system.advance_scheduler_tick() {}
      if remaining.is_zero() {
        break;
      }
      self.0.fetch_add(SCHEDULER_TICK.as_nanos() as u64, Ordering::Relaxed);
      remaining = remaining.saturating_sub(SCHEDULER_TICK);
    }
  }

  /// Moves the clock as [`Self::elapse`] does, and then runs the actors until
  /// they are idle, so that a probe already holds everything they sent it.
  pub(crate) fn elapse_and_run(&self, kit: &ActorTestKit, amount: Duration) {
    self.elapse(kit, amount);
    Self::run_until_idle(kit);
  }

  /// Runs the actors of `kit` until they are idle, with the clock standing
  /// still.
  pub(crate) fn run_until_idle(kit: &ActorTestKit) {
    kit.system().classic().downgrade().run_until_idle();
  }
}
