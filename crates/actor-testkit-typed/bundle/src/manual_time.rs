// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Manual time control for asynchronous typed actor tests.

use std::{any::Any, fmt::Debug, sync::Arc, thread, time::Duration};

use fraktor_actor_kernel::kernel::actor::{
  actor_system::WeakActorSystem,
  scheduler::Scheduler as ClassicScheduler,
  setup::{ActorSystemSetup, SchedulerSetup},
};
use fraktor_actor_typed_kernel::actor_system::ActorSystem;
use fraktor_testkit::manual_scheduler::ManualScheduler;

use crate::test_probe::TestProbe;

#[cfg(test)]
#[path = "manual_time_test.rs"]
mod tests;

/// How long the dispatchers of a system that runs itself get before the clock moves
/// (`ExplicitlyTriggeredScheduler.scala:72`).
const DISPATCHERS_CLEAR: Duration = Duration::from_millis(100);

/// Controls the scheduler of a typed actor system manually in asynchronous tests.
///
/// Mirrors `org.apache.pekko.actor.testkit.typed.scaladsl.ManualTime`. Configure
/// the [`ActorSystem`] or [`ActorTestKit`](crate::actor_test_kit::ActorTestKit)
/// with [`ManualTime::config`], then obtain the controller via
/// [`ManualTime::from_system`].
#[derive(Clone)]
pub struct ManualTime {
  scheduler: ManualScheduler,
  system: WeakActorSystem,
}

impl ManualTime {
  /// Returns the [`ActorSystemSetup`] that installs [`ManualScheduler`] as the
  /// system's scheduler.
  ///
  /// Mirrors `ManualTime.config`.
  pub fn config() -> ActorSystemSetup {
    ActorSystemSetup::empty()
      .with_setup(SchedulerSetup::new(|_, _, _| Arc::new(ManualScheduler::new()) as Arc<dyn ClassicScheduler>))
  }

  /// Obtains the [`ManualTime`] controller for `system`.
  ///
  /// Mirrors `ManualTime.apply()(system)`, which matches the system's
  /// scheduler against `ExplicitlyTriggeredScheduler` (`ManualTime.scala:44-57`).
  /// The controller holds the system weakly, so an actor may keep it without
  /// keeping its own system alive.
  ///
  /// # Panics
  ///
  /// Panics if `system` was not configured with [`ManualTime::config`].
  pub fn from_system<T: Send + 'static>(system: &ActorSystem<T>) -> Self {
    let classic = system.scheduler().to_classic();
    let Some(scheduler) = (classic.as_ref() as &dyn Any).downcast_ref::<ManualScheduler>() else {
      panic!(
        "ActorSystem not configured with explicitly triggered scheduler, \
         make sure to include ManualTime::config() when setting up the test"
      );
    };
    Self { scheduler: scheduler.clone(), system: system.classic().downgrade() }
  }

  /// Advances the manual clock by `amount`, executing all due scheduled tasks
  /// on the calling thread before returning.
  ///
  /// Mirrors `ManualTime.timePasses`: no dilation factor is applied to `amount`.
  /// Pekko first sleeps so the dispatchers can clear
  /// (`ExplicitlyTriggeredScheduler.scala:69-72`), and so does this for a system
  /// that runs itself. Another system is driven by its caller, so this first
  /// drives up to 1024 messages to let actors register timers during startup. A
  /// busy mailbox can still have work pending when the clock moves. An actor may
  /// call this from its own message handler.
  ///
  /// # Panics
  ///
  /// Panics when the actor system has been dropped, or when called from a
  /// callback the manual scheduler is running.
  pub fn time_passes(&self, amount: Duration) {
    // A self-sending actor may need the timer itself to stop.
    for _ in 0..1024 {
      match self.system.run_one_checked() {
        | Ok(true) => {},
        | Ok(false) => break,
        | Err(_) => {
          thread::sleep(DISPATCHERS_CLEAR);
          break;
        },
      }
    }
    self.scheduler.time_passes(amount);
  }

  /// Advances the manual clock by `duration` and asserts that `probe` receives
  /// no messages during its configured `expect-no-message-default` window.
  ///
  /// Mirrors `ManualTime.expectNoMessageFor` (`ManualTime.scala:81-85`) for
  /// one probe: the probe waits after the clock moves, so a message that the
  /// advance makes and that is delivered later is still detected.
  ///
  /// # Panics
  ///
  /// Panics if `probe` receives any message, and as
  /// [`time_passes`](Self::time_passes) does.
  pub fn expect_no_message_for<M: Send + Debug + 'static>(&self, duration: Duration, probe: &TestProbe<M>) {
    self.time_passes(duration);
    probe.expect_no_message();
  }
}
