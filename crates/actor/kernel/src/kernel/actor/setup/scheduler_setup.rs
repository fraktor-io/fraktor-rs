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

//! Custom scheduler setup for an actor system.

use alloc::boxed::Box;
use core::fmt;

use fraktor_actor_port::thread::ThreadFactory;

use crate::kernel::actor::actor_system::configuration::Settings;
use crate::kernel::actor::logging::LogPublisher;
use crate::kernel::actor::scheduler::Scheduler;
use crate::kernel::actor::setup::Setup;
use crate::kernel::sync::Arc;

#[cfg(test)]
#[path = "scheduler_setup_test.rs"]
mod tests;

type SchedulerFactory = dyn Fn(&Settings, LogPublisher, Arc<dyn ThreadFactory>) -> Arc<dyn Scheduler> + Send + Sync;

/// Installs a custom [`Scheduler`] implementation in an actor system.
///
/// Mirrors Pekko's `pekko.scheduler.implementation` setting without HOCON:
/// each system started with this setup calls the factory once with the
/// system's [`Settings`], the system's log, and a copy of the system's thread
/// factory named `<system>-scheduler`, as `ActorSystemImpl.createScheduler`
/// instantiates the configured class per system (`ActorSystem.scala:1177-1185`).
/// `ActorSystem::scheduler`, actor contexts, timers, receive timeouts, and
/// internal executor and dispatcher deadlines then run on that scheduler.
/// The system has no other scheduler. So the
/// [`SchedulerSettings`](crate::kernel::actor::actor_system::configuration::SchedulerSettings),
/// which configure the default one, are not verified, and a delay has only the
/// limits that the supplied scheduler sets. The other parts of the system read the
/// clock of [`ClockSetup`](super::ClockSetup), or else that of the boundary.
/// When the factory returns a pre-constructed
/// [`LightArrayRevolverScheduler`](crate::kernel::actor::scheduler::LightArrayRevolverScheduler),
/// the wheel's fixed clock is shared with the executor and takes precedence
/// over [`ClockSetup`](super::ClockSetup) so scheduler tasks and executor
/// timers always read the same monotonic clock.
#[derive(Clone)]
pub struct SchedulerSetup {
  factory: Arc<SchedulerFactory>,
}

impl SchedulerSetup {
  /// Creates a setup whose `factory` builds the scheduler for each actor
  /// system started with it.
  pub fn new<F>(factory: F) -> Self
  where
    F: Fn(&Settings, LogPublisher, Arc<dyn ThreadFactory>) -> Arc<dyn Scheduler> + Send + Sync + 'static,
  {
    Self { factory: Arc::from(Box::new(factory) as Box<SchedulerFactory>) }
  }

  /// Instantiates a fresh scheduler from the configured factory.
  pub(crate) fn create_scheduler(
    &self,
    settings: &Settings,
    log: LogPublisher,
    thread_factory: Arc<dyn ThreadFactory>,
  ) -> Arc<dyn Scheduler> {
    (self.factory)(settings, log, thread_factory)
  }
}

impl fmt::Debug for SchedulerSetup {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("SchedulerSetup").finish_non_exhaustive()
  }
}

impl Setup for SchedulerSetup {}
