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

//! The facts an actor system reads from its platform when it starts.

use alloc::boxed::Box;
use alloc::string::String;
use core::time::Duration;

use crate::kernel::actor::logging::LogPublisher;
use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::dispatch::thread_pool_builder::MonitorableThreadFactory;
use crate::kernel::dispatch::DispatcherPrerequisites;
use crate::kernel::event::EventStreamBus;
use crate::kernel::executor::ShardBoundary;
use crate::kernel::runtime_setup::ManualRuntimeRequired;
use crate::kernel::sync::{Arc, Weak};
use fraktor_actor_domain::actor_system::{SchedulerThreadDecision, SchedulerThreadInput};
use fraktor_actor_port::shutdown_hook::ShutdownHooks;
use fraktor_actor_port::supervision::FailureCatcher;
use fraktor_actor_port::thread::{ThreadFactory, ThreadSpawner};
use fraktor_actor_port::ProcessExit;
use portable_atomic::AtomicU8;

/// What an actor system takes from its shard boundary when it starts: the
/// monotonic time it started at, the factory of its threads, the process
/// shutdown hook registry, and the process-exit port.
///
/// Mirrors the `startTime` and `threadFactory` that Pekko's
/// `ActorSystemImpl` fixes when it is created (`ActorSystem.scala:571`,
/// `926-927`). The port has no wall clock, so the start is a reading of the
/// boundary's monotonic time. Coordinated shutdown reads the hook registry
/// and the process-exit port in place of Pekko's `Runtime` shutdown hooks
/// and `System.exit` (`CoordinatedShutdown.scala:238-296`).
#[derive(Clone)]
pub(crate) struct SystemPlatform {
  system_name: String,
  started_at: Option<Duration>,
  thread_factory: MonitorableThreadFactory,
  /// What starts a thread that the factory of the system does not make.
  thread_spawner: Option<Arc<dyn ThreadSpawner>>,
  shutdown_hooks: Option<Arc<dyn ShutdownHooks>>,
  process_exit: Option<Arc<dyn ProcessExit>>,
  /// Whether the runtime of the system leaves nothing for a caller to drive.
  runs_itself: bool,
  /// Whether only the caller moves the schedulers of the system.
  caller_keeps_time: bool,
}

impl SystemPlatform {
  /// Reads the start time, what starts threads, the shutdown hook registry, and
  /// the process-exit port of the system named `name` from `boundary`. The
  /// factory of the system's threads and the shutdown hooks it registers have
  /// its name.
  pub(crate) fn read(boundary: &Weak<dyn ShardBoundary>, name: &str) -> Self {
    let boundary = boundary.upgrade();
    let threads = boundary.as_ref().and_then(|boundary| boundary.thread_spawner());
    Self {
      system_name: String::from(name),
      started_at: boundary.as_ref().and_then(|boundary| boundary.monotonic_time()),
      thread_spawner: threads.clone(),
      thread_factory: MonitorableThreadFactory::new(name, threads),
      shutdown_hooks: boundary.as_ref().and_then(|boundary| boundary.shutdown_hooks()),
      process_exit: boundary.and_then(|boundary| boundary.process_exit()),
      runs_itself: false,
      caller_keeps_time: false,
    }
  }

  /// Notes whether the runtime of the system leaves nothing for a caller to drive.
  pub(crate) fn with_runs_itself(mut self, runs_itself: bool) -> Self {
    self.runs_itself = runs_itself;
    self
  }

  /// Notes whether only the caller moves the schedulers of the system, so that neither
  /// its own one nor one of an extension gets a thread.
  pub(crate) fn with_caller_keeps_time(mut self, caller_keeps_time: bool) -> Self {
    self.caller_keeps_time = caller_keeps_time;
    self
  }

  /// Decides whether a scheduler of the system, whose setup is `setup`, has a thread.
  ///
  /// The one of the system and the dedicated one of an extension go by the same rule,
  /// as `Cluster.scheduler` makes its own like the one of the system
  /// (`Cluster.scala:168-187`).
  pub(crate) fn scheduler_thread(&self, setup: &ActorSystemSetup) -> SchedulerThreadDecision {
    SchedulerThreadDecision::decide(SchedulerThreadInput {
      platform_has_threads: self.thread_factory.has_threads(),
      caller_keeps_time: self.caller_keeps_time,
      has_signals: setup.get::<DispatcherPrerequisites>().is_some(),
      has_custom_clock: setup.get::<ClockSetup>().is_some(),
      platform_has_clock: self.has_clock(),
    })
  }

  /// Returns whether the runtime of the system leaves nothing for a caller to drive.
  pub(crate) fn runs_itself(&self) -> bool {
    self.runs_itself
  }

  /// Refuses a caller that drives a system whose threads run it.
  ///
  /// # Errors
  ///
  /// Returns [`ManualRuntimeRequired`] when the system runs itself.
  pub(crate) fn require_caller_drives(&self) -> Result<(), ManualRuntimeRequired> {
    if self.runs_itself {
      return Err(ManualRuntimeRequired::new(self.system_name.clone()));
    }
    Ok(())
  }

  /// Refuses as [`require_caller_drives`](Self::require_caller_drives) does. A silent
  /// return would let a test go on before the work has run.
  ///
  /// # Panics
  ///
  /// Panics when the system runs itself.
  #[track_caller]
  pub(crate) fn assert_caller_drives(&self) {
    if let Err(refusal) = self.require_caller_drives() {
      panic!("{refusal}");
    }
  }

  /// Attaches the system's uncaught failure handler to the platform's thread
  /// factory.
  pub(crate) fn with_uncaught_handler(
    mut self,
    catcher: Arc<dyn FailureCatcher>,
    bus: EventStreamBus,
    log_level: Arc<AtomicU8>,
    log: LogPublisher,
  ) -> Self {
    self.thread_factory = self.thread_factory.with_uncaught_handler(catcher, bus, log_level, log);
    self
  }

  /// Returns the whole seconds from the start to `now`, or 0 when either
  /// time is unknown.
  pub(crate) fn uptime(&self, now: Option<Duration>) -> u64 {
    match (self.started_at, now) {
      | (Some(started_at), Some(now)) => now.saturating_sub(started_at).as_secs(),
      | _ => 0,
    }
  }

  /// Returns the factory of the system's threads.
  pub(crate) fn thread_factory(&self) -> &MonitorableThreadFactory {
    &self.thread_factory
  }

  /// Returns the factory of the system's threads as users see it.
  pub(crate) fn shared_thread_factory(&self) -> Arc<dyn ThreadFactory> {
    Arc::from(Box::new(self.thread_factory.clone()) as Box<dyn ThreadFactory>)
  }

  /// Returns what starts a thread of the platform, when it has threads.
  pub(crate) fn thread_spawner(&self) -> Option<Arc<dyn ThreadSpawner>> {
    self.thread_spawner.clone()
  }

  /// Returns the process-exit port of the system's platform, when available.
  pub(crate) fn process_exit(&self) -> Option<Arc<dyn ProcessExit>> {
    self.process_exit.clone()
  }

  /// Returns whether the platform supplies a monotonic clock.
  pub(crate) fn has_clock(&self) -> bool {
    self.started_at.is_some()
  }

  /// Returns the name of the system the platform was read for.
  pub(crate) fn system_name(&self) -> &str {
    &self.system_name
  }

  /// Returns the process shutdown hook registry, when its platform supplies one.
  pub(crate) fn shutdown_hooks(&self) -> Option<Arc<dyn ShutdownHooks>> {
    self.shutdown_hooks.clone()
  }
}
