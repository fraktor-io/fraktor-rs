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

//! A system driven on a Tokio runtime.

use std::sync::Arc;

#[cfg(doc)]
use fraktor_actor_adaptor_tokio::dispatcher::TokioDispatcherExecutorFactory;
use fraktor_actor_adaptor_tokio::{TokioClock, TokioSignal, TokioSpawner};
use fraktor_actor_kernel::kernel::actor::actor_system::{termination::TerminationFuture, ActorSystem, DriveControl};
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use fraktor_actor_kernel::kernel::actor::Terminated;
use fraktor_actor_kernel::kernel::dispatch::DispatcherPrerequisites;
use fraktor_actor_port::TaskSpawner;
use tokio::runtime::Handle;
use tokio::task::{JoinError, JoinHandle};

use super::std_dispatcher_prerequisites::std_dispatcher_prerequisites;
use super::tokio_boundary::TokioBoundary;

type SystemTaskResult = Result<Terminated, JoinError>;

/// Owns the task driving a system on Tokio.
pub struct SpawnedActorSystem {
  control: Arc<DriveControl<TokioSignal>>,
  terminated: TerminationFuture,
  task: JoinHandle<SystemTaskResult>,
}

impl SpawnedActorSystem {
  /// Returns a handle that completes when the system terminates.
  pub fn when_terminated(&self) -> TerminationFuture {
    self.terminated.clone()
  }

  /// Requests termination and waits for the driver to finish on its runtime.
  ///
  /// After a failure of the root guardian the system never terminates, as in
  /// Pekko. The driver and this wait then go on for as long as the runtime runs,
  /// so give the wait a limit, such as `tokio::time::timeout`.
  ///
  /// # Errors
  ///
  /// Returns a join error if the runtime cancelled the driver or it panicked.
  pub async fn shutdown(mut self) -> Result<Terminated, JoinError> {
    self.control.request_shutdown();
    (&mut self.task).await?
  }
}

impl Drop for SpawnedActorSystem {
  fn drop(&mut self) {
    self.control.request_shutdown();
  }
}

/// Creates a system, runs `initialize` on it, then starts its driver on
/// `handle`. Initialization can return actor references for use after the
/// driver takes ownership. `handle` must have a timer enabled.
///
/// The default dispatcher runs its actors on a [`TokioDispatcherExecutorFactory`]
/// of `handle`. Different actors then run at the same time, as on Pekko's default
/// dispatcher (`reference.conf:388-400, 476-486`). The settings that `setup` gives
/// the dispatcher, such as its throughput, apply, and an executor that `setup`
/// registers for it goes ahead. The dispatchers that fall back to the default one
/// run in the same way, each with workers of its own.
///
/// On a runtime with several workers, the actors run on these workers, and one
/// that blocks takes only its own worker away. On a runtime with one worker, such
/// an actor would stop everything else. There the dispatcher has threads of its
/// own, as many as Pekko's, that have entered the runtime. So an actor can use
/// Tokio, for example `tokio::spawn`, on both.
///
/// When the runtime ends before the system, one thread of the dispatcher goes on
/// with the messages that the actors have, so they still stop.
///
/// Threads of the system, and none of `handle`, run the internal dispatcher
/// from the start, also when `setup` holds no [`DispatcherPrerequisites`]. So
/// the library extensions may block for a system actor while they are created,
/// as `SystemMaterializer` does (`SystemMaterializer.scala:106-113`), even when
/// the caller occupies the only worker of the runtime.
///
/// The guardians run on those threads while `initialize` runs, and the actors of
/// the default dispatcher may run then, too. An actor that it creates may not
/// have started yet when it returns, even after [`ActorSystem::run_until_idle`],
/// because its guardian attaches it.
///
/// # Panics
///
/// Propagates the startup errors of [`ActorSystem::with_setup`] as panics.
pub fn spawn_system<T>(
  handle: &Handle,
  name: &str,
  setup: ActorSystemSetup,
  initialize: impl FnOnce(&mut ActorSystem) -> T,
) -> (SpawnedActorSystem, T) {
  let boundary = Arc::new(TokioBoundary::new(handle));
  let control = Arc::new(DriveControl::new(boundary.signal()));
  let setup = if setup.get::<ClockSetup>().is_none() {
    setup.with_setup(ClockSetup::new(Arc::new(TokioClock::new(handle))))
  } else {
    setup
  };
  let setup = if setup.get::<DispatcherPrerequisites>().is_none() {
    setup.with_setup(std_dispatcher_prerequisites())
  } else {
    setup
  };
  let mut system = ActorSystem::with_setup(name, boundary, setup);
  let initialized = initialize(&mut system);
  let terminated = system.when_terminated();
  let tasks = TokioSpawner::new(handle);
  let task = tasks.spawn(system.drive_async(Arc::clone(&control), tasks.clone()));
  (SpawnedActorSystem { control, terminated, task }, initialized)
}
