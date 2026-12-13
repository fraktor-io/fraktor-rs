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

//! Standard-library backed implementations.
//!
//! The implementations of the ports live in `fraktor-actor-adaptor-std`,
//! which knows nothing of the kernel; this module holds the parts that need
//! the kernel's types (#931 S6b, #946).

#[cfg(feature = "tokio")]
use std::sync::Arc;

#[cfg(feature = "tokio")]
use fraktor_actor_adaptor_tokio::{TokioClock, TokioSignal, TokioSpawner};
#[cfg(feature = "tokio")]
use fraktor_actor_kernel::kernel::actor::actor_system::{
  ActorSystem, DriveControl, TerminationFailure, TerminationFuture,
};
#[cfg(feature = "tokio")]
use fraktor_actor_kernel::kernel::actor::setup::ActorSystemSetup;
#[cfg(feature = "tokio")]
use fraktor_actor_kernel::kernel::actor::Terminated;
#[cfg(feature = "tokio")]
use fraktor_actor_port::TaskSpawner;
#[cfg(feature = "tokio")]
use tokio::runtime::Handle;
#[cfg(feature = "tokio")]
use tokio::task::{JoinError, JoinHandle};

mod channel_boundary;
mod std_dispatcher_prerequisites;
#[cfg(feature = "tokio")]
mod tokio_boundary;
#[cfg(feature = "tracing")]
mod tracing_callsites;
#[cfg(feature = "tracing")]
mod tracing_logger;
mod wait_driver;

pub use channel_boundary::ChannelBoundary;
pub use std_dispatcher_prerequisites::std_dispatcher_prerequisites;
#[cfg(feature = "tracing")]
pub use tracing_logger::TracingLogger;
pub use wait_driver::attach_wait_driver;

#[cfg(feature = "tokio")]
type SystemTaskResult = Result<Result<Terminated, TerminationFailure>, JoinError>;

/// Owns the task driving a system on Tokio.
#[cfg(feature = "tokio")]
pub struct SpawnedActorSystem {
  control: Arc<DriveControl<TokioSignal>>,
  terminated: TerminationFuture,
  task: JoinHandle<SystemTaskResult>,
}

#[cfg(feature = "tokio")]
impl SpawnedActorSystem {
  /// Returns a handle that completes when the system terminates.
  pub fn when_terminated(&self) -> TerminationFuture {
    self.terminated.clone()
  }

  /// Requests termination and waits for the driver to finish on its runtime.
  ///
  /// # Errors
  ///
  /// Returns a join error if the runtime cancelled the driver or it panicked.
  /// A reported root guardian failure is the inner termination result.
  pub async fn shutdown(mut self) -> Result<Result<Terminated, TerminationFailure>, JoinError> {
    self.control.request_shutdown();
    (&mut self.task).await?
  }
}

#[cfg(feature = "tokio")]
impl Drop for SpawnedActorSystem {
  fn drop(&mut self) {
    self.control.request_shutdown();
  }
}

/// Creates a system, runs `initialize` with sole access to it, then starts
/// its driver on `handle`. Initialization can return actor references for
/// use after the driver takes ownership. `handle` must have a timer enabled.
///
/// # Panics
///
/// Propagates the startup errors of [`ActorSystem::with_setup`] as panics.
#[cfg(feature = "tokio")]
pub fn spawn_system<T>(
  handle: &Handle,
  name: &str,
  setup: ActorSystemSetup,
  initialize: impl FnOnce(&mut ActorSystem) -> T,
) -> (SpawnedActorSystem, T) {
  let boundary = Arc::new(tokio_boundary::TokioBoundary::new());
  let control = Arc::new(DriveControl::new(boundary.signal()));
  let mut system = ActorSystem::with_setup(name, boundary, setup);
  system.set_clock(Arc::new(TokioClock::new(handle)));
  let initialized = initialize(&mut system);
  let terminated = system.when_terminated();
  let tasks = TokioSpawner::new(handle);
  let task = tasks.spawn(system.drive_async(Arc::clone(&control), tasks.clone()));
  (SpawnedActorSystem { control, terminated, task }, initialized)
}
