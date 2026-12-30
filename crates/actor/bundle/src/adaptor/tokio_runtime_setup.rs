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

//! The setup that runs a system on a Tokio runtime.

use std::sync::Arc;

use fraktor_actor_adaptor_tokio::TokioClock;
use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup, Setup};
use fraktor_actor_kernel::kernel::dispatch::DispatcherPrerequisites;
use fraktor_actor_kernel::kernel::runtime_setup::{PreparedBoundary, RuntimeSource};
use tokio::runtime::{Handle, TryCurrentError};

use super::std_dispatcher_prerequisites::std_dispatcher_prerequisites;
use super::tokio_boundary::TokioBoundary;

/// Runs an actor system on a Tokio runtime, which stands for the `ExecutionContext`
/// that Pekko's `ActorSystem` can be given (`reference.conf:388-400`).
///
/// Nobody drives the system. On a runtime with several workers, these workers run the
/// default dispatcher. On a runtime with one worker, threads of the dispatcher that have
/// entered the runtime do, so an actor that blocks stops nothing else. An actor can use
/// Tokio, for example `tokio::spawn`, on both. The internal dispatcher and the scheduler
/// have threads of their own.
///
/// So `run_until_idle` and `run_one` panic on such a system. Wait for what the actors do
/// instead, and for the end with `when_terminated`. Termination overtakes the messages that
/// wait in a mailbox, as in Pekko. A drop of the system terminates it and does not wait.
///
/// The setups of the application go ahead of what this one adds: a clock that reads the
/// time of the runtime, and [`std_dispatcher_prerequisites`].
///
/// One setup can start several systems.
#[derive(Clone, Debug)]
pub struct TokioRuntimeSetup {
  handle: Handle,
}

impl TokioRuntimeSetup {
  /// Runs the system on the runtime that the caller is in.
  ///
  /// # Panics
  ///
  /// Panics outside a Tokio runtime, as [`Handle::current`] does.
  /// [`try_current`](Self::try_current) returns the error instead.
  #[must_use]
  #[track_caller]
  pub fn current() -> Self {
    Self::new(Handle::current())
  }

  /// Runs the system on the runtime that the caller is in.
  ///
  /// # Errors
  ///
  /// Returns [`TryCurrentError`] outside a Tokio runtime.
  pub fn try_current() -> Result<Self, TryCurrentError> {
    Handle::try_current().map(Self::new)
  }

  /// Runs the system on the runtime of `handle`, from any thread.
  #[must_use]
  pub const fn new(handle: Handle) -> Self {
    Self { handle }
  }
}

impl RuntimeSource for TokioRuntimeSetup {
  fn prepare(&self, setup: ActorSystemSetup) -> Result<PreparedBoundary, ConfigurationError> {
    let setup = if setup.get::<ClockSetup>().is_none() {
      setup.with_setup(ClockSetup::new(Arc::new(TokioClock::new(&self.handle))))
    } else {
      setup
    };
    let setup = if setup.get::<DispatcherPrerequisites>().is_none() {
      setup.with_setup(std_dispatcher_prerequisites())
    } else {
      setup
    };
    Ok(PreparedBoundary::new(Arc::new(TokioBoundary::new(&self.handle)), setup).running_itself())
  }
}

impl Setup for TokioRuntimeSetup {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    Some(self)
  }
}
