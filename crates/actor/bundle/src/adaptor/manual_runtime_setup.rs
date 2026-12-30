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

//! The setup that runs a system in the calls of its caller.

use std::fmt;
use std::sync::Arc;

use fraktor_actor_kernel::kernel::actor::error::ConfigurationError;
use fraktor_actor_kernel::kernel::actor::setup::{ActorSystemSetup, ClockSetup, Setup};
use fraktor_actor_kernel::kernel::runtime_setup::{PreparedBoundary, RuntimeSource};
use fraktor_actor_port::Clock;

use super::channel_boundary::ChannelBoundary;

/// Runs an actor system in the calls of its caller, so that a test decides when the
/// actors work.
///
/// The caller drives the system with `run_until_idle` and `run_one`. The actors on the
/// default dispatcher run only there. The start of the system leaves no work behind.
/// Pekko has no such runtime: its dispatchers always have threads (`Dispatcher.scala:146`).
///
/// A set of setups keeps the runtime that is added last. So a test can take the setup of
/// the application and add `.and(ManualRuntimeSetup::new())`. Dispatchers that this
/// setup gives an executor keep it, and tasks for `ActorSystem::execution_context` run on
/// threads of their own, as in every system.
///
/// `DispatcherPrerequisites` of the application give the internal dispatcher threads as
/// well. The guardian then creates a top-level actor on such a thread, so the caller may
/// have to drive again before a new actor has received its messages.
///
/// One setup can start several systems.
#[derive(Clone, Default)]
pub struct ManualRuntimeSetup {
  clock: Option<Arc<dyn Clock>>,
}

impl ManualRuntimeSetup {
  /// Returns a setup whose system lives in real time. The scheduler has a thread of its
  /// own, and the caller delivers the messages that this thread sends.
  #[must_use]
  pub const fn new() -> Self {
    Self { clock: None }
  }

  /// Returns a setup whose system reads the time from `clock`, and whose default scheduler
  /// has no thread. A timer that is due runs in the next call that drives the system. So a
  /// clock that the test moves makes time deterministic.
  ///
  /// `clock` takes the place of a [`ClockSetup`] of the application.
  #[must_use]
  pub const fn with_clock(clock: Arc<dyn Clock>) -> Self {
    Self { clock: Some(clock) }
  }
}

impl RuntimeSource for ManualRuntimeSetup {
  fn prepare(&self, setup: ActorSystemSetup) -> Result<PreparedBoundary, ConfigurationError> {
    let boundary = Arc::new(ChannelBoundary::new());
    Ok(match &self.clock {
      | None => PreparedBoundary::new(boundary, setup),
      | Some(clock) => {
        PreparedBoundary::new(boundary, setup.with_setup(ClockSetup::new(Arc::clone(clock)))).without_scheduler_thread()
      },
    })
  }
}

impl Setup for ManualRuntimeSetup {
  fn runtime_source(&self) -> Option<&dyn RuntimeSource> {
    Some(self)
  }
}

impl fmt::Debug for ManualRuntimeSetup {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    formatter.debug_struct("ManualRuntimeSetup").field("has_clock", &self.clock.is_some()).finish()
  }
}
