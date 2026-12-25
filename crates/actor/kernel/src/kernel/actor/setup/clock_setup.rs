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

//! Programmatic clock setup for an [`ActorSystem`](crate::kernel::actor::actor_system::ActorSystem).

use core::fmt;

use fraktor_actor_port::Clock;

use super::Setup;
use crate::kernel::sync::Arc;

/// Fixes the monotonic [`Clock`] of an actor system at creation (#2504).
///
/// Mirrors Apache Pekko's fixed scheduler clock
/// (`actor/LightArrayRevolverScheduler.scala:99-103, 218`): the clock is chosen
/// when the system is built and never replaced while the system runs.
///
/// When present in [`ActorSystemSetup`](super::ActorSystemSetup), the system's
/// scheduler wheel, receive timeouts, FSM timers, scatter-gather timeouts,
/// restart windows, and dead-letter listener all read this clock from startup.
/// When absent, the system reads the monotonic clock of its shard boundary.
///
/// If [`SchedulerSetup`](super::SchedulerSetup) also supplies a pre-constructed
/// [`LightArrayRevolverScheduler`](crate::kernel::actor::scheduler::LightArrayRevolverScheduler),
/// that wheel's fixed clock takes precedence for both the scheduler and
/// executor timers so they never observe mismatched clocks.
#[derive(Clone)]
pub struct ClockSetup {
  clock: Arc<dyn Clock>,
}

impl ClockSetup {
  /// Creates a setup that fixes `clock` as the system's monotonic clock.
  #[must_use]
  pub fn new(clock: Arc<dyn Clock>) -> Self {
    Self { clock }
  }

  /// Returns the configured monotonic clock.
  #[must_use]
  pub fn clock(&self) -> Arc<dyn Clock> {
    Arc::clone(&self.clock)
  }
}

impl fmt::Debug for ClockSetup {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("ClockSetup").finish_non_exhaustive()
  }
}

impl Setup for ClockSetup {}
