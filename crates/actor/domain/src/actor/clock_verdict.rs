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

//! Whether an actor system may start with the clocks it is given.

#[cfg(test)]
#[path = "clock_verdict_test.rs"]
mod tests;

/// Whether an actor system may start with the clocks it is given.
///
/// No system of Pekko is without a clock: its scheduler reads `System.nanoTime`
/// or the override of a subclass (`LightArrayRevolverScheduler.scala:103, 218`).
/// A platform of the port may have none, so the start asks.
#[derive(Clone, Copy)]
#[cfg_attr(test, derive(PartialEq, Eq, Debug))]
pub enum ClockVerdict {
  /// A clock is there, so the system starts.
  Accept,
  /// No clock is there, so the system does not start.
  Refuse,
}

impl ClockVerdict {
  /// Decides from the presence of each source of a clock: the boundary, a
  /// `ClockSetup`, and a `SchedulerSetup`, whose scheduler goes by its own clock.
  ///
  /// Mirrors `clockVerdict` in
  /// `crates/actor/kernel/specs/impl/system_clock_requirement_impl.qnt`.
  #[must_use]
  pub const fn decide(has_boundary_clock: bool, has_clock_setup: bool, has_scheduler_setup: bool) -> Self {
    if has_boundary_clock || has_clock_setup || has_scheduler_setup {
      Self::Accept
    } else {
      Self::Refuse
    }
  }
}
