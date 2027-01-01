// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Which clock the users of an actor system share.
//!
//! Ported from Pekko `actor/src/main/scala/org/apache/pekko/util/Clock.scala`.

#[cfg(test)]
#[path = "clock_choice_test.rs"]
mod tests;

/// The clock that `pekko.scheduled-clock-interval` asks for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ClockChoice {
  /// The clock reads the real time at every call.
  Nano,
  /// A scheduler updates the clock.
  Scheduled {
    /// The nanoseconds from one update to the next, a whole number of milliseconds.
    update_nanos: u128,
  },
}

impl ClockChoice {
  /// The setting is read in this unit.
  const NANOS_PER_MILLI: u128 = 1_000_000;

  /// Chooses by the nanoseconds of the setting.
  ///
  /// Mirrors `Clock.createExtension` (`Clock.scala:45-48`). The setting is read in whole
  /// milliseconds, so less than one counts as zero, which chooses the real time.
  #[must_use]
  pub const fn decide(interval_nanos: u128) -> Self {
    let update_nanos = interval_nanos - interval_nanos % Self::NANOS_PER_MILLI;
    if update_nanos > 0 {
      Self::Scheduled { update_nanos }
    } else {
      Self::Nano
    }
  }
}
