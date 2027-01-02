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

//! How often the clock of an actor system is updated.
//!
//! Ported from Pekko `actor/src/main/scala/org/apache/pekko/util/Clock.scala`,
//! which reads the setting. Its default is in `actor/src/main/resources/reference.conf`.

use core::time::Duration;

use crate::kernel::actor::setup::Setup;

/// How often the clock of an actor system is updated.
///
/// Set this in the setup of a system to replace the default of 1 second. An interval of zero
/// makes the clock read the real time at every call, which may be slow when there are many.
/// The interval counts in whole milliseconds, so less than one is the same as zero.
///
/// Mirrors `pekko.scheduled-clock-interval` (`reference.conf:978-980`).
#[derive(Clone, Copy, Debug)]
pub struct ScheduledClockInterval(Duration);

impl ScheduledClockInterval {
  /// Sets the time from one update to the next.
  #[must_use]
  pub const fn new(interval: Duration) -> Self {
    Self(interval)
  }

  /// Returns `pekko.scheduled-clock-interval`.
  #[must_use]
  pub const fn duration(self) -> Duration {
    self.0
  }
}

impl Default for ScheduledClockInterval {
  fn default() -> Self {
    Self(Duration::from_secs(1))
  }
}

impl Setup for ScheduledClockInterval {}
