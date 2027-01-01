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

//! A clock that reads the real time at every call.

#[cfg(test)]
#[path = "nano_clock_test.rs"]
mod tests;

use core::time::Duration;

use fraktor_actor_port::Clock as RealTime;

use super::{to_nanos, Clock};
use crate::kernel::sync::Arc;

/// A clock that reads the real time at every call.
///
/// Mirrors `org.apache.pekko.util.NanoClock` (`Clock.scala:64-68`). The real time is that of
/// the clock port in place of `System.nanoTime`.
pub(crate) struct NanoClock {
  real_time: Arc<dyn RealTime>,
}

impl NanoClock {
  /// Makes a clock that shows the time of `real_time`.
  pub(crate) fn new(real_time: Arc<dyn RealTime>) -> Self {
    Self { real_time }
  }
}

impl Clock for NanoClock {
  /// Returns the real time, or its low 64 bits when it is further away.
  fn current_time(&self) -> i64 {
    self.real_time.monotonic().as_nanos() as i64
  }

  fn earlier_time(&self, duration: Duration) -> i64 {
    self.current_time().wrapping_sub(to_nanos(duration))
  }
}
