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

//! A clock backed by the clock of a tokio runtime.

use core::time::Duration;

use fraktor_actor_port::Clock;
use tokio::runtime::Handle;
use tokio::time::Instant;

#[cfg(test)]
#[path = "tokio_clock_test.rs"]
mod tests;

/// Reports monotonic time from the clock of one tokio runtime.
///
/// The clock enters the runtime to read it, so every thread reads the same
/// clock: a thread outside the runtime too, such as the caller that drives the
/// system. While a test has paused that runtime's clock, the time moves only
/// as the test advances it. The epoch is the instant the clock is created; the
/// port only compares elapsed durations.
///
/// Use it as the system's clock only, never for the deadline of a wait
/// (design §2.3).
pub struct TokioClock {
  handle: Handle,
  epoch: Instant,
}

impl TokioClock {
  /// Creates a clock of the runtime `handle` names, whose epoch is now.
  pub fn new(handle: &Handle) -> Self {
    let _entered = handle.enter();
    Self { handle: handle.clone(), epoch: Instant::now() }
  }
}

impl Clock for TokioClock {
  fn monotonic(&self) -> Duration {
    let _entered = self.handle.enter();
    self.epoch.elapsed()
  }
}
