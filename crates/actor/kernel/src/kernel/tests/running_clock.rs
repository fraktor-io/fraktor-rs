// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! A clock that runs with real time.

extern crate std;

use core::time::Duration;
use std::time::Instant;

use crate::kernel::actor::setup::{ActorSystemSetup, ClockSetup};
use crate::kernel::sync::Arc;
use fraktor_actor_port::Clock;

/// Counts the time since its creation.
pub(crate) struct RunningClock(Instant);

impl RunningClock {
  /// Returns a setup with nothing but this clock. A system on a boundary without
  /// a clock starts with it, and starts no thread for its scheduler.
  pub(crate) fn setup() -> ActorSystemSetup {
    ActorSystemSetup::empty().with_setup(ClockSetup::new(Arc::new(Self(Instant::now()))))
  }
}

impl Clock for RunningClock {
  fn monotonic(&self) -> Duration {
    self.0.elapsed()
  }
}
