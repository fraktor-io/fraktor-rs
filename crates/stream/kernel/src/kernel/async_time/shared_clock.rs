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

//! Monotonic clock shared by the timers and token buckets of one stream (`System.nanoTime`).

use core::time::Duration;

use fraktor_actor_port::Clock;

use crate::kernel::sync::Arc;

/// A cloneable handle on the [`Clock`] that the timed stages of one stream read.
///
/// Pekko reads `System.nanoTime` directly. The kernel cannot reach the platform clock, so
/// the materializer side hands one clock to every timed stage and to the
/// [`StageTimerRegistry`](super::StageTimerRegistry) that fires their timers; a test hands
/// a clock it advances by hand.
#[derive(Clone)]
pub struct SharedClock {
  inner: Arc<dyn Clock>,
}

impl SharedClock {
  /// Wraps `clock`.
  #[must_use]
  pub fn new(clock: Arc<dyn Clock>) -> Self {
    Self { inner: clock }
  }

  /// Returns the current time as the low 64 bits of the nanosecond count, compared
  /// with wrapping arithmetic like Pekko's `Long` nanos.
  #[must_use]
  pub fn now_nanos(&self) -> i64 {
    self.inner.monotonic().as_nanos() as i64
  }

  /// Converts `duration` to nanoseconds, saturating at `i64::MAX`.
  #[must_use]
  pub fn nanos_of(duration: Duration) -> i64 {
    i64::try_from(duration.as_nanos()).unwrap_or(i64::MAX)
  }
}

impl Clock for SharedClock {
  fn monotonic(&self) -> Duration {
    self.inner.monotonic()
  }
}
