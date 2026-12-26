// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Sliding-window restart counter (`RestartCounter.scala:32-61`).

use core::time::Duration;

use fraktor_remote_kernel_domain::RestartWindow;
use fraktor_remote_port::RemoteClockPort;

/// Counts restarts within a sliding timeout window (`RestartCounter.scala:32-61`).
///
/// Delegates the pure `(max, timeout, count, deadline, now) -> (count', deadline', allowed)`
/// transition to [`RestartWindow`] and reads monotonic timestamps from `clock`.
#[derive(Debug, Clone)]
pub struct RestartCounter<C: RemoteClockPort> {
  window: RestartWindow,
  clock: C,
}

impl<C: RemoteClockPort> RestartCounter<C> {
  /// Constructs a `RestartCounter` with `max_restarts`, `restart_timeout`, and monotonic `clock`
  /// (`RestartCounter.scala:32-35`).
  #[must_use]
  pub fn new(max_restarts: i32, restart_timeout: Duration, clock: C) -> Self {
    let timeout_nanos = u64::try_from(restart_timeout.as_nanos()).unwrap_or(u64::MAX);
    let now_nanos = clock.now_nanos();
    let window = RestartWindow::new(max_restarts, timeout_nanos, now_nanos);
    Self { window, clock }
  }

  /// Current number of restarts recorded in the active window (`RestartCounter.scala:40`). It wraps
  /// from `i32::MAX` to `i32::MIN`, as an `Int` does.
  #[must_use]
  pub const fn count(&self) -> i32 {
    self.window.count()
  }

  /// Increments the restart counter, or resets it to `1` and starts a new timeout window if the
  /// deadline has elapsed (`RestartCounter.scala:48-61`).
  ///
  /// Returns `true` if the number of restarts including this one is less than or equal to
  /// `max_restarts`.
  pub fn restart(&mut self) -> bool {
    let now_nanos = self.clock.now_nanos();
    let (next, allowed) = self.window.record_restart(now_nanos);
    self.window = next;
    allowed
  }
}
