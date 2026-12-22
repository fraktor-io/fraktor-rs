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

//! Deadline of the backpressure timeout (`Timers.scala:131-163`).

/// The deadline by which downstream must signal demand again after a push.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BackpressureDeadline {
  next_deadline: i64,
  waiting_demand: bool,
}

impl BackpressureDeadline {
  /// Starts waiting for demand, `timeout_nanos` after `now` (`preStart`).
  #[must_use]
  pub const fn start(now: i64, timeout_nanos: i64) -> Self {
    Self { next_deadline: now.wrapping_add(timeout_nanos), waiting_demand: true }
  }

  /// Records a push: the stage waits for demand until `timeout_nanos` after `now` (`onPush`).
  #[must_use]
  pub const fn on_push(self, now: i64, timeout_nanos: i64) -> Self {
    Self::start(now, timeout_nanos)
  }

  /// Records downstream demand (`onPull`).
  #[must_use]
  pub const fn on_pull(self) -> Self {
    Self { next_deadline: self.next_deadline, waiting_demand: false }
  }

  /// Returns whether the stage still waits for demand past the deadline at `now`.
  #[must_use]
  pub const fn is_expired(self, now: i64) -> bool {
    self.waiting_demand && self.next_deadline.wrapping_sub(now) < 0
  }

  /// Returns whether the stage waits for demand.
  #[must_use]
  pub const fn is_waiting_demand(self) -> bool {
    self.waiting_demand
  }
}
