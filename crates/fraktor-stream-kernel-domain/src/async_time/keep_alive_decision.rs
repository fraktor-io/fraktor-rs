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

//! Keep-alive injection on pull or timer (`Timers.scala:279-297`).

use super::IdleDeadline;

/// What the keep-alive operator does when downstream waits and no upstream element is
/// buffered (`emitInjectedElementOrReschedule`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeepAliveDecision {
  /// The deadline has passed: push the injected element and restart the deadline.
  Inject,
  /// The deadline is still ahead: schedule the timer for the remaining `nanos`.
  Reschedule {
    /// The time left until the deadline, in nanoseconds.
    nanos: i64,
  },
}

impl KeepAliveDecision {
  /// Decides at `now` against `deadline` (`diff = now - nextDeadline`).
  #[must_use]
  pub const fn decide(deadline: IdleDeadline, now: i64) -> Self {
    let diff = now.wrapping_sub(deadline.next_deadline());
    if diff < 0 {
      Self::Reschedule { nanos: deadline.next_deadline().wrapping_sub(now) }
    } else {
      Self::Inject
    }
  }
}
