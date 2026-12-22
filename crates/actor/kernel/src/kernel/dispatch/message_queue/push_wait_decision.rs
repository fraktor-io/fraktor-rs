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

//! Pure step judgment for a sender waiting on a full bounded queue.

use core::time::Duration;

use crate::kernel::actor::dispatch_settings::PushTimeout;

/// Outcome of one wait check in [`BlockingBoundedQueue::wait_for_room`](super::BlockingBoundedQueue).
///
/// Mirrors `LinkedBlockingQueue.offer(handle, timeout)` and `put(handle)` as
/// split across the mailbox gate: room is checked before timeout, a zero
/// capacity or non-waiting host gives up immediately, a finite timeout clamps
/// each sleep to `max_sleep`, and an infinite timeout sleeps in `max_sleep`
/// chunks until woken by dequeue or mailbox close.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum PushWaitDecision {
  /// The queue has room now; return to the mailbox gate and offer again.
  RetryNow,
  /// Sleep for at most this duration on a host wait signal, then retry at the gate.
  Sleep(Duration),
  /// Stop waiting and hand the envelope back for dead-letter delivery.
  GiveUp,
}

impl PushWaitDecision {
  /// Pure decision for one wait step outside the mailbox gate.
  #[must_use]
  pub(crate) const fn decide(
    capacity: usize,
    has_room: bool,
    timeout: PushTimeout,
    spent: Duration,
    host_can_wait: bool,
    max_sleep: Duration,
  ) -> Self {
    if capacity == 0 {
      return Self::GiveUp;
    }
    if has_room {
      return Self::RetryNow;
    }
    match timeout {
      | PushTimeout::Immediate => Self::GiveUp,
      | PushTimeout::Finite(limit) => {
        if spent.as_nanos() >= limit.as_nanos() || !host_can_wait {
          Self::GiveUp
        } else {
          let left = limit.saturating_sub(spent);
          let sleep = if left.as_nanos() <= max_sleep.as_nanos() { left } else { max_sleep };
          Self::Sleep(sleep)
        }
      },
      | PushTimeout::Infinite => {
        if !host_can_wait {
          Self::GiveUp
        } else {
          Self::Sleep(max_sleep)
        }
      },
    }
  }
}
