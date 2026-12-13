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

//! The port of a wait condition of the lock of a bounded blocking queue.

use core::time::Duration;

use crate::condition_ticket::ConditionTicket;

/// A wait condition that belongs to the lock of a queue, Pekko's
/// `java.util.concurrent.locks.Condition` as `BoundedBlockingQueue` uses it
/// for `notEmpty` and `notFull`.
///
/// Java's `await` lets go of the lock and starts to wait in one step. A
/// kernel lock runs a closed section and cannot be let go of in the middle,
/// so the step is split in two. The owner of the queue calls
/// [`enroll`](Self::enroll) while it still holds the queue, then lets go,
/// then waits with the ticket. A signal that comes between the two steps
/// reaches the enrolled waiter, and its wait returns at once: no signal is
/// lost. [`signal`](Self::signal) and [`signal_all`](Self::signal_all) are
/// called while the owner holds the queue, as Java requires.
pub trait QueueCondition: Send + Sync {
  /// Puts the caller among the waiters of this condition and returns its
  /// ticket. The caller waits with it next, by [`await_signal`](Self::await_signal)
  /// or [`await_signal_for`](Self::await_signal_for).
  fn enroll(&self) -> ConditionTicket;

  /// Waits until a signal reaches `ticket` (Java's `Condition.await`).
  fn await_signal(&self, ticket: ConditionTicket);

  /// Waits until a signal reaches `ticket` or `timeout` has passed, and
  /// returns what is left of `timeout` (Java's `Condition.awaitNanos`).
  /// Zero means the time is up; a waiter that a signal reached may also get
  /// zero when the signal came as the time ran out.
  fn await_signal_for(&self, ticket: ConditionTicket, timeout: Duration) -> Duration;

  /// Wakes the waiter that enrolled first, if any waits (Java's `signal`).
  fn signal(&self);

  /// Wakes every enrolled waiter (Java's `signalAll`).
  fn signal_all(&self);
}
