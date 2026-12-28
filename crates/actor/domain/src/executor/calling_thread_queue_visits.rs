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

//! Pure rules by which a calling-thread mailbox forgets the queue of a departed
//! sending context (#2882).

/// The visits to the queue of one sending context: how many have not ended, and
/// the number of the latest one.
///
/// A visit lasts while its holder may put an envelope into the queue. Pekko forgets
/// the queue of a thread once the garbage collector has cleared its weak reference
/// (`testkit/src/main/scala/org/apache/pekko/testkit/CallingThreadDispatcher.scala:80-92`).
/// Here the execution host reports the end of the context, and the visits make sure
/// that nobody is about to use the queue.
///
/// Both counts stop at their largest value instead of wrapping, and a queue whose
/// count has stopped is never forgotten.
#[derive(Clone, Copy)]
pub struct CallingThreadQueueVisits {
  visitors: usize,
  last_visit: u64,
}

impl CallingThreadQueueVisits {
  /// A queue that nobody has visited.
  pub const NONE: Self = Self { visitors: 0, last_visit: 0 };

  /// The fewest registered queues at which a new one starts a sweep.
  pub const SWEEP_FROM: usize = 16;

  /// Numbers the visit after the visit `latest` of the same mailbox.
  #[must_use]
  pub const fn number_after(latest: u64) -> u64 {
    latest.saturating_add(1)
  }

  /// Counts the visit `number`.
  #[must_use]
  pub const fn enter(self, number: u64) -> Self {
    Self { visitors: self.visitors.saturating_add(1), last_visit: number }
  }

  /// Ends one visit. A count that has stopped at its largest value stays there,
  /// because it no longer tells how many visits are open.
  #[must_use]
  pub const fn leave(self) -> Self {
    if self.visitors == 0 || self.visitors == usize::MAX {
      self
    } else {
      Self { visitors: self.visitors - 1, last_visit: self.last_visit }
    }
  }

  /// Decides whether a sweep may take up the queue: its context has departed and
  /// no visit is open. `is_live` is the answer of `ExecutionHost::is_context_live`,
  /// and a host that cannot tell keeps every queue.
  #[must_use]
  pub const fn may_sweep(self, is_live: Option<bool>) -> bool {
    match is_live {
      | Some(false) => self.visitors == 0,
      | Some(true) | None => false,
    }
  }

  /// Decides whether a sweep forgets the queue that it took up as `noted`.
  /// `is_drained` says that neither the queue nor its overflow held a message
  /// after that. A visit since then keeps the queue, also when it has ended.
  #[must_use]
  pub const fn may_forget(self, noted: Self, is_live: Option<bool>, is_drained: bool) -> bool {
    self.may_sweep(is_live) && is_drained && self.last_visit == noted.last_visit && noted.last_visit != u64::MAX
  }

  /// Decides whether the registration that made `registered` queues starts a
  /// sweep, when `new_queues` of them came after the sweep before. The new ones
  /// have to be at least half of all. So each registration pays for two looks at a
  /// queue, however many queues a sweep has to keep.
  #[must_use]
  pub const fn starts_sweep(registered: usize, new_queues: usize) -> bool {
    registered >= Self::SWEEP_FROM && registered - registered / 2 <= new_queues
  }
}
