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

//! Batching input boundary demand budget (`ActorGraphInterpreter.scala:162-248,295-299`).

use super::InputBufferConfig;

/// Tracks prefetch and batch replenishment of `BatchingActorInputBoundary`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InputBufferBudget {
  /// Total ring-buffer capacity.
  pub capacity: u32,
  /// Batch replenishment threshold `max(1, capacity / 2)`.
  pub batch_size: u32,
  /// Remaining dequeues before requesting another `batch_size`.
  pub batch_remaining: u32,
  /// Elements currently stored in the ring buffer.
  pub buffered: u32,
  /// Elements requested upstream that have not yet arrived.
  pub in_flight: u32,
  /// Whether upstream has completed (no further replenishment requests).
  pub upstream_completed: bool,
}

impl InputBufferBudget {
  /// Creates a budget for a positive capacity.
  #[must_use]
  pub const fn new(capacity: u32) -> Self {
    let batch_size = InputBufferConfig::request_batch_size(capacity);
    Self { capacity, batch_size, batch_remaining: batch_size, buffered: 0, in_flight: 0, upstream_completed: false }
  }

  /// Initial prefetch on `receiveSubscribe` (`ActorGraphInterpreter.scala:298`).
  #[must_use]
  pub const fn on_subscribe(self) -> (Self, u32) {
    let next = Self { in_flight: self.capacity, ..self };
    (next, self.capacity)
  }

  /// Records an arriving element (`ActorGraphInterpreter.scala:241-248`).
  /// Returns `None` on buffer overrun (`buffered == capacity`) or unsolicited element (`in_flight
  /// == 0`).
  #[must_use]
  pub fn on_next(self) -> Option<Self> {
    if self.upstream_completed || self.buffered >= self.capacity || self.in_flight == 0 {
      return None;
    }
    Some(Self { buffered: self.buffered + 1, in_flight: self.in_flight - 1, ..self })
  }

  /// Dequeues one buffered element and returns `(next_budget, replenish_count)`
  /// (`ActorGraphInterpreter.scala:209-223`).
  #[must_use]
  pub fn on_dequeue(self) -> Option<(Self, u32)> {
    if self.buffered == 0 {
      return None;
    }
    let next_buffered = self.buffered - 1;
    if self.batch_remaining <= 1 && !self.upstream_completed {
      let next = Self {
        buffered: next_buffered,
        batch_remaining: self.batch_size,
        in_flight: self.in_flight + self.batch_size,
        ..self
      };
      Some((next, self.batch_size))
    } else {
      let next_rem = if self.batch_remaining > 0 { self.batch_remaining - 1 } else { 0 };
      let next = Self { buffered: next_buffered, batch_remaining: next_rem, ..self };
      Some((next, 0))
    }
  }

  /// Marks upstream completed (`ActorGraphInterpreter.scala:279-283`).
  #[must_use]
  pub const fn on_complete(self) -> Self {
    Self { upstream_completed: true, ..self }
  }

  /// Marks downstream cancelled and clears buffered elements
  /// (`ActorGraphInterpreter.scala:231-238`).
  #[must_use]
  pub const fn on_cancel(self) -> Self {
    Self { buffered: 0, upstream_completed: true, ..self }
  }
}
