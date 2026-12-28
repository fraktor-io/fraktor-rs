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

//! Pure weight budget of `batch` / `batchWeighted` / `conflate` (`Ops.scala:1057-1217`).

use super::BatchStep;

/// Remaining weight of the aggregate that `batch` is building.
///
/// `left` is signed and goes below zero when a seed costs more than `max`, as Pekko's
/// `left -= cost` on a `Long` does (`Ops.scala:1130`); subtraction wraps like the JVM's.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchBudget {
  /// Maximum total weight of one aggregate.
  pub max: i64,
  /// Weight still available in the current aggregate.
  pub left: i64,
  /// Whether an aggregate is being built (`agg != null`).
  pub has_agg: bool,
  /// Whether an element waits as pending (`pending != null`).
  pub has_pending: bool,
}

impl BatchBudget {
  /// Creates an empty budget of `max` weight.
  #[must_use]
  pub const fn new(max: i64) -> Self {
    Self { max, left: max, has_agg: false, has_pending: false }
  }

  /// Offers an element of weight `cost`: seeds when no aggregate exists, defers it when the cost
  /// exceeds `left`, and aggregates otherwise.
  #[must_use]
  pub const fn try_consume(self, cost: i64) -> (Self, BatchStep) {
    if !self.has_agg {
      let next =
        Self { max: self.max, left: self.left.wrapping_sub(cost), has_agg: true, has_pending: self.has_pending };
      (next, BatchStep::Seed)
    } else if self.left < cost {
      let next = Self { max: self.max, left: self.left, has_agg: true, has_pending: true };
      (next, BatchStep::DeferToPending)
    } else {
      let next =
        Self { max: self.max, left: self.left.wrapping_sub(cost), has_agg: true, has_pending: self.has_pending };
      (next, BatchStep::Aggregate)
    }
  }

  /// Emits the aggregate and, when a pending element of weight `pending_cost` exists, seeds the
  /// next aggregate with it (`flush`, `Ops.scala:1079-1105`).
  #[must_use]
  pub const fn flush_and_reseed(self, pending_cost: Option<i64>) -> Self {
    match pending_cost {
      | Some(cost) => Self { max: self.max, left: self.max.wrapping_sub(cost), has_agg: true, has_pending: false },
      | None => Self::new(self.max),
    }
  }

  /// Drops the aggregate and the pending element (`restartState`, `Ops.scala:1197-1201`).
  #[must_use]
  pub const fn restart(self) -> Self {
    Self::new(self.max)
  }
}
