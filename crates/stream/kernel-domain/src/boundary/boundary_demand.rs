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

//! Saturating downstream demand counter (`ActorGraphInterpreter.scala:457-461,584-594`).

use super::BoundaryDemandError;

/// Downstream demand counter of `ActorOutputBoundary`.
///
/// Mirrors Pekko's `downstreamDemand: Long`:
/// - `requestMore(elements)` rejects `elements < 1` and saturates at `i64::MAX` on overflow.
/// - `onNext` decrements `remaining` by 1 (`ActorGraphInterpreter.scala:458`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BoundaryDemand {
  remaining: i64,
}

impl BoundaryDemand {
  /// Creates a demand counter with zero initial demand.
  #[must_use]
  pub const fn zero() -> Self {
    Self { remaining: 0 }
  }

  /// Returns the current remaining demand.
  #[must_use]
  pub const fn remaining(self) -> i64 {
    self.remaining
  }

  /// Adds `elements` to demand, rejecting `< 1` and saturating at `i64::MAX`.
  ///
  /// # Errors
  ///
  /// Returns [`BoundaryDemandError::NonPositiveRequest`] when `elements` is less than 1.
  pub fn add_saturating(self, elements: i64) -> Result<Self, BoundaryDemandError> {
    if elements < 1 {
      return Err(BoundaryDemandError::NonPositiveRequest);
    }
    let next = if i64::MAX - self.remaining < elements { i64::MAX } else { self.remaining + elements };
    Ok(Self { remaining: next })
  }

  /// Consumes one unit of demand when delivering an element (`ActorGraphInterpreter.scala:458`).
  #[must_use]
  pub fn consume_one(self) -> Option<Self> {
    if self.remaining > 0 {
      Some(Self { remaining: self.remaining - 1 })
    } else {
      None
    }
  }
}

impl Default for BoundaryDemand {
  fn default() -> Self {
    Self::zero()
  }
}
