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

//! What `limitWeighted` has left to spend (`Ops.scala:855-886`).

use crate::supervision::SupervisionOutcome;

/// The budget of `limitWeighted(max)(costFn)`, counted in `i64` as Pekko counts it in `Long`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LimitBudget {
  max: i64,
  left: i64,
}

impl LimitBudget {
  /// Starts with the whole budget, also with a negative one (`Ops.scala:863`).
  #[must_use]
  pub const fn new(max: i64) -> Self {
    Self { max, left: max }
  }

  /// Returns the limit that the budget started with.
  #[must_use]
  pub const fn max(&self) -> i64 {
    self.max
  }

  /// Takes the cost of an element from the budget, and returns whether the element passes
  /// (`Ops.scala:868-869`).
  ///
  /// The subtraction wraps around, as the one of two `Long` values does. A negative cost gives back.
  pub const fn spend(&mut self, cost: i64) -> bool {
    self.left = self.left.wrapping_sub(cost);
    self.left >= 0
  }

  /// Keeps the budget after a failure of the cost function, or gives it back for `Supervision.Restart`
  /// (`Ops.scala:871-877`).
  pub const fn after_failure(&mut self, outcome: SupervisionOutcome) {
    if let SupervisionOutcome::ResetAndPull = outcome {
      self.left = self.max;
    }
  }
}
