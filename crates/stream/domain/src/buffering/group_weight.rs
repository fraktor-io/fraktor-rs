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

//! Pure weight count of `groupedWeighted` (`Ops.scala:798-850`).

use super::GroupStep;

/// The weight that the open group of `groupedWeighted` still needs.
///
/// Weights are signed, as Pekko's `Long`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupWeight {
  minimum: i64,
  left: i64,
}

impl GroupWeight {
  /// Starts an empty group that needs `minimum`, or returns `None` unless `minimum` is positive
  /// (`require(minWeight > 0)`, `Ops.scala:800`).
  #[must_use]
  pub const fn new(minimum: i64) -> Option<Self> {
    if minimum > 0 {
      Some(Self { minimum, left: minimum })
    } else {
      None
    }
  }

  /// Weighs one element. A group that reaches the minimum makes room for an empty one, and a refused
  /// element changes nothing.
  #[must_use]
  pub const fn add(self, weight: i64) -> (Self, GroupStep) {
    if weight < 0 {
      return (self, GroupStep::Refuse);
    }
    let left = self.left.wrapping_sub(weight);
    if left <= 0 {
      (Self { minimum: self.minimum, left: self.minimum }, GroupStep::Emit)
    } else {
      (Self { minimum: self.minimum, left }, GroupStep::Keep)
    }
  }
}
