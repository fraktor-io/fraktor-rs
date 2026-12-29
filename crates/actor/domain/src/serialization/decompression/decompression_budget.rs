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

//! How many bytes a payload may still expand to (`Decompression.scala:60-77`).

use super::DecompressionStep;

#[cfg(test)]
#[path = "decompression_budget_test.rs"]
mod tests;

/// The bytes that a payload has produced so far, against the maximum of the caller.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DecompressionBudget {
  max: i64,
  total: u64,
}

impl DecompressionBudget {
  /// A budget of `max` bytes with nothing produced. A negative `max` applies no limit.
  #[must_use]
  pub const fn new(max: i64) -> Self {
    Self { max, total: 0 }
  }

  /// Counts a chunk of `produced` bytes. Exactly the maximum still fits.
  #[must_use]
  pub const fn step(self, produced: u64) -> DecompressionStep {
    let total = self.total.saturating_add(produced);
    if self.max >= 0 && total > self.max as u64 {
      DecompressionStep::Exceeded
    } else {
      DecompressionStep::Continue(Self { max: self.max, total })
    }
  }
}
