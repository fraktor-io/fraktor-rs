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

//! The number of elements a `mapAsync` stage holds against its parallelism
//! (`Ops.scala:1486-1490`, `Ops.scala:1525`).

use super::MapAsyncParallelism;

/// How many elements the stage holds, against how many it may hold.
///
/// `mapAsync` counts its buffer (`buffer.used`), and `mapAsyncUnordered` counts its running
/// futures and its buffered results (`todo`). The stage pulls only while it holds fewer than
/// `parallelism`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InFlightBudget {
  held: u32,
  parallelism: u32,
}

impl InFlightBudget {
  /// Creates an empty budget of `parallelism`.
  #[must_use]
  pub const fn new(parallelism: MapAsyncParallelism) -> Self {
    Self { held: 0, parallelism: parallelism.get() }
  }

  /// Returns the number of elements held.
  #[must_use]
  pub const fn held(self) -> u32 {
    self.held
  }

  /// Returns the parallelism.
  #[must_use]
  pub const fn parallelism(self) -> u32 {
    self.parallelism
  }

  /// Returns whether the stage may pull another element (`used < parallelism`).
  #[must_use]
  pub const fn has_room(self) -> bool {
    self.held < self.parallelism
  }

  /// Takes one more element, or returns `None` when the budget is full.
  #[must_use]
  pub const fn take(self) -> Option<Self> {
    if self.held < self.parallelism {
      Some(Self { held: self.held + 1, parallelism: self.parallelism })
    } else {
      None
    }
  }

  /// Releases one element; an empty budget stays empty.
  #[must_use]
  pub const fn release(self) -> Self {
    if self.held == 0 {
      self
    } else {
      Self { held: self.held - 1, parallelism: self.parallelism }
    }
  }
}
