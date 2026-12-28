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

//! Weighted random selection of `MergePrioritized` (`Graph.scala:405-433`).

use super::PriorityPick;

/// Remaining random draw `r` of `MergePrioritized.select`, taken from `[0, total_priority)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PriorityDraw {
  /// Remaining draw; an input is selected when the draw falls below its priority.
  pub remaining: u64,
}

impl PriorityDraw {
  /// Adds `priority` to the running total when the input is available (`Graph.scala:409-414`).
  #[must_use]
  pub const fn add_available(total: u64, available: bool, priority: u64) -> u64 {
    if available {
      total.saturating_add(priority)
    } else {
      total
    }
  }

  /// Starts a selection from a raw random value reduced into `[0, total)` (`Graph.scala:421`).
  ///
  /// Returns `None` when no input is available (`total == 0`).
  #[must_use]
  pub const fn start(random: u64, total: u64) -> Option<Self> {
    if total == 0 {
      None
    } else {
      Some(Self { remaining: random % total })
    }
  }

  /// Offers one input: unavailable inputs are always skipped (`Graph.scala:425-430`).
  #[must_use]
  pub const fn offer(self, available: bool, priority: u64) -> PriorityPick {
    if !available {
      PriorityPick::Skip(self)
    } else if self.remaining < priority {
      PriorityPick::Selected
    } else {
      PriorityPick::Skip(Self { remaining: self.remaining - priority })
    }
  }
}
