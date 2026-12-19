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

//! One drive turn of a scheduler catching up with its clock (#1710).

use super::CatchUpTickBudget;

/// What one drive turn of the scheduler does while it catches up with its
/// clock, as [`CatchUpTurn::plan`] plans it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CatchUpTurn {
  ticks: u64,
  more_remains: bool,
}

impl CatchUpTurn {
  pub(crate) const fn new(ticks: u64, more_remains: bool) -> Self {
    Self { ticks, more_remains }
  }

  /// Plans one turn of a scheduler whose wheel is `behind` ticks behind its
  /// clock. Without a budget the turn steps every tick behind and leaves
  /// nothing for a later turn, as Pekko's `LightArrayRevolverScheduler`
  /// does; with one, [`CatchUpTickBudget::turn`] plans it.
  #[must_use]
  pub const fn plan(budget: Option<CatchUpTickBudget>, behind: u64) -> Self {
    match budget {
      | Some(budget) => budget.turn(behind),
      | None => Self::new(behind, false),
    }
  }

  /// Returns how many wheel ticks the turn steps.
  #[must_use]
  pub const fn ticks(&self) -> u64 {
    self.ticks
  }

  /// Returns whether ticks remain behind the clock after the turn, for a
  /// later turn to step.
  #[must_use]
  pub const fn more_remains(&self) -> bool {
    self.more_remains
  }
}
