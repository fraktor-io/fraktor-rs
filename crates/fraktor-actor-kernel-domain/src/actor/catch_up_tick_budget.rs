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

//! The most wheel ticks one drive turn of the scheduler steps (#1710).

/// The most wheel ticks one drive turn of the scheduler steps while it
/// catches up with its clock.
///
/// A host that cannot preempt a drive turn, such as a browser main thread,
/// sets it so that a turn after a long clock jump returns after a bounded
/// number of ticks and the remaining ticks run on later turns. Without a
/// budget a turn steps every elapsed tick, as Pekko's
/// `LightArrayRevolverScheduler` does on its own thread.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CatchUpTickBudget {
  max_ticks: u64,
}

impl CatchUpTickBudget {
  /// Returns a budget of `max_ticks` ticks per turn, or `None` for zero: a
  /// turn that may step no tick never catches up.
  #[must_use]
  pub const fn new(max_ticks: u64) -> Option<Self> {
    if max_ticks == 0 {
      None
    } else {
      Some(Self { max_ticks })
    }
  }

  /// Returns the most ticks one turn steps.
  #[must_use]
  pub const fn max_ticks(&self) -> u64 {
    self.max_ticks
  }

  /// Plans one turn when the wheel is `behind` ticks behind the clock, as
  /// `(ticks, more_remains)`.
  ///
  /// The turn steps `min(behind, max_ticks)` ticks, and more remains for a
  /// later turn exactly when `behind` exceeds the budget. A turn that leaves
  /// nothing behind then takes in the tasks scheduled since, without
  /// stepping another tick.
  #[must_use]
  pub const fn turn(&self, behind: u64) -> (u64, bool) {
    if behind > self.max_ticks {
      (self.max_ticks, true)
    } else {
      (behind, false)
    }
  }

  /// Plans one turn of a scheduler whose wheel is `behind` ticks behind its
  /// clock, as `(ticks, more_remains)`. Without a budget the turn steps every
  /// tick behind and leaves nothing for a later turn, as Pekko's
  /// `LightArrayRevolverScheduler` does; with one, [`turn`](Self::turn)
  /// plans it.
  #[must_use]
  pub const fn plan(budget: Option<Self>, behind: u64) -> (u64, bool) {
    match budget {
      | Some(budget) => budget.turn(behind),
      | None => (behind, false),
    }
  }
}
