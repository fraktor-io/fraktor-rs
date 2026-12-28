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

//! Who runs the tasks of a timer wheel (#3067).

#[cfg(test)]
#[path = "wheel_turn_test.rs"]
mod tests;

/// The turn to step a wheel, which one execution context has at a time.
///
/// One `timerThread` steps Pekko's wheel and runs the tasks of a tick before it
/// steps on (`LightArrayRevolverScheduler.scala:267`, 331-369). A wheel that has no
/// thread is stepped by whoever drives the system. So the context that takes the
/// tasks of a tick out of the wheel has the turn until they have run. Another
/// context is turned away meanwhile, and the one that has the turn goes on for it.
/// A task may drive the wheel that it runs on: its context has the turn already.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WheelTurn {
  holder: Option<usize>,
  turned_away: bool,
}

impl WheelTurn {
  /// Returns the turn that nobody has.
  #[must_use]
  pub const fn free() -> Self {
    Self { holder: None, turned_away: false }
  }

  /// Returns whether nobody has the turn.
  #[must_use]
  pub const fn is_free(&self) -> bool {
    self.holder.is_none()
  }

  /// Returns whether `context` may step the wheel.
  #[must_use]
  pub const fn admits(&self, context: usize) -> bool {
    match self.holder {
      | None => true,
      | Some(holder) => holder == context,
    }
  }

  /// Returns the turn in the hands of `context`, which it has to admit.
  #[must_use]
  pub const fn taken_by(self, context: usize) -> Self {
    Self { holder: Some(context), turned_away: self.turned_away }
  }

  /// Returns the turn after its holder turned another context away.
  #[must_use]
  pub const fn after_turning_away(self) -> Self {
    Self { holder: self.holder, turned_away: self.holder.is_some() }
  }

  /// Returns whether the holder has to look at the wheel again, for a context that
  /// it turned away.
  #[must_use]
  pub const fn goes_on(&self) -> bool {
    self.turned_away
  }
}
