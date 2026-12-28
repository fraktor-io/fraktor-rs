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

//! Pure state of `CancellationStrategy.AfterDelay` (`GraphStage.scala:768-795,947-950`).

/// Tracks a delayed downstream cancellation and whether the stage terminated before it fired.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DelayedCancellation {
  /// Whether the delay timer is scheduled and has not fired yet.
  pub pending: bool,
  /// Whether the stage already terminated through another path.
  pub terminated: bool,
}

impl DelayedCancellation {
  /// Creates an idle state with no scheduled timer.
  #[must_use]
  pub const fn new() -> Self {
    Self { pending: false, terminated: false }
  }

  /// Schedules the delayed cancellation (downstream cancelled under `AfterDelay`).
  #[must_use]
  pub const fn schedule(self) -> Self {
    Self { pending: !self.terminated, terminated: self.terminated }
  }

  /// Records that the stage terminated through another path before the timer fired.
  #[must_use]
  pub const fn on_terminal(self) -> Self {
    Self { pending: self.pending, terminated: true }
  }

  /// Fires the timer: returns the next state and whether the delayed strategy must now run.
  #[must_use]
  pub const fn on_timer(self) -> (Self, bool) {
    let fire = self.pending && !self.terminated;
    (Self { pending: false, terminated: self.terminated || fire }, fire)
  }
}

impl Default for DelayedCancellation {
  fn default() -> Self {
    Self::new()
  }
}
