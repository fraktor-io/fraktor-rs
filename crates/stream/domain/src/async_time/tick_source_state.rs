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

//! What a tick source and the holder of its `Cancellable` share (`GraphStages.scala:251-274`).

use super::{TickSourceCancel, TickSourceStart};

#[cfg(test)]
#[path = "tick_source_state_test.rs"]
mod tests;

/// Whether a tick source has started and whether its holder has cancelled it.
///
/// Pekko keeps the two facts in `cancelCallback` and `cancelled`. Whichever of the start and the first
/// cancellation comes second completes the source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TickSourceState {
  started: bool,
  cancelled: bool,
}

impl TickSourceState {
  /// Describes a materialized source that has not started.
  #[must_use]
  pub const fn new() -> Self {
    Self { started: false, cancelled: false }
  }

  /// Starts the source (`preStart`).
  #[must_use]
  pub const fn start(self) -> (Self, TickSourceStart) {
    let start = if self.cancelled { TickSourceStart::Complete } else { TickSourceStart::Run };
    (Self { started: true, cancelled: self.cancelled }, start)
  }

  /// Cancels the source for its holder (`cancel`).
  #[must_use]
  pub const fn cancel(self) -> (Self, TickSourceCancel) {
    let answer = if self.cancelled {
      TickSourceCancel::Refused
    } else if self.started {
      TickSourceCancel::AcceptedWhileRunning
    } else {
      TickSourceCancel::AcceptedBeforeStart
    };
    (Self { started: self.started, cancelled: true }, answer)
  }

  /// Returns whether the holder has cancelled the source (`isCancelled`). The end of the stream alone does not count.
  #[must_use]
  pub const fn is_cancelled(self) -> bool {
    self.cancelled
  }

  /// Returns whether a tick is pushed when the timer fires. A tick that meets no demand is lost (`onTimer`).
  #[must_use]
  pub const fn delivers_tick(self, demanded: bool) -> bool {
    demanded && !self.cancelled
  }
}

impl Default for TickSourceState {
  fn default() -> Self {
    Self::new()
  }
}
