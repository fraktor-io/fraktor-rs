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

//! Permits of the bounded buffer behind `asOutputStream` (`OutputStreamSourceStage.scala:53,63,85`).

use super::PermitAcquisition;

/// The free permits of the `Semaphore` that `asOutputStream`'s writer and its stage share, and
/// whether the stage has stopped.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputStreamPermits {
  available: usize,
  stopped: bool,
}

impl OutputStreamPermits {
  /// The permits of a running stage whose buffer holds `max_buffer` chunks
  /// (`OutputStreamSourceStage.scala:53`).
  #[must_use]
  pub const fn new(max_buffer: usize) -> Self {
    Self { available: max_buffer, stopped: false }
  }

  /// Asks for one permit (`tryAcquire`, `OutputStreamSourceStage.scala:85`). A stopped stage gives
  /// none, whatever number is free.
  #[must_use]
  pub const fn acquire(self) -> (Self, PermitAcquisition) {
    if self.stopped {
      return (self, PermitAcquisition::Detached);
    }
    if self.available == 0 {
      return (self, PermitAcquisition::Exhausted);
    }
    (Self { available: self.available - 1, stopped: false }, PermitAcquisition::Acquired)
  }

  /// Gives one permit back (`semaphore.release()`, `OutputStreamSourceStage.scala:63`). The number
  /// stays at `usize::MAX` when it is there, and does not change once the stage has stopped.
  #[must_use]
  pub const fn release(self) -> Self {
    if self.stopped || self.available == usize::MAX {
      return self;
    }
    Self { available: self.available + 1, stopped: false }
  }

  /// Marks the stage as stopped.
  #[must_use]
  pub const fn stop(self) -> Self {
    Self { available: self.available, stopped: true }
  }
}
