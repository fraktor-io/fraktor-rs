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

//! Pure gate of `doOnFirst` (`DoOnFirst.scala:33-77`).

/// Fires a callback only for the first element; `Restart` supervision re-arms it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FirstElementGate {
  /// Whether the next element is the first one to observe.
  pub armed: bool,
}

impl FirstElementGate {
  /// Creates an armed gate.
  #[must_use]
  pub const fn new() -> Self {
    Self { armed: true }
  }

  /// Observes one element: returns the next gate and whether the callback must run.
  #[must_use]
  pub const fn observe(self) -> (Self, bool) {
    (Self { armed: false }, self.armed)
  }

  /// Re-arms the gate after `Supervision.Restart` (`DoOnFirst.scala:65-67`).
  #[must_use]
  pub const fn rearm(self) -> Self {
    Self { armed: true }
  }
}

impl Default for FirstElementGate {
  fn default() -> Self {
    Self::new()
  }
}
