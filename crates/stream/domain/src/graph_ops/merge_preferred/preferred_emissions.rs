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

//! Count of the preferred elements that `MergePreferred` is emitting (`Graph.scala:256-307`).

use super::AfterPreferred;

/// `preferredEmitting`: the preferred elements that were taken from the input and are not emitted yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct PreferredEmissions {
  emitting: u32,
}

impl PreferredEmissions {
  /// How many preferred elements wait at most, which decides how unfair the merge is (`maxEmitting`).
  const MAX_EMITTING: u32 = 2;

  /// Creates the count of a stage that has emitted nothing.
  #[must_use]
  pub const fn new() -> Self {
    Self { emitting: 0 }
  }

  /// Takes one more preferred element, or returns `None` when it is blocked (`Graph.scala:269-277`).
  #[must_use]
  pub const fn start(self) -> Option<Self> {
    if self.emitting < Self::MAX_EMITTING {
      Some(Self { emitting: self.emitting + 1 })
    } else {
      None
    }
  }

  /// Records that a preferred element was emitted and tells what follows (`Graph.scala:279-283`).
  #[must_use]
  pub const fn on_emitted(self, preferred_available: bool) -> (Self, AfterPreferred) {
    let emitting = if self.emitting == 0 { 0 } else { self.emitting - 1 };
    let next = if preferred_available {
      AfterPreferred::EmitPreferred
    } else if emitting == 0 {
      AfterPreferred::EmitSecondary
    } else {
      AfterPreferred::Wait
    };
    (Self { emitting }, next)
  }

  /// Returns `true` when a secondary element that arrives is blocked (`Graph.scala:302-307`).
  #[must_use]
  pub const fn blocks_secondary(self) -> bool {
    self.emitting > 0
  }
}
