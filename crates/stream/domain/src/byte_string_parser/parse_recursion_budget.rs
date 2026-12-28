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

//! Bound on parse steps without output in one handler call (`ByteStringParser.scala:108-122`).

/// Remaining parse steps the loop may take before it fails the stage.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ParseRecursionBudget {
  /// Steps still allowed; the loop fails when it would take a step at zero.
  pub remaining: u32,
}

impl ParseRecursionBudget {
  /// Starts a loop allowed `recursion_limit` steps (`ParsingLogic.recursionLimit`, default 1000).
  #[must_use]
  pub const fn new(recursion_limit: u32) -> Self {
    Self { remaining: recursion_limit }
  }

  /// Takes one step, or returns `None` when the budget is spent and the stage must fail
  /// (`ByteStringParser.scala:108-114`).
  #[must_use]
  pub const fn try_step(self) -> Option<Self> {
    if self.remaining == 0 {
      None
    } else {
      Some(Self { remaining: self.remaining - 1 })
    }
  }
}
