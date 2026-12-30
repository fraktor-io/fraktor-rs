// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2018-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! How often an id is drawn for one question.

#[cfg(test)]
#[path = "id_draws_test.rs"]
mod tests;

/// The draws that are left to find a free id for one question.
///
/// Mirrors `attemptsLeft` of `AsyncDnsResolver.RequestIdInjector`, which starts at
/// `MaxIdGenerationAttempts`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IdDraws {
  left: u32,
}

impl IdDraws {
  /// Allows as many draws as there are ids, 65,536.
  #[must_use]
  pub const fn for_one_question() -> Self {
    Self { left: 1 << 16 }
  }

  /// Takes one draw and returns the ones left after it, or `None` when none was left.
  #[must_use]
  pub const fn take(self) -> Option<Self> {
    if self.left == 0 {
      None
    } else {
      Some(Self { left: self.left - 1 })
    }
  }
}
