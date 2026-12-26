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

//! Whether a restart operator runs its stream again or ends (`RestartFlow.scala:186,201,278`).

use super::WrappedStreamEnd;

/// What decides, next to the predicate `restartOn`, about a restart after the wrapped stream has
/// ended one of its sides.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RestartConditions {
  ended: WrappedStreamEnd,
  finishing: bool,
  limit_reached: bool,
  only_on_failures: bool,
}

impl RestartConditions {
  /// Creates the conditions from `finishing`, `maxRestartsReached()` and `onlyOnFailures`.
  #[must_use]
  pub const fn new(ended: WrappedStreamEnd, finishing: bool, limit_reached: bool, only_on_failures: bool) -> Self {
    Self { ended, finishing, limit_reached, only_on_failures }
  }

  /// Returns whether the answer of the predicate decides. Pekko calls it in no other case.
  #[must_use]
  pub const fn asks_predicate(self) -> bool {
    self.restarts(true) && !self.restarts(false)
  }

  /// Returns whether the operator restarts the stream. It ends with it otherwise.
  ///
  /// `accepted` is the answer of the predicate, and has no effect unless
  /// [`asks_predicate`](Self::asks_predicate) holds.
  #[must_use]
  pub const fn restarts(self, accepted: bool) -> bool {
    if self.finishing || self.limit_reached {
      return false;
    }
    match self.ended {
      | WrappedStreamEnd::Completed => !self.only_on_failures,
      | WrappedStreamEnd::Failed => accepted,
      | WrappedStreamEnd::Cancelled => !self.only_on_failures && accepted,
    }
  }
}
