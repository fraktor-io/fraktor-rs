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

//! Pure retry budget of `recoverWithRetries` (`Ops.scala:2355-2435`).

use super::RecoverBudgetError;

/// Tracks how many alternative sources `recoverWithRetries` has switched to.
///
/// A negative `max_retries` means unlimited retries (`Ops.scala:2375`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecoverWithBudget {
  /// Maximum number of retries; negative values mean unlimited.
  pub max_retries: i32,
  /// Number of alternative sources switched to so far.
  pub attempts: i32,
}

impl RecoverWithBudget {
  /// Creates a budget with no attempts recorded yet.
  #[must_use]
  pub const fn new(max_retries: i32) -> Self {
    Self { max_retries, attempts: 0 }
  }

  /// Returns `true` when another switch to an alternative source is allowed
  /// (`maximumRetries < 0 || attempt < maximumRetries`).
  #[must_use]
  pub const fn can_retry(self) -> bool {
    self.max_retries < 0 || self.attempts < self.max_retries
  }

  /// Records one switch to an alternative source, or rejects it once the budget is exhausted.
  ///
  /// # Errors
  ///
  /// Returns [`RecoverBudgetError::Exhausted`] when `max_retries` is not negative and `attempts`
  /// has reached it.
  pub const fn record_retry(self) -> Result<Self, RecoverBudgetError> {
    if !self.can_retry() {
      return Err(RecoverBudgetError::Exhausted);
    }
    if self.attempts < i32::MAX {
      Ok(Self { max_retries: self.max_retries, attempts: self.attempts + 1 })
    } else {
      Ok(self)
    }
  }
}
