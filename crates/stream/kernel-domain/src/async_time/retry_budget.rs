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

//! Retry number of the element in progress (`RetryFlowCoordinator.scala:56-157`).

/// How many times the element in progress has been retried.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetryBudget {
  retry_no: i32,
}

impl RetryBudget {
  /// Starts the budget of a new external element (`retryNo = 0`).
  #[must_use]
  pub const fn new() -> Self {
    Self { retry_no: 0 }
  }

  /// Returns whether the result must be emitted without asking `decideRetry`
  /// (`retryNo == maxRetries`).
  #[must_use]
  pub const fn is_exhausted(self, max_retries: i32) -> bool {
    self.retry_no == max_retries
  }

  /// Counts one more retry of the element in progress (`planRetry`).
  #[must_use]
  pub const fn plan_retry(self) -> Self {
    let next = if self.retry_no == i32::MAX { i32::MAX } else { self.retry_no + 1 };
    Self { retry_no: next }
  }

  /// Returns the retry number, which is also the exponent of the next backoff.
  #[must_use]
  pub const fn retry_no(self) -> i32 {
    self.retry_no
  }
}

impl Default for RetryBudget {
  fn default() -> Self {
    Self::new()
  }
}
