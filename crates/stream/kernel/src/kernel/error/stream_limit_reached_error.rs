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

//! Failure of `limit` and `limitWeighted` (`StreamLimitReachedException.scala:16`).

use core::{error::Error, fmt};

/// Signals that the elements of a stream cost more than `limit` or `limitWeighted` allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StreamLimitReachedError {
  n: i64,
}

impl StreamLimitReachedError {
  /// Creates the failure of the limit `n`.
  #[must_use]
  pub const fn new(n: i64) -> Self {
    Self { n }
  }

  /// Returns the limit, which is not what the elements cost (`val n: Long`).
  #[must_use]
  pub const fn n(&self) -> i64 {
    self.n
  }
}

impl fmt::Display for StreamLimitReachedError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "limit of {} reached", self.n)
  }
}

impl Error for StreamLimitReachedError {}
