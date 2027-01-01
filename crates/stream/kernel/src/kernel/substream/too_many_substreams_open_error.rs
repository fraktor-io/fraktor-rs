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

//! Failure raised when `GroupByStage` exceeds `max_substreams`
//! (`TooManySubstreamsOpenException.scala:14-24`).

use core::{error::Error, fmt};

use fraktor_actor_kernel::kernel::actor::supervision::NoStackTrace;

/// Signals that the maximum number of substreams configured for
/// [`GroupByStage`](super::GroupByStage) has been exceeded (`TooManySubstreamsOpenException`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TooManySubstreamsOpenError {
  max_substreams: usize,
}
impl TooManySubstreamsOpenError {
  /// Creates the error recording the configured `max_substreams` limit.
  #[must_use]
  pub const fn new(max_substreams: usize) -> Self {
    Self { max_substreams }
  }

  /// Returns the configured maximum number of substreams.
  #[must_use]
  pub const fn max_substreams(&self) -> usize {
    self.max_substreams
  }
}
impl fmt::Display for TooManySubstreamsOpenError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "Cannot open a new substream as there are too many substreams open")
  }
}
impl Error for TooManySubstreamsOpenError {}

/// The original mixes in `NoStackTrace` (`TooManySubstreamsOpenException.scala:21-24`).
impl NoStackTrace for TooManySubstreamsOpenError {}
