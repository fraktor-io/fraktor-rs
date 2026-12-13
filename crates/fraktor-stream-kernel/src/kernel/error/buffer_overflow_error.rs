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

//! Failure of `buffer` with `OverflowStrategy.fail` (`BufferOverflowException`,
//! `OverflowStrategy.scala:28`).

use core::{error::Error, fmt};

/// Signals that `buffer` received an element while full under `OverflowStrategy.fail`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferOverflowError {
  capacity: u32,
}

impl BufferOverflowError {
  /// Creates the failure of a buffer of `capacity` elements.
  #[must_use]
  pub const fn new(capacity: u32) -> Self {
    Self { capacity }
  }

  /// Returns the capacity of the overflowing buffer.
  #[must_use]
  pub const fn capacity(&self) -> u32 {
    self.capacity
  }
}

impl fmt::Display for BufferOverflowError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(f, "Buffer overflow (max capacity was: {})!", self.capacity)
  }
}

impl Error for BufferOverflowError {}
