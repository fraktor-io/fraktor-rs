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

//! The failure to allocate the buffer of a new lease.

use core::error;
use core::fmt;

/// The memory for a new buffer of a [`BufferPool`](super::BufferPool) was refused.
///
/// Pekko lets the `OutOfMemoryError` of `ByteBuffer.allocateDirect` out of `acquire`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BufferAllocationError {
  buffer_size: usize,
}

impl BufferAllocationError {
  pub(super) const fn new(buffer_size: usize) -> Self {
    Self { buffer_size }
  }

  /// The size of the buffer that was refused, in bytes.
  #[must_use]
  pub const fn buffer_size(&self) -> usize {
    self.buffer_size
  }
}

impl fmt::Display for BufferAllocationError {
  fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
    write!(formatter, "could not allocate a buffer of {} bytes", self.buffer_size)
  }
}

impl error::Error for BufferAllocationError {}
