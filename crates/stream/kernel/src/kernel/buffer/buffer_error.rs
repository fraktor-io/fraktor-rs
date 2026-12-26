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

//! The refusal of a buffer size.

use core::{error::Error, fmt};

use crate::kernel::error::StreamError;

/// Why a stream buffer cannot be created.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BufferError {
  /// A buffer needs room for at least one element (`Buffers.scala:68`).
  ZeroSize,
  /// The sizes of a ring buffer are not powers of two with
  /// `0 < initial_size <= max_size <= MAX_ALLOWED_SIZE`
  /// (`ResizableMultiReaderRingBuffer.scala:34-39`).
  InvalidRingBounds {
    /// The refused initial size.
    initial_size: u32,
    /// The refused maximum size.
    max_size: u32,
  },
}

impl fmt::Display for BufferError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::ZeroSize => f.write_str("size must be positive"),
      | Self::InvalidRingBounds { initial_size, max_size } => write!(
        f,
        "initial_size {initial_size} and max_size {max_size} must be powers of two with \
         0 < initial_size <= max_size <= MAX_ALLOWED_SIZE"
      ),
    }
  }
}

impl Error for BufferError {}

impl From<BufferError> for StreamError {
  fn from(error: BufferError) -> Self {
    Self::from_error(error)
  }
}
