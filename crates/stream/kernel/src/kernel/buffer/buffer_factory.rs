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

//! Factory selecting `FixedSizeBuffer` vs `BoundedBuffer` (`Buffers.scala:41-51`).

use alloc::boxed::Box;

use fraktor_stream_kernel_domain::buffer::{BufferAllocationKind, BufferSelection};

use super::{BoundedBuffer, BufferError, FixedSizeBuffer, StreamBuffer};

/// Factory constructing a [`StreamBuffer`] according to [`BufferSelection::select`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferFactory;

impl BufferFactory {
  /// Creates the appropriate buffer implementation for `(size, max_fixed_buffer_size)`.
  ///
  /// # Errors
  ///
  /// Returns [`BufferError::ZeroSize`] when `size` is zero.
  pub fn create<T: Send + 'static>(
    size: u32,
    max_fixed_buffer_size: u32,
  ) -> Result<Box<dyn StreamBuffer<T>>, BufferError> {
    let Some(kind) = BufferSelection::select(size, max_fixed_buffer_size) else {
      return Err(BufferError::ZeroSize);
    };
    match kind {
      | BufferAllocationKind::PowerOfTwoFixed | BufferAllocationKind::ModuloFixed => {
        Ok(Box::new(FixedSizeBuffer::new(size as usize)?))
      },
      | BufferAllocationKind::Bounded => Ok(Box::new(BoundedBuffer::new(size as usize)?)),
    }
  }
}
