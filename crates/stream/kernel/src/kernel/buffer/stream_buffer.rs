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

//! Common buffer trait (`Buffer[T]`, `Buffers.scala:25-39`).

use fraktor_stream_kernel_domain::buffer::BufferAllocationKind;

use crate::kernel::error::StreamError;

/// FIFO buffer interface shared by fixed-size and dynamically-grown bounded buffers.
pub trait StreamBuffer<T>: Send {
  /// Returns the concrete allocation strategy of this buffer.
  fn allocation_kind(&self) -> BufferAllocationKind;

  /// Returns `true` when backed by a power-of-two fixed-size buffer.
  fn is_power_of_two_fixed(&self) -> bool {
    self.allocation_kind() == BufferAllocationKind::PowerOfTwoFixed
  }

  /// Returns `true` when backed by a modulo-indexed fixed-size buffer.
  fn is_modulo_fixed(&self) -> bool {
    self.allocation_kind() == BufferAllocationKind::ModuloFixed
  }

  /// Returns `true` when backed by a dynamically-grown bounded buffer.
  fn is_bounded(&self) -> bool {
    self.allocation_kind() == BufferAllocationKind::Bounded
  }

  /// Returns `true` when the buffer holds no elements.
  fn is_empty(&self) -> bool;

  /// Returns `true` when the buffer has reached its capacity.
  fn is_full(&self) -> bool;

  /// Returns the current number of buffered elements.
  fn used(&self) -> usize;

  /// Returns the maximum capacity of this buffer.
  fn capacity(&self) -> usize;

  /// Appends `elem` to the tail of the buffer, failing if full.
  ///
  /// # Errors
  /// Returns an error if the buffer cannot accept another element.
  fn enqueue(&mut self, elem: T) -> Result<(), StreamError>;

  /// Removes and returns the head element, or `None` if empty.
  fn dequeue(&mut self) -> Option<T>;

  /// Borrows the head element without removing it.
  fn peek(&self) -> Option<&T>;

  /// Drops the head element without returning it.
  fn drop_head(&mut self);

  /// Drops the tail element without returning it.
  fn drop_tail(&mut self);

  /// Removes all elements from the buffer.
  fn clear(&mut self);
}
