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

//! Dynamically-grown bounded FIFO buffer (`BoundedBuffer`, `Buffers.scala:155-243`).

use alloc::collections::VecDeque;

use fraktor_stream_kernel_domain::buffer::BufferAllocationKind;

use super::{BufferError, StreamBuffer};
use crate::kernel::error::StreamError;

/// Dynamically allocated bounded FIFO buffer used for large buffer capacities.
#[derive(Debug)]
pub struct BoundedBuffer<T> {
  capacity: usize,
  queue: VecDeque<T>,
}

impl<T: Send> BoundedBuffer<T> {
  /// Creates a bounded buffer with maximum `capacity` (`>= 1`).
  ///
  /// # Errors
  ///
  /// Returns [`BufferError::ZeroSize`] when `capacity` is zero.
  pub fn new(capacity: usize) -> Result<Self, BufferError> {
    if capacity == 0 {
      return Err(BufferError::ZeroSize);
    }
    Ok(Self { capacity, queue: VecDeque::new() })
  }
}

impl<T: Send> StreamBuffer<T> for BoundedBuffer<T> {
  fn allocation_kind(&self) -> BufferAllocationKind {
    BufferAllocationKind::Bounded
  }

  fn is_empty(&self) -> bool {
    self.queue.is_empty()
  }

  fn is_full(&self) -> bool {
    self.queue.len() == self.capacity
  }

  fn used(&self) -> usize {
    self.queue.len()
  }

  fn capacity(&self) -> usize {
    self.capacity
  }

  fn enqueue(&mut self, elem: T) -> Result<(), StreamError> {
    if self.is_full() {
      return Err(StreamError::from_message("BoundedBuffer is full"));
    }
    self.queue.push_back(elem);
    Ok(())
  }

  fn dequeue(&mut self) -> Option<T> {
    self.queue.pop_front()
  }

  fn peek(&self) -> Option<&T> {
    self.queue.front()
  }

  fn drop_head(&mut self) {
    let dropped = self.queue.pop_front();
    drop(dropped);
  }

  fn drop_tail(&mut self) {
    let dropped = self.queue.pop_back();
    drop(dropped);
  }

  fn clear(&mut self) {
    self.queue.clear();
  }
}
