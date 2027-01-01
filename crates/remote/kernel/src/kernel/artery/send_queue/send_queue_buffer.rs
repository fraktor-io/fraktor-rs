// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2016-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Bounded FIFO queue injected into [`super::SendQueue`] (`SendQueue.scala:42-44`).

use alloc::{collections::VecDeque, vec::Vec};
use fraktor_actor_kernel::kernel::drop_one_by_one::DropOneByOne;

/// Bounded FIFO buffer that can be populated before injection into [`super::SendQueue`].
#[derive(Debug, PartialEq, Eq)]
pub struct SendQueueBuffer<T> {
  capacity: usize,
  items: DropOneByOne<VecDeque<T>>,
}

impl<T> SendQueueBuffer<T> {
  /// Creates an empty bounded buffer with maximum length `capacity`.
  #[must_use]
  pub fn new(capacity: usize) -> Self {
    Self { capacity, items: DropOneByOne(VecDeque::with_capacity(capacity)) }
  }

  /// Appends `message` when space is available, returning `Err(message)` when full.
  ///
  /// # Errors
  ///
  /// Returns `Err(message)` when the buffer has reached `capacity`.
  pub fn offer(&mut self, message: T) -> Result<(), T> {
    if self.items.len() >= self.capacity {
      return Err(message);
    }
    self.items.push_back(message);
    Ok(())
  }

  /// Removes and returns the oldest message, or `None` when empty.
  pub fn poll(&mut self) -> Option<T> {
    self.items.pop_front()
  }

  /// Returns the number of queued messages.
  #[must_use]
  pub fn len(&self) -> usize {
    self.items.len()
  }

  /// Returns the fixed maximum capacity of this buffer.
  #[must_use]
  pub const fn capacity(&self) -> usize {
    self.capacity
  }

  /// Returns `true` when no messages are queued.
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.items.is_empty()
  }

  /// Drains all remaining queued messages in FIFO order.
  pub fn drain_all(&mut self) -> Vec<T> {
    self.items.drain(..).collect()
  }
}
