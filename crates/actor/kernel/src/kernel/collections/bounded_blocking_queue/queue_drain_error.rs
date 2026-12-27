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

//! The failure of moving the elements of a bounded blocking queue.

use core::{error::Error, fmt};

/// Why `drain_to` stopped or refused its target.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum QueueDrainError<E> {
  /// The target is the queue itself (`BoundedBlockingQueue.scala:193`).
  IntoItself,
  /// The target is the backing queue (`BoundedBlockingQueue.scala:194`).
  IntoBackingQueue,
  /// The target refused this element, as `AbstractQueue.add` throws
  /// `IllegalStateException` when a queue is full
  /// (`BoundedBlockingQueue.scala:203`). The queue no longer holds the
  /// element, and the elements before it are in the target.
  TargetRefused(E),
}

// Written by hand, so that an element needs no `Debug`.
impl<E> fmt::Debug for QueueDrainError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      | Self::IntoItself => "IntoItself",
      | Self::IntoBackingQueue => "IntoBackingQueue",
      | Self::TargetRefused(_) => "TargetRefused(..)",
    })
  }
}

impl<E> fmt::Display for QueueDrainError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      | Self::IntoItself => "the target of a drain may not be the queue itself",
      | Self::IntoBackingQueue => "the target of a drain may not be the backing queue",
      | Self::TargetRefused(_) => "the target of a drain refused an element",
    })
  }
}

impl<E> Error for QueueDrainError<E> {}
