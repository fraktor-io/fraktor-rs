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

//! The failure of a bounded blocking queue that carries no element.

use core::{error::Error, fmt};

/// Why a [`BoundedBlockingQueue`](super::BoundedBlockingQueue) was not
/// created, or did not give an element.
///
/// Pekko throws `IllegalArgumentException` in these cases.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BoundedBlockingQueueError {
  /// The backing queue already holds an element
  /// (`BoundedBlockingQueue.scala:35,38`).
  BackingNotEmpty,
  /// The backing queue has a limit below the capacity of the queue
  /// (`BoundedBlockingQueue.scala:36`).
  BackingTooSmall,
  /// The backing queue says that it is not empty but gives no element
  /// (`BoundedBlockingQueue.scala:74`).
  BackingGaveNoElement,
}

impl fmt::Display for BoundedBlockingQueueError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      | Self::BackingNotEmpty => "the backing queue must be empty",
      | Self::BackingTooSmall => "the backing queue must have room for the capacity of the queue",
      | Self::BackingGaveNoElement => "the backing queue is not empty but gave no element",
    })
  }
}

impl Error for BoundedBlockingQueueError {}
