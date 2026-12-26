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

//! The failure of a call on the iterator of a bounded blocking queue.

use core::{error::Error, fmt};

/// Why a [`BoundedBlockingQueueIterator`](super::BoundedBlockingQueueIterator)
/// refused a call.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QueueIteratorError {
  /// `remove` was called although `next` has not returned an element since
  /// the iterator was made or since the last `remove`
  /// (`BoundedBlockingQueue.scala:262`).
  NothingToRemove,
}

impl fmt::Display for QueueIteratorError {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    match self {
      | Self::NothingToRemove => f.write_str("remove() without a next() before it"),
    }
  }
}

impl Error for QueueIteratorError {}
