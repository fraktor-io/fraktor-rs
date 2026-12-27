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

//! The failure of adding an element to a bounded blocking queue.

use core::{error::Error, fmt};

/// Why a [`BoundedBlockingQueue`](super::BoundedBlockingQueue) did not take
/// an element. It hands the element back.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum QueueOfferError<E> {
  /// The queue is full, and stayed full for the time the call may wait: the
  /// `false` of Pekko's `offer` (`BoundedBlockingQueue.scala:90,108`).
  Full(E),
  /// The backing queue refused the element although the queue is not full,
  /// where Pekko throws `IllegalArgumentException`
  /// (`BoundedBlockingQueue.scala:57,92,105`).
  Refused(E),
}

impl<E> QueueOfferError<E> {
  /// Returns the element the queue did not take.
  pub fn into_element(self) -> E {
    match self {
      | Self::Full(element) | Self::Refused(element) => element,
    }
  }
}

// Written by hand, so that an element needs no `Debug`.
impl<E> fmt::Debug for QueueOfferError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      | Self::Full(_) => "Full(..)",
      | Self::Refused(_) => "Refused(..)",
    })
  }
}

impl<E> fmt::Display for QueueOfferError<E> {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.write_str(match self {
      | Self::Full(_) => "the queue is full",
      | Self::Refused(_) => "the backing queue refused an element although the queue is not full",
    })
  }
}

impl<E> Error for QueueOfferError<E> {}
