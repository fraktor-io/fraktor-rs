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

//! Pure enqueue decision of `buffer` (`Ops.scala:961-1017`).

use super::{BufferOverflowAction, OverflowStrategyKind};

/// Decides what `buffer` does with an element it has to keep.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferOverflowPolicy;

impl BufferOverflowPolicy {
  /// Decides the action for an element arriving while `current_len` of `capacity` slots are used.
  ///
  /// The drop strategies and `Fail` act only on a full buffer (`current_len >= capacity`);
  /// `Backpressure` always enqueues and stops pulling once the enqueue fills the buffer.
  #[must_use]
  pub const fn decide(strategy: OverflowStrategyKind, current_len: u32, capacity: u32) -> BufferOverflowAction {
    let full = current_len >= capacity;
    match strategy {
      | OverflowStrategyKind::DropHead => {
        if full {
          BufferOverflowAction::DropHeadEnqueuePull
        } else {
          BufferOverflowAction::EnqueueAndPull
        }
      },
      | OverflowStrategyKind::DropTail => {
        if full {
          BufferOverflowAction::DropTailEnqueuePull
        } else {
          BufferOverflowAction::EnqueueAndPull
        }
      },
      | OverflowStrategyKind::DropBuffer => {
        if full {
          BufferOverflowAction::DropAllEnqueuePull
        } else {
          BufferOverflowAction::EnqueueAndPull
        }
      },
      | OverflowStrategyKind::Backpressure => Self::backpressure(current_len, capacity),
      | OverflowStrategyKind::Fail => {
        if full {
          BufferOverflowAction::FailOverflow
        } else {
          BufferOverflowAction::EnqueueAndPull
        }
      },
    }
  }

  const fn backpressure(current_len: u32, capacity: u32) -> BufferOverflowAction {
    if current_len < capacity && capacity - current_len > 1 {
      BufferOverflowAction::EnqueueAndPull
    } else {
      BufferOverflowAction::EnqueueAndBackpressure
    }
  }
}
