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

//! The handling of a data element sent to `Source.actorRef` (`ActorRefSource.scala:110-178`).

use crate::buffering::OverflowStrategyKind;

/// What `Source.actorRef` does with a data element.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActorRefElementDecision {
  /// The stage is completing: the element is dropped with a warning.
  DropWhileCompleting,
  /// The buffer is empty (or absent) and downstream waits: push the element directly.
  PushDirect,
  /// Buffer the element, then try to push the head.
  Enqueue,
  /// The buffer is full: drop its head, buffer the element, then try to push.
  DropHeadAndEnqueue,
  /// The buffer is full: drop its tail, buffer the element, then try to push.
  DropTailAndEnqueue,
  /// The buffer is full: clear it, buffer the element, then try to push.
  DropBufferAndEnqueue,
  /// The buffer is full and the strategy is `fail`: fail with `BufferOverflowException`.
  FailOverflow,
  /// The buffer is full and the strategy is `backpressure`, which this source cannot honour.
  FailBackpressureUnsupported,
  /// There is no buffer and no demand: drop the element.
  DropWithoutDemand,
}

impl ActorRefElementDecision {
  /// Decides for an element arriving with `used` of `max_buffer` slots taken. `max_buffer == 0`
  /// means the source has no buffer at all.
  #[must_use]
  pub const fn decide(
    max_buffer: u32,
    used: u32,
    completing: bool,
    out_available: bool,
    strategy: OverflowStrategyKind,
  ) -> Self {
    if completing {
      Self::DropWhileCompleting
    } else if max_buffer == 0 {
      if out_available {
        Self::PushDirect
      } else {
        Self::DropWithoutDemand
      }
    } else if used == 0 && out_available {
      Self::PushDirect
    } else if used < max_buffer {
      Self::Enqueue
    } else {
      match strategy {
        | OverflowStrategyKind::DropHead => Self::DropHeadAndEnqueue,
        | OverflowStrategyKind::DropTail => Self::DropTailAndEnqueue,
        | OverflowStrategyKind::DropBuffer => Self::DropBufferAndEnqueue,
        | OverflowStrategyKind::Fail => Self::FailOverflow,
        | OverflowStrategyKind::Backpressure => Self::FailBackpressureUnsupported,
      }
    }
  }

  /// Returns the number of buffered elements after applying this decision to a buffer of `used`
  /// elements (before the head is pushed).
  #[must_use]
  pub const fn buffer_len_after(self, used: u32) -> u32 {
    match self {
      | Self::Enqueue => used + 1,
      | Self::DropBufferAndEnqueue => 1,
      | Self::DropWhileCompleting
      | Self::PushDirect
      | Self::DropHeadAndEnqueue
      | Self::DropTailAndEnqueue
      | Self::FailOverflow
      | Self::FailBackpressureUnsupported
      | Self::DropWithoutDemand => used,
    }
  }

  /// Returns the number of buffered elements this decision discards.
  #[must_use]
  pub const fn dropped_from_buffer(self, used: u32) -> u32 {
    match self {
      | Self::DropHeadAndEnqueue | Self::DropTailAndEnqueue => 1,
      | Self::DropBufferAndEnqueue => used,
      | Self::DropWhileCompleting
      | Self::PushDirect
      | Self::Enqueue
      | Self::FailOverflow
      | Self::FailBackpressureUnsupported
      | Self::DropWithoutDemand => 0,
    }
  }

  /// Returns `true` when this decision fails the stage.
  #[must_use]
  pub const fn fails_stage(self) -> bool {
    matches!(self, Self::FailOverflow | Self::FailBackpressureUnsupported)
  }
}
