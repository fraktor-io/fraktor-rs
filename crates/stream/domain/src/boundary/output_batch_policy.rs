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

//! Pure sender-side batching decisions for `ActorOutputBoundary`
//! (`ActorGraphInterpreter.scala:459-508`).

use super::OutputBatchFlushKind;

/// Pure sender-side batching policy for cross-island `ActorOutputBoundary` transfers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OutputBatchPolicy;

impl OutputBatchPolicy {
  /// Initial sender-side batch buffer capacity (`ActorGraphInterpreter.scala:459`).
  pub const INITIAL_BATCH_SIZE: u32 = 16;
  /// Maximum elements accumulated before an eager mid-turn flush (`ActorGraphInterpreter.scala:460`).
  pub const MAX_BATCH_SIZE: u32 = 1024;

  /// Whether a boundary subscriber accepts batches (`ActorGraphInterpreter.scala:561-570`).
  #[must_use]
  pub const fn should_batch(unbatched_input: bool) -> bool {
    !unbatched_input
  }

  /// Whether the sender must publish the element before the next signal on another port
  /// (`ActorGraphInterpreter.scala:60-61,457-461`).
  #[must_use]
  pub const fn sends_immediately(unbatched_input: bool) -> bool {
    unbatched_input
  }

  /// Returns `true` when `buffered_len` has reached [`MAX_BATCH_SIZE`](Self::MAX_BATCH_SIZE)
  /// and the existing batch must be flushed before enqueuing the next element
  /// (`ActorGraphInterpreter.scala:470`).
  #[must_use]
  pub const fn needs_flush_before_enqueue(buffered_len: u32) -> bool {
    buffered_len >= Self::MAX_BATCH_SIZE
  }

  /// Classifies whether flushing `buffered_len` elements emits nothing, `OnNext`, or `OnNextBatch`
  /// (`ActorGraphInterpreter.scala:491-505`).
  #[must_use]
  pub const fn flush_kind(buffered_len: u32) -> OutputBatchFlushKind {
    if buffered_len == 0 {
      OutputBatchFlushKind::None
    } else if buffered_len == 1 {
      OutputBatchFlushKind::Single
    } else {
      OutputBatchFlushKind::Batch
    }
  }

  /// Computes the buffered element count immediately after enqueuing one element (flushing first
  /// if the buffer was already at or above [`MAX_BATCH_SIZE`](Self::MAX_BATCH_SIZE)).
  #[must_use]
  pub const fn next_len_after_enqueue(buffered_len: u32) -> u32 {
    if buffered_len >= Self::MAX_BATCH_SIZE {
      1
    } else {
      buffered_len + 1
    }
  }
}
