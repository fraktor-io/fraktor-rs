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

//! Pure buffer strategy selection (`Buffers.scala:41-51,67-70`).

use super::BufferAllocationKind;

/// Chooses between `PowerOfTwoFixed`, `ModuloFixed`, and `Bounded` buffers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BufferSelection;

impl BufferSelection {
  /// Threshold below which a fixed-size buffer is always selected (`Buffers.FixedQueueSize`).
  pub const FIXED_QUEUE_SIZE: u32 = 128;

  /// Selects a buffer implementation for `size` and `max_fixed_buffer_size`.
  ///
  /// Returns `None` when `size == 0` (`Buffers.scala:67-70`).
  #[must_use]
  pub const fn select(size: u32, max_fixed_buffer_size: u32) -> Option<BufferAllocationKind> {
    if size == 0 {
      return None;
    }
    if size < Self::FIXED_QUEUE_SIZE || size < max_fixed_buffer_size {
      if (size & (size - 1)) == 0 {
        Some(BufferAllocationKind::PowerOfTwoFixed)
      } else {
        Some(BufferAllocationKind::ModuloFixed)
      }
    } else {
      Some(BufferAllocationKind::Bounded)
    }
  }
}
