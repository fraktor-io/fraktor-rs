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

//! Pure capacity bounds for `ResizableMultiReaderRingBuffer`
//! (`ResizableMultiReaderRingBuffer.scala:34-40,98-125`).

/// Validated `(initial_size, max_size)` bounds for a resizable multi-reader ring buffer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RingBufferBounds {
  /// Initial ring buffer capacity (power of two, `0 < initial_size <= max_size`).
  pub initial_size: u32,
  /// Maximum ring buffer capacity (power of two, `max_size <= MAX_ALLOWED_SIZE`).
  pub max_size: u32,
}

impl RingBufferBounds {
  /// Upper limit matching `Int.MaxValue / 2` (`0x3fff_ffff`) in Pekko.
  pub const MAX_ALLOWED_SIZE: u32 = 1_073_741_823;

  /// Returns `true` iff `n > 0` and `n` is a power of two.
  #[must_use]
  pub const fn is_power_of_two(n: u32) -> bool {
    n > 0 && (n & (n - 1)) == 0
  }

  /// Validates `initial_size` and `max_size` (`ResizableMultiReaderRingBuffer.scala:34-40`).
  #[must_use]
  pub const fn validate(initial_size: u32, max_size: u32) -> Option<Self> {
    if initial_size == 0
      || initial_size > max_size
      || max_size > Self::MAX_ALLOWED_SIZE
      || !Self::is_power_of_two(initial_size)
      || !Self::is_power_of_two(max_size)
    {
      return None;
    }
    Some(Self { initial_size, max_size })
  }

  /// Returns `true` iff the ring buffer can still double from `current_cap` toward `max_size`.
  #[must_use]
  pub const fn can_grow(current_cap: u32, max_size: u32) -> bool {
    current_cap < max_size
  }
}
