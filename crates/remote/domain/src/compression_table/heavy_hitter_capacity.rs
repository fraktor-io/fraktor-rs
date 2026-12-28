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

//! Validated capacity, slot addressing, and admission threshold for `TopHeavyHitters`
//! (`TopHeavyHitters.scala:35-43,195-201,393-402`).

/// Validated capacity geometry of a `TopHeavyHitters` table.
///
/// `max == 0` represents a disabled table that still allocates a single internal heap slot
/// (`adjusted_max = 1`, `table_capacity = 2`), matching Pekko's `TopHeavyHitters`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeavyHitterCapacity {
  max: u32,
  adjusted_max: u32,
  table_capacity: u32,
}

impl HeavyHitterCapacity {
  /// Maximum supported `max` value (`2^16`): a table id has 16 bits in the envelope header
  /// (`TagValueMask`, `EnvelopeBufferPool.scala:97`), so no message can name a later entry.
  pub const MAX_SUPPORTED: u32 = 1 << 16;

  /// Validates `max`: must be `0` (disabled) or a power of two at most [`Self::MAX_SUPPORTED`].
  #[must_use]
  pub const fn new(max: u32) -> Option<Self> {
    if max > Self::MAX_SUPPORTED {
      return None;
    }
    let adjusted_max = if max == 0 { 1 } else { max };
    if (adjusted_max & (adjusted_max - 1)) != 0 {
      return None;
    }
    Some(Self { max, adjusted_max, table_capacity: adjusted_max * 2 })
  }

  /// Returns the configured maximum number of exposed heavy hitters (`0` when disabled).
  #[must_use]
  pub const fn max(&self) -> u32 {
    self.max
  }

  /// Returns the internal heap size (`1` when `max == 0`, otherwise `max`).
  #[must_use]
  pub const fn adjusted_max(&self) -> u32 {
    self.adjusted_max
  }

  /// Returns the open-addressing hash table capacity (`adjusted_max * 2`).
  #[must_use]
  pub const fn table_capacity(&self) -> u32 {
    self.table_capacity
  }

  /// Returns whether iteration is disabled (`max == 0`).
  #[must_use]
  pub const fn is_disabled(&self) -> bool {
    self.max == 0
  }

  /// Returns `true` when a new item's `count` strictly exceeds `lowest_hitter_weight`.
  #[must_use]
  pub const fn qualifies_new(count: i64, lowest_hitter_weight: i64) -> bool {
    count > lowest_hitter_weight
  }

  /// Maps a 32-bit hash code into `0..self.table_capacity`.
  #[must_use]
  pub fn hash_slot(&self, hash_code: i32) -> u32 {
    (hash_code as u32) % self.table_capacity
  }

  /// Advances a linear-probing slot index within `0..self.table_capacity`.
  #[must_use]
  pub fn next_slot(&self, slot: u32) -> u32 {
    slot.wrapping_add(1) % self.table_capacity
  }
}
