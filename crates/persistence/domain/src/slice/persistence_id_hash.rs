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

//! The hash that puts a persistence id into its slice (`Persistence.scala:469-470`).

/// The hash of the UTF-16 code units of a persistence id that were read so far.
///
/// It is the documented value of `String.hashCode`, `s[0]*31^(n-1) + ... + s[n-1]` in wrapping
/// 32-bit arithmetic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PersistenceIdHash {
  value: i32,
}

impl PersistenceIdHash {
  /// The hash of an empty persistence id.
  pub const EMPTY: Self = Self { value: 0 };

  /// Reads the next UTF-16 code unit.
  #[must_use]
  pub const fn with_unit(self, unit: u16) -> Self {
    Self { value: self.value.wrapping_mul(31).wrapping_add(unit as i32) }
  }

  /// Returns the slice, below [`NUMBER_OF_SLICES`](super::NUMBER_OF_SLICES).
  #[must_use]
  pub const fn slice(self) -> usize {
    let remainder = self.value % 1024;
    if remainder < 0 {
      -remainder as usize
    } else {
      remainder as usize
    }
  }
}
