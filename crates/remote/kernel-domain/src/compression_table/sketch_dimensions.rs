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

//! Validated dimensions of a `CountMinSketch` (`CountMinSketch.java:42-52`).

use super::count_min_bucket::CountMinBucket;

/// Validated `(depth, width)` dimensions for a `CountMinSketch`.
///
/// Both `depth` and `width` are strictly positive and `width` is a power of two.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SketchDimensions {
  depth: u32,
  width: u32,
}

impl SketchDimensions {
  /// Validates sketch dimensions (`depth > 0` and `width` is a positive power of two).
  #[must_use]
  pub const fn new(depth: u32, width: u32) -> Option<Self> {
    if depth == 0 || width == 0 || (width & (width - 1)) != 0 {
      return None;
    }
    Some(Self { depth, width })
  }

  /// Returns the number of hash rows.
  #[must_use]
  pub const fn depth(&self) -> u32 {
    self.depth
  }

  /// Returns the power-of-two bucket width per row.
  #[must_use]
  pub const fn width(&self) -> u32 {
    self.width
  }

  /// Computes the bucket index in `0..self.width` for `row`.
  #[must_use]
  pub fn bucket_index(&self, hash1: i32, hash2: i32, row: i32) -> u32 {
    CountMinBucket::index(hash1, hash2, row, self.width)
  }
}
