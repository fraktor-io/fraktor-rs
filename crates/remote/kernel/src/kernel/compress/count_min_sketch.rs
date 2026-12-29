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

//! Count-Min Sketch frequency estimator (`CountMinSketch.java`).

use alloc::vec;
use alloc::vec::Vec;

use fraktor_remote_domain::compression_table::SketchDimensions;

use super::count_min_sketch_error::CountMinSketchError;
use super::sketch_hashable::{secondary_hash, SketchHashable};

/// Non-thread-safe Count-Min Sketch data structure matching Pekko's `CountMinSketch`.
#[derive(Debug, Clone)]
pub(crate) struct CountMinSketch {
  dimensions: SketchDimensions,
  table: Vec<i64>,
  size: i64,
  eps: f64,
  confidence: f64,
  recyclable_buckets: Vec<usize>,
}

impl CountMinSketch {
  /// Creates a new Count-Min Sketch with `depth` rows and power-of-two `width` buckets per row.
  ///
  /// # Errors
  ///
  /// Returns [`CountMinSketchError::InvalidDimensions`] when `depth == 0` or `width` is not a
  /// positive power of two.
  pub(crate) fn new(depth: u32, width: u32, _seed: i32) -> Result<Self, CountMinSketchError> {
    let dimensions =
      SketchDimensions::new(depth, width).ok_or(CountMinSketchError::InvalidDimensions { depth, width })?;
    let cells =
      (depth as usize).checked_mul(width as usize).ok_or(CountMinSketchError::InvalidDimensions { depth, width })?;
    let mut denom = 1.0_f64;
    for _ in 0..depth {
      denom *= 2.0;
    }
    Ok(Self {
      dimensions,
      table: vec![0; cells],
      size: 0,
      eps: 2.0 / f64::from(width),
      confidence: 1.0 - 1.0 / denom,
      recyclable_buckets: vec![0; depth as usize],
    })
  }

  /// Adds `count` to `item`'s buckets and returns the updated frequency estimate.
  ///
  /// # Errors
  ///
  /// Returns [`CountMinSketchError::NegativeIncrement`] when `count < 0`.
  pub(crate) fn add_and_estimate<T: SketchHashable + ?Sized>(
    &mut self,
    item: &T,
    count: i64,
  ) -> Result<i64, CountMinSketchError> {
    if count < 0 {
      return Err(CountMinSketchError::NegativeIncrement { count });
    }
    self.fill_buckets(item);
    let width = self.dimensions.width() as usize;
    for (row, &bucket) in self.recyclable_buckets.iter().enumerate() {
      let cell = &mut self.table[row * width + bucket];
      *cell = cell.saturating_add(count);
    }
    self.size = self.size.saturating_add(count);
    Ok(self.estimate_from_buckets())
  }

  fn fill_buckets<T: SketchHashable + ?Sized>(&mut self, item: &T) {
    let hash1 = item.sketch_hash();
    let hash2 = secondary_hash(hash1);
    for (row, slot) in self.recyclable_buckets.iter_mut().enumerate() {
      *slot = self.dimensions.bucket_index(hash1, hash2, row as i32) as usize;
    }
  }

  fn estimate_from_buckets(&self) -> i64 {
    let width = self.dimensions.width() as usize;
    self.recyclable_buckets.iter().enumerate().map(|(row, &b)| self.table[row * width + b]).min().unwrap_or(i64::MAX)
  }
}

#[cfg_attr(
  not(test),
  expect(dead_code, reason = "the queries of Pekko's class, which the inbound compression does not call (#3491)")
)]
impl CountMinSketch {
  /// Returns the number of hash rows.
  #[must_use]
  pub(crate) const fn depth(&self) -> u32 {
    self.dimensions.depth()
  }

  /// Returns the power-of-two width per row.
  #[must_use]
  pub(crate) const fn width(&self) -> u32 {
    self.dimensions.width()
  }

  /// Returns the relative error (`epsilon = 2.0 / width`).
  #[must_use]
  pub(crate) const fn relative_error(&self) -> f64 {
    self.eps
  }

  /// Returns the estimation confidence (`1 - 1 / 2^depth`).
  #[must_use]
  pub(crate) const fn confidence(&self) -> f64 {
    self.confidence
  }

  /// Returns the total accumulated increment count across all items.
  #[must_use]
  pub(crate) const fn size(&self) -> i64 {
    self.size
  }

  /// Estimates the accumulated count of `item`.
  #[must_use]
  pub(crate) fn estimate_count<T: SketchHashable + ?Sized>(&mut self, item: &T) -> i64 {
    self.fill_buckets(item);
    self.estimate_from_buckets()
  }
}
