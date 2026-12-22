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

//! Bucket indices of the heavy-hitter `CountMinSketch` (`CountMinSketch.java:233-244`).

/// The bucket of one sketch row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CountMinBucket;

impl CountMinBucket {
  /// `Math.abs((hash1 + row * hash2) & (width - 1))` with Java's wrapping `int` arithmetic;
  /// `width` is a power of two, so the mask equals the remainder of the 32-bit pattern.
  #[must_use]
  pub fn index(hash1: i32, hash2: i32, row: i32, width: u32) -> u32 {
    let mixed = hash1.wrapping_add(row.wrapping_mul(hash2));
    (mixed as u32) % width
  }
}
