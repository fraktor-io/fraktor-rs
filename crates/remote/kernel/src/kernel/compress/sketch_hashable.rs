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

//! Murmur3 hashing contract for `CountMinSketch` and `HeavyHitters` (`CountMinSketch.java:124-245`).

use alloc::string::String;

/// Produces a 32-bit hash suitable for [`super::CountMinSketch`] and [`super::HeavyHitters`].
pub(crate) trait SketchHashable {
  /// Returns the 32-bit hash code for this item.
  fn sketch_hash(&self) -> i32;
}

impl<T: SketchHashable + ?Sized> SketchHashable for &T {
  fn sketch_hash(&self) -> i32 {
    (*self).sketch_hash()
  }
}
impl SketchHashable for [u8] {
  fn sketch_hash(&self) -> i32 {
    bytes_hash(self, 0)
  }
}
impl SketchHashable for str {
  fn sketch_hash(&self) -> i32 {
    bytes_hash(self.as_bytes(), 0)
  }
}
impl SketchHashable for String {
  fn sketch_hash(&self) -> i32 {
    bytes_hash(self.as_bytes(), 0)
  }
}
impl SketchHashable for i32 {
  fn sketch_hash(&self) -> i32 {
    hash_long(i64::from(*self), 0)
  }
}
impl SketchHashable for i64 {
  fn sketch_hash(&self) -> i32 {
    hash_long(*self, 0)
  }
}
impl SketchHashable for f64 {
  fn sketch_hash(&self) -> i32 {
    hash_long(self.to_bits() as i64, 0)
  }
}
impl SketchHashable for f32 {
  fn sketch_hash(&self) -> i32 {
    hash_long(i64::from(self.to_bits() as i32), 0)
  }
}

/// Computes the pairwise-independent secondary hash (`CountMinSketch.java:235`).
#[must_use]
pub(super) const fn secondary_hash(hash1: i32) -> i32 {
  hash_long(hash1 as i64, hash1)
}

const fn avalanche(hash: i32) -> i32 {
  let mut h = hash as u32;
  h ^= h >> 16;
  h = h.wrapping_mul(0x85eb_ca6b);
  h ^= h >> 13;
  h = h.wrapping_mul(0xc2b2_ae35);
  (h ^ (h >> 16)) as i32
}

const fn mix_last(hash: i32, data: i32) -> i32 {
  let k = (data as u32).wrapping_mul(0xcc9e_2d51).rotate_left(15).wrapping_mul(0x1b87_3593);
  ((hash as u32) ^ k) as i32
}

const fn mix(hash: i32, data: i32) -> i32 {
  (mix_last(hash, data) as u32).rotate_left(13).wrapping_mul(5).wrapping_add(0xe654_6b64) as i32
}

const fn hash_long(value: i64, seed: i32) -> i32 {
  avalanche(mix_last(mix(seed, value as i32), ((value as u64) >> 32) as i32) ^ 2)
}

fn bytes_hash(data: &[u8], seed: i32) -> i32 {
  let (chunks, rem) = data.as_chunks::<4>();
  let mut h = chunks.iter().fold(seed, |acc, c| mix(acc, i32::from_le_bytes(*c)));
  if !rem.is_empty() {
    let mut k = u32::from(rem[0]);
    if rem.len() >= 2 {
      k ^= u32::from(rem[1]) << 8;
    }
    if rem.len() == 3 {
      k ^= u32::from(rem[2]) << 16;
    }
    h = mix_last(h, k as i32);
  }
  avalanche(h ^ (data.len() as i32))
}
