// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2021-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Copyright 2015 Ben Manes. All Rights Reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Scala (https://www.scala-lang.org)
//
// Copyright EPFL and Lightbend, Inc.
//
// Licensed under Apache License 2.0
// (http://www.apache.org/licenses/LICENSE-2.0).
//
// See the NOTICE file distributed with this work for
// additional information regarding copyright ownership.
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

//! Count-min sketches that estimate how often values were seen, with the
//! TinyLFU reset that periodically halves every counter.
//!
//! [`FastFrequencySketch`] is the sketch other crates use. This example
//! compiles:
//!
//! ```
//! use fraktor_actor_kernel::kernel::collections::frequency_sketch::{
//!   FastFrequencySketch, FastFrequencySketchSettings, FrequencySketchError, FrequencySketchHasher, StringHashCode,
//! };
//!
//! let sketch: Result<FastFrequencySketch<str, StringHashCode>, FrequencySketchError> =
//!   FastFrequencySketch::new(4, FastFrequencySketchSettings::default());
//! assert_eq!(sketch.expect("valid settings").size(), 0);
//! assert_eq!(StringHashCode.hash("a"), 97);
//! ```
//!
//! The sketch with a configurable depth and counter size, its settings, and
//! its seeded string hasher are internal to this crate, as Pekko keeps them
//! `private[pekko]`. Another crate cannot name them:
//!
//! ```compile_fail,E0603
//! use fraktor_actor_kernel::kernel::collections::frequency_sketch::FrequencySketch;
//! ```
//!
//! ```compile_fail,E0603
//! use fraktor_actor_kernel::kernel::collections::frequency_sketch::FrequencySketchSettings;
//! ```
//!
//! ```compile_fail,E0603
//! use fraktor_actor_kernel::kernel::collections::frequency_sketch::StringHasher;
//! ```
//!
//! `compile_fail,E0603` names the error for the reader only: stable rustdoc
//! does not check the code.

mod bits;
mod counter_bits;
mod counter_matrix;
mod fast_frequency_sketch;
mod fast_frequency_sketch_settings;
mod frequency_sketch_error;
mod frequency_sketch_hasher;
#[cfg(test)]
mod frequency_sketch_mbt_test;
#[cfg_attr(
  not(test),
  expect(
    dead_code,
    reason = "part of the configurable sketch, which no production code of the kernel uses yet (#3488)"
  )
)]
mod frequency_sketch_settings;
mod hasher_seal;
#[cfg_attr(
  not(test),
  expect(
    dead_code,
    reason = "part of the configurable sketch, which no production code of the kernel uses yet (#3488)"
  )
)]
mod murmur3;
mod reset_size;
#[cfg(test)]
mod sketch_allocation_test;
mod sketch_depth;
#[cfg(test)]
mod sketch_property_test;
#[cfg(test)]
mod sketch_spec_test;
mod sketch_width;
mod string_hash_code;
#[cfg_attr(
  not(test),
  expect(
    dead_code,
    reason = "part of the configurable sketch, which no production code of the kernel uses yet (#3488)"
  )
)]
mod string_hasher;

pub use fast_frequency_sketch::FastFrequencySketch;
pub use fast_frequency_sketch_settings::FastFrequencySketchSettings;
pub use frequency_sketch_error::FrequencySketchError;
pub use frequency_sketch_hasher::FrequencySketchHasher;
pub(crate) use frequency_sketch_settings::FrequencySketchSettings;
pub use string_hash_code::StringHashCode;
pub(crate) use string_hasher::StringHasher;

use core::marker::PhantomData;

use counter_bits::CounterBits;
use counter_matrix::CounterMatrix;
use murmur3::Murmur3;
use reset_size::ResetSize;
use sketch_depth::SketchDepth;
use sketch_width::SketchWidth;

#[cfg(test)]
#[path = "frequency_sketch_test.rs"]
mod tests;

/// Estimates how often values were seen, for a TinyLFU cache admission
/// policy, with a configurable depth and counter size.
///
/// Mirrors `FrequencySketch` in `org.apache.pekko.util`. The sketch keeps
/// `depth` rows of counters, one hash function per row, and estimates a
/// value's frequency as the smallest of its counters. The row hashes are
/// `h1 + row * h2`, where `h1` is the value's hash and `h2` rehashes `h1` with
/// MurmurHash3. Counters stop at their maximum. After the reset size of
/// increments, every counter is halved, so old counts age out.
///
/// The sizes and counts are `i32` and wrap as the original's `Int` does, so a
/// value lands in the same counters and the estimates match the JVM for the
/// same hash. The default hasher, [`StringHasher`], hashes strings as the
/// original does.
#[cfg_attr(
  not(test),
  expect(
    dead_code,
    reason = "part of the configurable sketch, which no production code of the kernel uses yet (#3488)"
  )
)]
pub(crate) struct FrequencySketch<A: ?Sized, H = StringHasher> {
  counters: CounterMatrix,
  hasher: H,
  values: PhantomData<fn(&A)>,
}

#[cfg_attr(
  not(test),
  expect(
    dead_code,
    reason = "part of the configurable sketch, which no production code of the kernel uses yet (#3488)"
  )
)]
impl<A: ?Sized, H: FrequencySketchHasher<A> + Default> FrequencySketch<A, H> {
  /// Creates a sketch for a cache of `capacity` values, with the default
  /// hasher.
  ///
  /// The width is `settings.width_multiplier` times `capacity` rounded up to a
  /// power of two, and the reset size is `settings.reset_multiplier` times
  /// `capacity`, capped at `i32::MAX`.
  ///
  /// A capacity of zero or below is accepted, as the original accepts it: it
  /// rounds up to one, so the width is `settings.width_multiplier`. The reset
  /// size is the product truncated to `i32` as the original truncates it
  /// (saturated to `i64`, capped at `i32::MAX`, then its low 32 bits), and the
  /// reset is enabled only when that truncated size is positive. A capacity of
  /// zero gives zero, which disables the reset. A negative capacity can give a
  /// positive size: with a reset multiplier of `-2.0` the product is `2`, and
  /// with `4_294_967_295.0` the product is `-4_294_967_295`, whose low 32 bits
  /// are `1`, so the reset runs on every update. `i32::MIN` alone rounds up to
  /// `i32::MIN`, so with a positive width multiplier the width is not
  /// positive and the constructor returns an error.
  ///
  /// # Errors
  ///
  /// Returns an error when the width overflows `i32` or is not a positive power of
  /// two, when the counter size is not 2, 4, 8, 16, 32 or 64 bits, or when
  /// the depth is negative, as the original's `require` checks throw
  /// `IllegalArgumentException`.
  pub(crate) fn new(capacity: i32, settings: FrequencySketchSettings) -> Result<Self, FrequencySketchError> {
    Self::with_hasher(capacity, settings, H::default())
  }
}

#[cfg_attr(
  not(test),
  expect(
    dead_code,
    reason = "part of the configurable sketch, which no production code of the kernel uses yet (#3488)"
  )
)]
impl<A: ?Sized, H: FrequencySketchHasher<A>> FrequencySketch<A, H> {
  /// Creates a sketch as [`FrequencySketch::new`] does, with the given
  /// hasher.
  ///
  /// # Errors
  ///
  /// Returns an error when the width overflows `i32` or is not a positive power of
  /// two, when the counter size is not 2, 4, 8, 16, 32 or 64 bits, or when
  /// the depth is negative, as the original's `require` checks throw
  /// `IllegalArgumentException`.
  pub(crate) fn with_hasher(
    capacity: i32,
    settings: FrequencySketchSettings,
    hasher: H,
  ) -> Result<Self, FrequencySketchError> {
    let width = SketchWidth::of(capacity, settings.width_multiplier)?;
    let reset_size = ResetSize::of(capacity, settings.reset_multiplier);
    let counter_bits = CounterBits::parse(settings.counter_bits)?;
    let depth = SketchDepth::parse(settings.depth)?;
    Ok(Self { counters: CounterMatrix::new(depth, width, counter_bits, reset_size), hasher, values: PhantomData })
  }

  /// Returns the number of increments that changed a counter, after the
  /// halving of the last reset.
  #[must_use]
  pub(crate) const fn size(&self) -> i32 {
    self.counters.size()
  }

  /// Returns the estimated frequency of `value`: the smallest of its
  /// counters, which is `i32::MAX` for a sketch without rows.
  #[must_use]
  pub(crate) fn frequency(&self, value: &A) -> i32 {
    let hash = self.hasher.hash(value);
    let rehash = Self::rehash(hash);
    (0..self.counters.depth())
      .fold(i32::MAX, |min_count, row| min_count.min(self.counters.counter(row, Self::row_hash(hash, rehash, row))))
  }

  /// Increments the counters of `value` that are below their maximum, and
  /// halves every counter when the size reaches the reset size.
  pub(crate) fn increment(&mut self, value: &A) {
    let hash = self.hasher.hash(value);
    let rehash = Self::rehash(hash);
    let mut updated = false;
    for row in 0..self.counters.depth() {
      updated |= self.counters.increment(row, Self::row_hash(hash, rehash, row));
    }
    if updated {
      self.counters.record_update();
    }
  }

  // The original's `MurmurHash3.finalizeHash(MurmurHash3.mixLast(hash, hash), 2)`.
  const fn rehash(hash: i32) -> i32 {
    Murmur3::new(hash).mix_last(hash).finalize(2)
  }

  // The original's `hash1 + row * hash2`, in wrapping `Int` arithmetic.
  const fn row_hash(hash: i32, rehash: i32, row: usize) -> i32 {
    hash.wrapping_add((row as i32).wrapping_mul(rehash))
  }
}
