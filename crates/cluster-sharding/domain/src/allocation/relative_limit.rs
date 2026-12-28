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

/// The bit of a negative `f64`.
const SIGN: u64 = 0x8000_0000_0000_0000;
/// The first bit of a normal `f64`, which its fraction leaves out: 2^52.
const HIDDEN: u64 = 0x0010_0000_0000_0000;
/// The bits of `f64::INFINITY`.
const INFINITY: u64 = 0x7FF0_0000_0000_0000;
/// The exponent of the infinities and of every `NaN`.
const SPECIAL: u64 = 2047;
/// The exponent of the numbers whose last bit counts 1.
const UNIT: u64 = 1075;
/// No `f64` has so many bits before its exponent applies: 2^53.
const PRECISION: u128 = 0x0020_0000_0000_0000;

/// The fraction of all shards that may move in one round, as the IEEE 754 bits of an `f64`.
///
/// It multiplies with integers only, because Aeneas has no model of `f64` for the proofs.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) struct RelativeLimit {
  bits: u64,
}

impl RelativeLimit {
  /// The fraction with the bits of `f64::to_bits`.
  pub(super) const fn from_bits(bits: u64) -> Self {
    Self { bits }
  }

  /// `(relativeLimit * numberOfShards).toInt` (`LeastShardAllocationStrategy.scala:64`), with 0 for a negative result:
  /// the product is rounded to an `f64`, and its cast rounds toward zero, saturates and turns `NaN` into 0.
  pub(super) const fn share_of(&self, shards: usize) -> usize {
    let magnitude = self.bits % SIGN;
    let exponent = magnitude / HIDDEN;
    let fraction = magnitude % HIDDEN;
    if exponent == SPECIAL {
      return if self.bits == INFINITY && shards > 0 { usize::MAX } else { 0 };
    }
    if self.bits >= SIGN {
      return 0;
    }
    if exponent == 0 {
      return whole_part(round(fraction as u128 * shards as u128), 1);
    }
    whole_part(round((HIDDEN + fraction) as u128 * shards as u128), exponent)
  }
}

/// The product with the precision of an `f64`: the nearest one, and of two the even one.
const fn round(product: u128) -> u128 {
  let mut spacing = 1;
  while product / spacing >= PRECISION {
    spacing *= 2;
  }
  let lower = product / spacing;
  let rest = product % spacing;
  if rest > spacing - rest || (rest == spacing - rest && lower % 2 == 1) {
    (lower + 1) * spacing
  } else {
    lower * spacing
  }
}

/// The whole part of `number * 2^(exponent - 1075)`, or the largest `usize` if that is smaller.
const fn whole_part(number: u128, exponent: u64) -> usize {
  let largest = usize::MAX as u128;
  if exponent < UNIT {
    let down = UNIT - exponent;
    if down >= 128 {
      return 0;
    }
    let whole = number >> down;
    return if whole > largest { usize::MAX } else { whole as usize };
  }
  let up = exponent - UNIT;
  if up >= 64 {
    return if number > 0 { usize::MAX } else { 0 };
  }
  if number > largest >> up {
    usize::MAX
  } else {
    (number << up) as usize
  }
}

#[cfg(test)]
#[path = "relative_limit_test.rs"]
mod tests;
