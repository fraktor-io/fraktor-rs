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

use super::RelativeLimit;

const SHARDS: [usize; 14] = [0, 1, 2, 3, 7, 9, 10, 99, 100, 1000, 4097, 2_147_483_646, 2_147_483_647, 1 << 53];

fn assert_as_the_float_unit(limit: f64) {
  for shards in SHARDS {
    let expected = (limit * shards as f64) as usize;
    assert_eq!(RelativeLimit::from_bits(limit.to_bits()).share_of(shards), expected, "{limit:?} of {shards}");
  }
}

#[test]
fn the_share_is_the_rounded_product_without_its_fraction() {
  assert_eq!(RelativeLimit::from_bits(0.3_f64.to_bits()).share_of(10), 3, "the exact product is below 3");
  for percent in 0..=200 {
    assert_as_the_float_unit(f64::from(percent) / 100.0);
  }
}

#[test]
fn negative_and_special_limits_have_the_share_of_a_cast() {
  for limit in [f64::NAN, -f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 0.0, -0.0, -0.5, -1.0, f64::MIN] {
    assert_as_the_float_unit(limit);
  }
}

/// Every exponent, with the fractions around both ends and around the middle.
#[test]
fn every_exponent_has_the_share_of_a_cast() {
  for exponent in 0..2048_u64 {
    for fraction in [0, 1, 0x7_FFFF_FFFF_FFFF, 0x8_0000_0000_0000, 0x8_0000_0000_0001, 0xF_FFFF_FFFF_FFFF] {
      assert_as_the_float_unit(f64::from_bits(exponent << 52 | fraction));
      assert_as_the_float_unit(f64::from_bits(1 << 63 | exponent << 52 | fraction));
    }
  }
}

#[test]
fn a_walk_over_many_fractions_has_the_share_of_a_cast() {
  let mut bits = 0x884_u64;
  for _ in 0..20_000 {
    bits = bits.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
    let exponent = 960 + (bits >> 52) % 140;
    assert_as_the_float_unit(f64::from_bits(exponent << 52 | bits & 0xF_FFFF_FFFF_FFFF));
  }
}
