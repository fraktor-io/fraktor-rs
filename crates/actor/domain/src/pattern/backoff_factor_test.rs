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

//! Tests of the ranges that the factors of a backoff have.

use super::BackoffFactor;

fn factor(value: f64) -> BackoffFactor {
  BackoffFactor::from_bits(value.to_bits())
}

const NUMBERS: [f64; 14] = [
  f64::NEG_INFINITY,
  f64::MIN,
  -1.0,
  -f64::from_bits(1),
  -0.0,
  0.0,
  f64::from_bits(1),
  f64::MIN_POSITIVE,
  0.5,
  1.0_f64.next_down(),
  1.0,
  1.0_f64.next_up(),
  f64::MAX,
  f64::INFINITY,
];

#[test]
fn the_ranges_are_those_of_the_comparisons() {
  for number in NUMBERS {
    assert_eq!(factor(number).is_random_factor(), (0.0..=1.0).contains(&number), "{number:e} as a random factor");
    assert_eq!(factor(number).is_exponential_backoff_factor(), number >= 1.0, "{number:e} as a backoff factor");
  }
}

#[test]
fn no_nan_is_a_factor() {
  for bits in [f64::NAN.to_bits(), 0x7FF0_0000_0000_0001, 0x7FFF_FFFF_FFFF_FFFF, 0xFFF0_0000_0000_0001, u64::MAX] {
    assert!(f64::from_bits(bits).is_nan(), "{bits:#x}");
    assert!(!BackoffFactor::from_bits(bits).is_random_factor(), "{bits:#x} as a random factor");
    assert!(!BackoffFactor::from_bits(bits).is_exponential_backoff_factor(), "{bits:#x} as a backoff factor");
  }
}
