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

use super::NumberValue;

fn double(value: f64) -> NumberValue {
  NumberValue::Double(value.to_bits())
}

/// The answers of `ConfigValue.equals` of the published config 1.4.9 jar.
#[test]
fn numbers_are_the_same_when_they_have_one_value() {
  let integer = NumberValue::Integer;
  let below = |value: f64| f64::from_bits(value.to_bits() - 1);
  for (left, right, same) in [
    (double(2.0), integer(2), true),
    (double(1.5), double(1.5), true),
    (double(1.5), integer(1), false),
    (double(1.5), double(-1.5), false),
    (double(0.0), double(-0.0), true),
    (double(-0.0), integer(0), true),
    (double(f64::from_bits(1)), integer(0), false),
    (double(below(1.0)), integer(1), false),
    (double(4_503_599_627_370_495.5), integer(4_503_599_627_370_495), false),
    (double(9_007_199_254_740_992.0), integer(9_007_199_254_740_992), true),
    (double(9_007_199_254_740_992.0), integer(9_007_199_254_740_993), false),
    (double(9_223_372_036_854_775_808.0), integer(i64::MAX), true),
    (double(9_223_372_036_854_775_808.0), integer(i64::MAX - 1), false),
    (double(below(9_223_372_036_854_775_808.0)), integer(9_223_372_036_854_774_784), true),
    (double(-9_223_372_036_854_775_808.0), integer(i64::MIN), true),
    (double(9_223_372_036_854_777_856.0), integer(i64::MAX), false),
    (double(1e19), double(1e19), true),
    (double(1e19), integer(i64::MAX), false),
    (double(f64::INFINITY), double(f64::INFINITY), true),
    (double(f64::INFINITY), double(f64::NEG_INFINITY), false),
    (double(f64::NAN), double(f64::NAN), false),
    (double(f64::NAN), integer(0), false),
    (integer(i64::MIN), integer(i64::MAX), false),
  ] {
    assert_eq!(left.is_same(right), same, "{left:?} and {right:?}");
    assert_eq!(right.is_same(left), same, "{right:?} and {left:?}");
  }
}

/// Every whole double is the integer that Rust's saturating cast gives.
#[test]
fn a_whole_double_is_its_integer() {
  for exponent in 0..=2047_u64 {
    for fraction in [0, 1, 1 << 11, 1 << 51, (1 << 52) - (1 << 20), (1 << 52) - 1] {
      for sign in [0, 1 << 63] {
        let bits = sign | (exponent << 52) | fraction;
        let value = f64::from_bits(bits);
        let whole = value as i64;
        let same = NumberValue::Double(bits).is_same(NumberValue::Integer(whole));
        assert_eq!(same, whole as f64 == value, "{value:?}");
      }
    }
  }
}
