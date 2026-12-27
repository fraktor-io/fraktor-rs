// SPDX-License-Identifier: Apache-2.0
//
// Licensed to the Apache Software Foundation (ASF) under one or more
// license agreements; and to You under the Apache License, version 2.0:
//
//   https://www.apache.org/licenses/LICENSE-2.0
//
// This file is part of the Apache Pekko project, which was derived from Akka.
//
// Copyright (C) 2015-2022 Lightbend Inc. <https://www.lightbend.com>
//
// Licensed under the Apache License, Version 2.0. See LICENSE-APACHE and NOTICE
// at the repository root.
//
// This file has been modified from the Apache Pekko original.

use core::time::Duration;

use super::BackoffResetPolicy::{self, Auto, Manual};
use crate::pattern::BackoffOptionsRejection::{
  MaxBackoffBelowMin, RandomFactorOutOfRange, ResetBackoffOutOfRange, ZeroMinBackoff,
};

const MIN: Duration = Duration::from_secs(3);
const MAX: Duration = Duration::from_secs(30);
const NANO: Duration = Duration::from_nanos(1);

#[test]
fn the_first_broken_precondition_is_reported() {
  let nan = f64::NAN.to_bits();
  let below = Some(Auto(Duration::ZERO));
  let resolve = BackoffResetPolicy::resolve;
  // A zero minimum hides a bad factor. A maximum cannot be below zero.
  assert_eq!(resolve(Some(Auto(NANO)), Duration::ZERO, Duration::ZERO, nan), Err(ZeroMinBackoff));
  assert_eq!(resolve(below, MIN, MIN - NANO, nan), Err(MaxBackoffBelowMin));
  assert_eq!(resolve(below, MIN, MAX, nan), Err(RandomFactorOutOfRange));
  assert_eq!(resolve(below, MIN, MAX, 0), Err(ResetBackoffOutOfRange(Duration::ZERO)));
}

#[test]
fn the_bounds_of_the_durations_are_accepted() {
  let resolve = |reset, min, max| BackoffResetPolicy::resolve(reset, min, max, 0);
  assert_eq!(resolve(None, NANO, NANO), Ok(Auto(NANO)));
  assert_eq!(resolve(None, Duration::MAX, Duration::MAX), Ok(Auto(Duration::MAX)));
  assert_eq!(resolve(Some(Auto(MIN)), MIN, MAX), Ok(Auto(MIN)));
  assert_eq!(resolve(Some(Auto(MAX)), MIN, MAX), Ok(Auto(MAX)));
  assert_eq!(resolve(Some(Auto(MIN - NANO)), MIN, MAX), Err(ResetBackoffOutOfRange(MIN - NANO)));
  assert_eq!(resolve(Some(Auto(MAX + NANO)), MIN, MAX), Err(ResetBackoffOutOfRange(MAX + NANO)));
}

#[test]
fn no_configured_policy_resets_after_the_minimum_backoff() {
  assert_eq!(BackoffResetPolicy::resolve(None, MIN, MAX, 0), Ok(Auto(MIN)));
  assert_eq!(BackoffResetPolicy::resolve(Some(Manual), MIN, MAX, 0), Ok(Manual));
}

#[test]
fn the_factor_bits_are_judged_as_the_number_they_stand_for() {
  let factors = [
    0.0,
    -0.0,
    f64::from_bits(1),
    f64::MIN_POSITIVE,
    0.2,
    1.0_f64.next_down(),
    1.0,
    1.0_f64.next_up(),
    2.0,
    f64::MAX,
    f64::INFINITY,
    -f64::from_bits(1),
    -f64::MIN_POSITIVE,
    -0.2,
    -1.0,
    f64::MIN,
    f64::NEG_INFINITY,
    f64::NAN,
    -f64::NAN,
    f64::from_bits(f64::INFINITY.to_bits() + 1),
    f64::from_bits(u64::MAX),
  ];
  for factor in factors {
    let expected = if 0.0 <= factor && factor <= 1.0 { Ok(Manual) } else { Err(RandomFactorOutOfRange) };
    let verdict = BackoffResetPolicy::resolve(Some(Manual), MIN, MAX, factor.to_bits());
    assert_eq!(verdict, expected, "factor {factor:?}, bits {:#x}", factor.to_bits());
  }
}
