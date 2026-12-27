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
use crate::pattern::{
  BackoffFactor,
  BackoffOptionsRejection::{MaxBackoffBelowMin, RandomFactorOutOfRange, ResetBackoffOutOfRange, ZeroMinBackoff},
};

const MIN: Duration = Duration::from_secs(3);
const MAX: Duration = Duration::from_secs(30);
const NANO: Duration = Duration::from_nanos(1);
const NO_JITTER: BackoffFactor = BackoffFactor::from_bits(0);

#[test]
fn the_first_broken_precondition_is_reported() {
  let nan = BackoffFactor::from_bits(f64::NAN.to_bits());
  let below = Some(Auto(Duration::ZERO));
  let resolve = BackoffResetPolicy::resolve;
  // A zero minimum hides a bad factor. A maximum cannot be below zero.
  assert_eq!(resolve(Some(Auto(NANO)), Duration::ZERO, Duration::ZERO, nan), Err(ZeroMinBackoff));
  assert_eq!(resolve(below, MIN, MIN - NANO, nan), Err(MaxBackoffBelowMin));
  assert_eq!(resolve(below, MIN, MAX, nan), Err(RandomFactorOutOfRange));
  assert_eq!(resolve(below, MIN, MAX, NO_JITTER), Err(ResetBackoffOutOfRange(Duration::ZERO)));
}

#[test]
fn the_bounds_of_the_durations_are_accepted() {
  let resolve = |reset, min, max| BackoffResetPolicy::resolve(reset, min, max, NO_JITTER);
  assert_eq!(resolve(None, NANO, NANO), Ok(Auto(NANO)));
  assert_eq!(resolve(None, Duration::MAX, Duration::MAX), Ok(Auto(Duration::MAX)));
  assert_eq!(resolve(Some(Auto(MIN)), MIN, MAX), Ok(Auto(MIN)));
  assert_eq!(resolve(Some(Auto(MAX)), MIN, MAX), Ok(Auto(MAX)));
  assert_eq!(resolve(Some(Auto(MIN - NANO)), MIN, MAX), Err(ResetBackoffOutOfRange(MIN - NANO)));
  assert_eq!(resolve(Some(Auto(MAX + NANO)), MIN, MAX), Err(ResetBackoffOutOfRange(MAX + NANO)));
}

#[test]
fn no_configured_policy_resets_after_the_minimum_backoff() {
  assert_eq!(BackoffResetPolicy::resolve(None, MIN, MAX, NO_JITTER), Ok(Auto(MIN)));
  assert_eq!(BackoffResetPolicy::resolve(Some(Manual), MIN, MAX, NO_JITTER), Ok(Manual));
}
